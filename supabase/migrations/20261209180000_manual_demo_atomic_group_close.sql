-- Atomic close of a one-way Manual Demo net position spanning multiple entry reservations.
create table if not exists public.execution_risk_manual_close_events (
  close_client_order_id text primary key check (close_client_order_id ~ '^[A-Za-z0-9_-]{1,36}$'),
  symbol text not null check (symbol ~ '^[A-Z0-9]{1,30}$'),
  side text not null check (side in ('BUY','SELL')),
  close_order_id text not null,
  reservation_keys jsonb not null check (jsonb_typeof(reservation_keys) = 'array'),
  net_pnl double precision not null,
  closed_ms bigint not null
);

alter table public.execution_risk_manual_close_events enable row level security;
revoke all on public.execution_risk_manual_close_events from public, anon, authenticated;
grant select, insert on public.execution_risk_manual_close_events to service_role;

create or replace function public.execution_risk_close_manual_group(p_payload jsonb)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_symbol text := upper(trim(coalesce(p_payload->>'symbol','')));
  v_side text := upper(trim(coalesce(p_payload->>'side','')));
  v_client_id text := trim(coalesce(p_payload->>'close_client_order_id',''));
  v_close_order_id text := trim(coalesce(p_payload->>'close_order_id',''));
  v_net_pnl double precision := (p_payload->>'net_pnl')::double precision;
  v_ts bigint := coalesce((p_payload->>'now_ms')::bigint, (extract(epoch from clock_timestamp())*1000)::bigint);
  v_keys jsonb;
  v_count integer;
  v_total_weight double precision;
  v_result jsonb;
  v_existing public.execution_risk_manual_close_events%rowtype;
begin
  if v_symbol !~ '^[A-Z0-9]{1,30}$' or v_side not in ('BUY','SELL')
     or v_client_id !~ '^[A-Za-z0-9_-]{1,36}    raise exception 'INVALID_MANUAL_GROUP_CLOSE_INPUT';
  end if;

  perform pg_advisory_xact_lock(hashtext('manual-group-close:' || v_symbol));

  select * into v_existing
  from public.execution_risk_manual_close_events
  where close_client_order_id = v_client_id;
  if found then
    if v_existing.symbol <> v_symbol or v_existing.side <> v_side or v_existing.close_order_id <> v_close_order_id then
      raise exception 'MANUAL_GROUP_CLOSE_IDEMPOTENCY_CONFLICT';
    end if;
    select coalesce(jsonb_agg(to_jsonb(r) order by r.created_ms, r.idempotency_key), '[]'::jsonb)
      into v_result
    from public.execution_risk_reservations r
    where r.idempotency_key in (select jsonb_array_elements_text(v_existing.reservation_keys));
    return jsonb_build_object(
      'status','CLOSED','idempotent_replay',true,'symbol',v_symbol,'side',v_side,
      'close_order_id',v_close_order_id,'net_pnl',v_existing.net_pnl,
      'reservation_keys',v_existing.reservation_keys,'closed_reservations',v_result
    );
  end if;

  if exists (
    select 1 from public.execution_risk_reservations r
    where r.symbol=v_symbol and r.execution_mode='MANUAL_DEMO'
      and r.status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL')
  ) then
    raise exception 'MANUAL_GROUP_CLOSE_HAS_UNRESOLVED_RESERVATION';
  end if;
  if exists (
    select 1 from public.execution_risk_reservations r
    where r.symbol=v_symbol and r.execution_mode='MANUAL_DEMO'
      and r.side<>v_side and r.status='OPEN'
  ) then
    raise exception 'MANUAL_GROUP_CLOSE_HAS_OPPOSITE_RESERVATION';
  end if;

  select coalesce(jsonb_agg(to_jsonb(x.idempotency_key) order by x.created_ms, x.idempotency_key),'[]'::jsonb),
         count(*),
         coalesce(sum(coalesce(nullif(x.filled_notional,0),x.filled_quantity*x.entry_price)),0)
    into v_keys, v_count, v_total_weight
  from (
    select *
    from public.execution_risk_reservations
    where symbol=v_symbol and side=v_side
      and execution_mode='MANUAL_DEMO' and status='OPEN'
    order by created_ms, idempotency_key
    for update
  ) x;

  if v_count = 0 then raise exception 'NO_OPEN_MANUAL_POSITION_TO_CLOSE'; end if;
  if v_total_weight <= 0 or v_total_weight::text in ('NaN','Infinity','-Infinity') then
    raise exception 'MANUAL_GROUP_CLOSE_HAS_NO_VERIFIED_NOTIONAL';
  end if;

  if exists (
    select 1
    from public.execution_risk_protective_orders p
    where p.idempotency_key in (select jsonb_array_elements_text(v_keys))
      and p.status in ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN')
  ) then
    raise exception 'MANUAL_GROUP_PROTECTION_NOT_TERMINAL';
  end if;

  with position_rows as (
    select r.idempotency_key,
           coalesce(nullif(r.filled_notional,0),r.filled_quantity*r.entry_price) as weight,
           row_number() over(order by r.created_ms,r.idempotency_key) as rn,
           count(*) over() as cnt,
           sum(coalesce(nullif(r.filled_notional,0),r.filled_quantity*r.entry_price)) over() as total_weight
    from public.execution_risk_reservations r
    where r.idempotency_key in (select jsonb_array_elements_text(v_keys))
  ), allocations as (
    select idempotency_key,
      case when rn=cnt
        then v_net_pnl - coalesce(
          sum(v_net_pnl*weight/total_weight) over (
            order by rn rows between unbounded preceding and 1 preceding
          ),0
        )
        else v_net_pnl*weight/total_weight
      end as allocated_pnl
    from position_rows
  )
  insert into public.execution_risk_closed_trades(idempotency_key,symbol,net_pnl,closed_ms)
  select a.idempotency_key,v_symbol,a.allocated_pnl,v_ts from allocations a;

  update public.execution_risk_reservations
    set status='CLOSED', updated_ms=v_ts
    where idempotency_key in (select jsonb_array_elements_text(v_keys))
      and status='OPEN';

  insert into public.execution_risk_manual_close_events(
    close_client_order_id,symbol,side,close_order_id,reservation_keys,net_pnl,closed_ms
  ) values (v_client_id,v_symbol,v_side,v_close_order_id,v_keys,v_net_pnl,v_ts);

  select coalesce(jsonb_agg(to_jsonb(r) order by r.created_ms,r.idempotency_key),'[]'::jsonb)
    into v_result
  from public.execution_risk_reservations r
  where r.idempotency_key in (select jsonb_array_elements_text(v_keys));

  return jsonb_build_object(
    'status','CLOSED','idempotent_replay',false,'symbol',v_symbol,'side',v_side,
    'close_order_id',v_close_order_id,'net_pnl',v_net_pnl,
    'reservation_keys',v_keys,'closed_reservations',v_result
  );
end;
$$;

revoke all on function public.execution_risk_close_manual_group(jsonb) from public, anon, authenticated;
grant execute on function public.execution_risk_close_manual_group(jsonb) to service_role;
 or v_close_order_id = ''
     or v_net_pnl is null or v_net_pnl::text in ('NaN','Infinity','-Infinity') then
    raise exception 'INVALID_MANUAL_GROUP_CLOSE_INPUT';
  end if;

  perform pg_advisory_xact_lock(hashtext('manual-group-close:' || v_symbol));

  select * into v_existing
  from public.execution_risk_manual_close_events
  where close_client_order_id = v_client_id;
  if found then
    if v_existing.symbol <> v_symbol or v_existing.side <> v_side or v_existing.close_order_id <> v_close_order_id then
      raise exception 'MANUAL_GROUP_CLOSE_IDEMPOTENCY_CONFLICT';
    end if;
    select coalesce(jsonb_agg(to_jsonb(r) order by r.created_ms, r.idempotency_key), '[]'::jsonb)
      into v_result
    from public.execution_risk_reservations r
    where r.idempotency_key in (select jsonb_array_elements_text(v_existing.reservation_keys));
    return jsonb_build_object(
      'status','CLOSED','idempotent_replay',true,'symbol',v_symbol,'side',v_side,
      'close_order_id',v_close_order_id,'net_pnl',v_existing.net_pnl,
      'reservation_keys',v_existing.reservation_keys,'closed_reservations',v_result
    );
  end if;

  select coalesce(jsonb_agg(to_jsonb(x.idempotency_key) order by x.created_ms, x.idempotency_key),'[]'::jsonb),
         count(*),
         coalesce(sum(coalesce(nullif(x.filled_notional,0),x.filled_quantity*x.entry_price)),0)
    into v_keys, v_count, v_total_weight
  from (
    select *
    from public.execution_risk_reservations
    where symbol=v_symbol and side=v_side
      and execution_mode='MANUAL_DEMO' and status='OPEN'
    order by created_ms, idempotency_key
    for update
  ) x;

  if v_count = 0 then raise exception 'NO_OPEN_MANUAL_POSITION_TO_CLOSE'; end if;
  if v_total_weight <= 0 or v_total_weight::text in ('NaN','Infinity','-Infinity') then
    raise exception 'MANUAL_GROUP_CLOSE_HAS_NO_VERIFIED_NOTIONAL';
  end if;

  if exists (
    select 1
    from public.execution_risk_protective_orders p
    where p.idempotency_key in (select jsonb_array_elements_text(v_keys))
      and p.status in ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN')
  ) then
    raise exception 'MANUAL_GROUP_PROTECTION_NOT_TERMINAL';
  end if;

  with position_rows as (
    select r.idempotency_key,
           coalesce(nullif(r.filled_notional,0),r.filled_quantity*r.entry_price) as weight,
           row_number() over(order by r.created_ms,r.idempotency_key) as rn,
           count(*) over() as cnt,
           sum(coalesce(nullif(r.filled_notional,0),r.filled_quantity*r.entry_price)) over() as total_weight
    from public.execution_risk_reservations r
    where r.idempotency_key in (select jsonb_array_elements_text(v_keys))
  ), allocations as (
    select idempotency_key,
      case when rn=cnt
        then v_net_pnl - coalesce(
          sum(v_net_pnl*weight/total_weight) over (
            order by rn rows between unbounded preceding and 1 preceding
          ),0
        )
        else v_net_pnl*weight/total_weight
      end as allocated_pnl
    from position_rows
  )
  insert into public.execution_risk_closed_trades(idempotency_key,symbol,net_pnl,closed_ms)
  select a.idempotency_key,v_symbol,a.allocated_pnl,v_ts from allocations a;

  update public.execution_risk_reservations
    set status='CLOSED', updated_ms=v_ts
    where idempotency_key in (select jsonb_array_elements_text(v_keys))
      and status='OPEN';

  insert into public.execution_risk_manual_close_events(
    close_client_order_id,symbol,side,close_order_id,reservation_keys,net_pnl,closed_ms
  ) values (v_client_id,v_symbol,v_side,v_close_order_id,v_keys,v_net_pnl,v_ts);

  select coalesce(jsonb_agg(to_jsonb(r) order by r.created_ms,r.idempotency_key),'[]'::jsonb)
    into v_result
  from public.execution_risk_reservations r
  where r.idempotency_key in (select jsonb_array_elements_text(v_keys));

  return jsonb_build_object(
    'status','CLOSED','idempotent_replay',false,'symbol',v_symbol,'side',v_side,
    'close_order_id',v_close_order_id,'net_pnl',v_net_pnl,
    'reservation_keys',v_keys,'closed_reservations',v_result
  );
end;
$$;

revoke all on function public.execution_risk_close_manual_group(jsonb) from public, anon, authenticated;
grant execute on function public.execution_risk_close_manual_group(jsonb) to service_role;
