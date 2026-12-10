-- Durable, idempotent Binance exit-trade ingestion and deterministic FIFO lot allocation.
-- Apply identically to production schema and isolated Stage 2 schema; this migration
-- creates no orders and does not alter risk limits or kill-switch behavior.
begin;

create table if not exists public.execution_risk_exit_fill_events (
  trade_id text primary key,
  symbol text not null,
  closing_side text not null check (closing_side in ('BUY','SELL')),
  position_side text not null check (position_side in ('BOTH','LONG','SHORT')),
  quantity double precision not null check (quantity > 0),
  price double precision not null check (price > 0),
  realized_pnl double precision not null,
  commission double precision not null check (commission >= 0),
  trade_time_ms bigint not null,
  order_id text,
  client_order_id text,
  payload_hash text not null,
  created_ms bigint not null
);

create table if not exists public.execution_risk_exit_allocations (
  trade_id text not null references public.execution_risk_exit_fill_events(trade_id),
  idempotency_key text not null references public.execution_risk_reservations(idempotency_key),
  allocation_sequence integer not null,
  quantity double precision not null check (quantity > 0),
  realized_pnl double precision not null,
  commission double precision not null check (commission >= 0),
  created_ms bigint not null,
  primary key (trade_id,idempotency_key),
  unique (trade_id,allocation_sequence)
);

alter table public.execution_risk_exit_fill_events enable row level security;
alter table public.execution_risk_exit_allocations enable row level security;
revoke all on public.execution_risk_exit_fill_events, public.execution_risk_exit_allocations from public, anon, authenticated;
grant select, insert, update, delete on public.execution_risk_exit_fill_events, public.execution_risk_exit_allocations to service_role;

create or replace function public.execution_risk_allocate_exit(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  v_trade_id text := p_payload->>'trade_id';
  v_symbol text := upper(trim(p_payload->>'symbol'));
  v_closing_side text := upper(p_payload->>'closing_side');
  v_position_side text := upper(coalesce(p_payload->>'position_side','BOTH'));
  v_entry_side text;
  v_qty double precision := (p_payload->>'quantity')::double precision;
  v_price double precision := (p_payload->>'price')::double precision;
  v_pnl double precision := (p_payload->>'realized_pnl')::double precision;
  v_fee double precision := (p_payload->>'commission')::double precision;
  v_time bigint := (p_payload->>'trade_time_ms')::bigint;
  v_now bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
  v_hash text;
  v_existing text;
  v_remaining double precision;
  v_lot record;
  v_event record;
  v_lot_remaining double precision;
  v_event_remaining double precision;
  v_event_alloc jsonb;
  v_ratio double precision;
  v_take double precision;
  v_seq integer := 0;
  v_alloc jsonb := '[]'::jsonb;
  v_tol double precision;
begin
  if coalesce((p_payload->>'history_complete')::boolean,false) is not true then
    raise exception 'EXIT_TRADE_HISTORY_INCOMPLETE';
  end if;
  if v_trade_id is null or length(v_trade_id) not between 1 and 128
     or v_symbol is null or v_symbol='' or v_closing_side not in ('BUY','SELL')
     or v_qty is null or v_qty<=0 or v_price is null or v_price<=0
     or v_pnl is null or v_fee is null or v_fee<0 or v_time is null then
    raise exception 'INVALID_EXIT_TRADE_INPUT';
  end if;
  if v_position_side not in ('BOTH','LONG','SHORT') then
    raise exception 'AMBIGUOUS_EXIT_POSITION_SIDE';
  end if;
  v_entry_side := case when v_closing_side='SELL' then 'BUY' else 'SELL' end;
  if (v_position_side='LONG' and v_entry_side<>'BUY')
     or (v_position_side='SHORT' and v_entry_side<>'SELL') then
    raise exception 'EXIT_SIDE_POSITION_SIDE_MISMATCH';
  end if;

  perform pg_advisory_xact_lock(7319061201);
  v_hash := encode(digest(convert_to(jsonb_build_object(
    'trade_id',v_trade_id,'symbol',v_symbol,'closing_side',v_closing_side,
    'position_side',v_position_side,'quantity',v_qty,'price',v_price,
    'realized_pnl',v_pnl,'commission',v_fee,'trade_time_ms',v_time,
    'order_id',p_payload->>'order_id','client_order_id',p_payload->>'client_order_id'
  )::text,'UTF8'),'sha256'),'hex');

  select payload_hash into v_existing
    from public.execution_risk_exit_fill_events where trade_id=v_trade_id for update;
  if found then
    if v_existing<>v_hash then raise exception 'EXIT_TRADE_ID_REUSED_WITH_DIFFERENT_PAYLOAD'; end if;
    select coalesce(jsonb_agg(to_jsonb(a) order by a.allocation_sequence),'[]'::jsonb)
      into v_alloc from public.execution_risk_exit_allocations a where a.trade_id=v_trade_id;
    return jsonb_build_object('trade_id',v_trade_id,'allocations',v_alloc,'idempotent_replay',true);
  end if;

  if exists (
    select 1 from public.execution_risk_reservations r
    where r.symbol=v_symbol and r.status in ('OPEN','PARTIAL')
      and r.side<>v_entry_side
      and greatest(0,r.filled_quantity-coalesce((select sum(a.quantity)
        from public.execution_risk_exit_allocations a where a.idempotency_key=r.idempotency_key),0))>1e-12
  ) then raise exception 'MIXED_DIRECTION_EXIT_LOTS'; end if;

  select coalesce(sum(greatest(0,r.filled_quantity-coalesce(x.exited,0))),0)
    into v_remaining
    from public.execution_risk_reservations r
    left join lateral (select sum(a.quantity) exited from public.execution_risk_exit_allocations a
      where a.idempotency_key=r.idempotency_key) x on true
    where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL');
  v_tol := greatest(1e-12,v_qty*1e-9);
  if v_qty>v_remaining+v_tol then raise exception 'EXIT_EXCEEDS_REMAINING_ENTRY_QUANTITY'; end if;

  insert into public.execution_risk_exit_fill_events
    (trade_id,symbol,closing_side,position_side,quantity,price,realized_pnl,commission,
     trade_time_ms,order_id,client_order_id,payload_hash,created_ms)
  values (v_trade_id,v_symbol,v_closing_side,v_position_side,v_qty,v_price,v_pnl,v_fee,
    v_time,nullif(p_payload->>'order_id',''),nullif(p_payload->>'client_order_id',''),v_hash,v_now);

  -- Rebuild all allocations for this symbol in exchange execution-time order.
  -- This makes delayed/reordered private-stream delivery converge deterministically.
  delete from public.execution_risk_exit_allocations a
    where a.trade_id in (select e.trade_id from public.execution_risk_exit_fill_events e where e.symbol=v_symbol);

  v_alloc := '[]'::jsonb;
  for v_event in
    select * from public.execution_risk_exit_fill_events
    where symbol=v_symbol order by trade_time_ms asc,trade_id asc
  loop
    v_event_remaining := v_event.quantity;
    v_event_alloc := '[]'::jsonb;
    for v_lot in
      select r.idempotency_key,r.filled_quantity,
        greatest(0,r.filled_quantity-coalesce(x.exited,0)) remaining_qty
      from public.execution_risk_reservations r
      left join lateral (select sum(a.quantity) exited from public.execution_risk_exit_allocations a
        where a.idempotency_key=r.idempotency_key) x on true
      where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL')
      order by r.created_ms asc,r.idempotency_key asc
      for update of r
    loop
      exit when v_event_remaining<=v_tol;
      v_lot_remaining := v_lot.remaining_qty;
      if v_lot_remaining>v_tol then
        v_take := least(v_lot_remaining,v_event_remaining);
        v_ratio := v_take/v_event.quantity;
        insert into public.execution_risk_exit_allocations
          (trade_id,idempotency_key,allocation_sequence,quantity,realized_pnl,commission,created_ms)
        values (v_event.trade_id,v_lot.idempotency_key,jsonb_array_length(v_event_alloc),v_take,
          v_event.realized_pnl*v_ratio,v_event.commission*v_ratio,v_now);
        v_event_alloc := v_event_alloc || jsonb_build_array(jsonb_build_object(
          'trade_id',v_event.trade_id,'idempotency_key',v_lot.idempotency_key,
          'allocation_sequence',jsonb_array_length(v_event_alloc),'quantity',v_take,
          'realized_pnl',v_event.realized_pnl*v_ratio,'commission',v_event.commission*v_ratio));
        v_event_remaining := v_event_remaining-v_take;
      end if;
    end loop;
    if v_event_remaining>v_tol then raise exception 'EXIT_ALLOCATION_INCOMPLETE'; end if;
    if v_event.trade_id=v_trade_id then v_alloc:=v_event_alloc; end if;
  end loop;
  return jsonb_build_object('trade_id',v_trade_id,'allocations',v_alloc,
    'allocated_quantity',v_qty-v_remaining,'idempotent_replay',false);
end;
$$;

-- Stage 2 receives schema-local copies of both tables and the RPC.
create table if not exists stage2_test.execution_risk_exit_fill_events
  (like public.execution_risk_exit_fill_events including all);
create table if not exists stage2_test.execution_risk_exit_allocations
  (like public.execution_risk_exit_allocations including all);
alter table stage2_test.execution_risk_exit_allocations
  drop constraint if exists execution_risk_exit_allocations_trade_id_fkey,
  drop constraint if exists execution_risk_exit_allocations_idempotency_key_fkey;
alter table stage2_test.execution_risk_exit_fill_events
  drop constraint if exists execution_risk_exit_fill_events_pkey;
alter table stage2_test.execution_risk_exit_fill_events
  add constraint execution_risk_exit_fill_events_pkey primary key (trade_id);
alter table stage2_test.execution_risk_exit_allocations
  add constraint stage2_exit_alloc_event_fk foreign key (trade_id)
    references stage2_test.execution_risk_exit_fill_events(trade_id),
  add constraint stage2_exit_alloc_reservation_fk foreign key (idempotency_key)
    references stage2_test.execution_risk_reservations(idempotency_key);
alter table stage2_test.execution_risk_exit_fill_events enable row level security;
alter table stage2_test.execution_risk_exit_allocations enable row level security;
revoke all on stage2_test.execution_risk_exit_fill_events, stage2_test.execution_risk_exit_allocations from public, anon, authenticated;
grant select, insert, update, delete on stage2_test.execution_risk_exit_fill_events, stage2_test.execution_risk_exit_allocations to service_role;

do $$
declare v_definition text;
begin
  select pg_get_functiondef('public.execution_risk_allocate_exit(jsonb)'::regprocedure) into v_definition;
  v_definition := replace(v_definition,
    'FUNCTION public.execution_risk_allocate_exit',
    'FUNCTION stage2_test.execution_risk_allocate_exit');
  v_definition := replace(v_definition, 'public.', 'stage2_test.');
  execute v_definition;
end $$;

grant execute on function public.execution_risk_allocate_exit(jsonb) to service_role;
grant execute on function stage2_test.execution_risk_allocate_exit(jsonb) to service_role;
commit;
