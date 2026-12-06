-- Harden the exchange-verification RPC. Evidence is accepted only when it
-- matches the durable reservation and the exact submitted protective order.
alter table public.execution_risk_protective_orders
  add column if not exists exchange_symbol text,
  add column if not exists exchange_side text,
  add column if not exists exchange_type text,
  add column if not exists exchange_trigger_price double precision,
  add column if not exists exchange_status text,
  add column if not exists verified_at_ms bigint,
  add column if not exists verified_position_quantity double precision;

create or replace function public.execution_risk_confirm_protection_verified(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  pid text := nullif(p_payload->>'protection_id','');
  exchange_oid text := nullif(p_payload->>'exchange_order_id','');
  v jsonb := p_payload->'verified_values';
  sym text := upper(nullif(v->>'symbol',''));
  side_value text := upper(nullif(v->>'side',''));
  kind text := upper(nullif(v->>'type',''));
  evidence_status text := upper(nullif(v->>'status',''));
  supplied_status text := upper(nullif(p_payload->>'exchange_status',''));
  evidence_algo_id text := nullif(v->>'algo_id','');
  trigger_value double precision;
  qty double precision;
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,
      (extract(epoch from clock_timestamp())*1000)::bigint);
  pr public.execution_risk_protective_orders%rowtype;
  r public.execution_risk_reservations%rowtype;
  expected_kind text;
  expected_qty double precision;
  tolerance double precision;
  result jsonb;
begin
  if jsonb_typeof(p_payload) is distinct from 'object'
     or jsonb_typeof(v) is distinct from 'object'
     or pid is null or exchange_oid is null
     or sym is null or side_value is null or side_value not in ('BUY','SELL')
     or kind is null or kind not in ('STOP_MARKET','TAKE_PROFIT_MARKET')
     or evidence_status is null or evidence_status not in ('NEW','ACTIVE','WORKING')
     or supplied_status is distinct from evidence_status
     or evidence_algo_id is distinct from exchange_oid
     or nullif(v->>'trigger_price','') is null
     or nullif(p_payload->>'position_quantity','') is null then
    raise exception 'INVALID_EXCHANGE_PROTECTION_EVIDENCE';
  end if;

  begin
    trigger_value := (v->>'trigger_price')::double precision;
    qty := (p_payload->>'position_quantity')::double precision;
  exception when invalid_text_representation or numeric_value_out_of_range then
    raise exception 'INVALID_EXCHANGE_PROTECTION_NUMERIC_EVIDENCE';
  end;

  if trigger_value is null or trigger_value <= 0
     or trigger_value::text in ('NaN','Infinity','-Infinity')
     or qty is null or qty <= 0
     or qty::text in ('NaN','Infinity','-Infinity')
     or ts <= 0 then
    raise exception 'INVALID_EXCHANGE_PROTECTION_NUMERIC_EVIDENCE';
  end if;

  -- Use the same transaction-wide lock as execution_risk_transition so the
  -- reservation/protection state cannot change between validation and commit.
  perform pg_advisory_xact_lock(7319061201);

  select * into pr
    from public.execution_risk_protective_orders
    where protection_id = pid
    for update;
  if not found then
    raise exception 'UNKNOWN_PROTECTION_ID';
  end if;

  select * into r
    from public.execution_risk_reservations
    where idempotency_key = pr.idempotency_key
    for update;
  if not found or r.status <> 'OPEN' then
    raise exception 'PROTECTION_REQUIRES_OPEN_POSITION';
  end if;

  expected_kind := case pr.role
    when 'STOP_LOSS' then 'STOP_MARKET'
    when 'TAKE_PROFIT' then 'TAKE_PROFIT_MARKET'
    else null
  end;
  expected_qty := abs(r.filled_quantity);
  tolerance := greatest(1e-12, expected_qty * 1e-9);

  if pr.status not in ('SUBMITTED','UNKNOWN')
     or pr.exchange_order_id is distinct from exchange_oid
     or r.symbol <> sym
     or pr.side <> side_value
     or (r.side='BUY' and side_value<>'SELL')
     or (r.side='SELL' and side_value<>'BUY')
     or expected_kind is null or expected_kind <> kind
     or abs(trigger_value - pr.trigger_price) >
          greatest(1e-10, abs(pr.trigger_price) * 1e-9)
     or expected_qty <= 0
     or abs(qty - expected_qty) > tolerance then
    raise exception 'EXCHANGE_PROTECTION_EVIDENCE_MISMATCH';
  end if;

  -- Reuse the existing lifecycle transition for the CONFIRMED state change.
  -- It validates submitted/unknown state, exchange order ID and active status.
  perform public.execution_risk_transition(jsonb_build_object(
    'action','confirm_protection',
    'protection_id',pid,
    'exchange_order_id',exchange_oid,
    'exchange_status',evidence_status,
    'now_ms',ts
  ));

  update public.execution_risk_protective_orders
    set exchange_symbol=sym,
        exchange_side=side_value,
        exchange_type=kind,
        exchange_trigger_price=trigger_value,
        exchange_status=evidence_status,
        verified_at_ms=ts,
        verified_position_quantity=qty
    where protection_id=pid
      and status='CONFIRMED'
      and exchange_order_id=exchange_oid;
  if not found then
    raise exception 'VERIFIED_PROTECTION_RECORD_NOT_FOUND';
  end if;

  select to_jsonb(x) into result
    from public.execution_risk_protective_orders x
    where protection_id=pid;
  return result;
end;
$$;

revoke all on function public.execution_risk_confirm_protection_verified(jsonb)
  from public, anon, authenticated;
grant execute on function public.execution_risk_confirm_protection_verified(jsonb)
  to service_role;
