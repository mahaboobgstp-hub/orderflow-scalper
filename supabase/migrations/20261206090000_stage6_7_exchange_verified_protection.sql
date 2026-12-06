-- Persist exchange-side evidence atomically with the existing guarded protection transition.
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
  result jsonb;
  pid text := p_payload->>'protection_id';
  v jsonb := p_payload->'verified_values';
  sym text := upper(v->>'symbol');
  side_value text := upper(v->>'side');
  kind text := upper(v->>'type');
  trigger_value double precision := (v->>'trigger_price')::double precision;
  qty double precision := (p_payload->>'position_quantity')::double precision;
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
begin
  if pid is null or sym is null or side_value not in ('BUY','SELL') or
     kind not in ('STOP_MARKET','TAKE_PROFIT_MARKET') or trigger_value is null or
     trigger_value <= 0 or trigger_value >= 'Infinity'::float8 or qty is null or qty <= 0 or qty >= 'Infinity'::float8 then
    raise exception 'INVALID_EXCHANGE_PROTECTION_EVIDENCE';
  end if;
  result := public.execution_risk_transition(p_payload - 'verified_values' - 'position_quantity');
  update public.execution_risk_protective_orders
    set exchange_symbol=sym, exchange_side=side_value, exchange_type=kind,
        exchange_trigger_price=trigger_value, exchange_status=upper(p_payload->>'exchange_status'),
        verified_at_ms=ts, verified_position_quantity=qty
    where protection_id=pid and status='CONFIRMED'
      and exchange_order_id=p_payload->>'exchange_order_id';
  if not found then raise exception 'VERIFIED_PROTECTION_RECORD_NOT_FOUND'; end if;
  select to_jsonb(x) into result from public.execution_risk_protective_orders x where protection_id=pid;
  return result;
end;
$$;

revoke all on function public.execution_risk_confirm_protection_verified(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_confirm_protection_verified(jsonb) to service_role;
