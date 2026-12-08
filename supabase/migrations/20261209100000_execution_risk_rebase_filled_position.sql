-- Atomically rebase a confirmed fill to the final fill-derived stop.
-- Uses the same transaction-wide advisory lock as execution_risk_transition.
create or replace function public.execution_risk_rebase_filled_position(p_payload jsonb)
returns jsonb language plpgsql security invoker set search_path = '' as $$
declare
  k text := nullif(p_payload->>'key','');
  entry_value float8; stop_value float8;
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
  r public.execution_risk_reservations%rowtype;
  qty float8; fee float8; risk_value float8; exposure_value float8;
  total_exposure float8; total_risk float8; daily_net float8; day_start bigint;
  max_exposure float8; max_open_risk float8; max_daily_loss float8;
  breaches text[] := array[]::text[]; result jsonb;
begin
  if jsonb_typeof(p_payload) is distinct from 'object' or k is null
     or length(k) not between 1 and 128
     or nullif(p_payload->>'entry_price','') is null
     or nullif(p_payload->>'stop_loss_price','') is null then
    raise exception 'INVALID_RISK_REBASE_REQUEST';
  end if;
  begin
    entry_value := (p_payload->>'entry_price')::float8;
    stop_value := (p_payload->>'stop_loss_price')::float8;
  exception when invalid_text_representation or numeric_value_out_of_range then
    raise exception 'INVALID_RISK_REBASE_NUMERIC_INPUT';
  end;
  if entry_value is null or stop_value is null or entry_value<=0 or stop_value<=0
     or entry_value::text in ('NaN','Infinity','-Infinity')
     or stop_value::text in ('NaN','Infinity','-Infinity') or ts<=0 then
    raise exception 'INVALID_RISK_REBASE_NUMERIC_INPUT';
  end if;
  perform pg_advisory_xact_lock(7319061201);
  select * into r from public.execution_risk_reservations where idempotency_key=k for update;
  if not found or r.status<>'OPEN' then raise exception 'RISK_REBASE_REQUIRES_CONFIRMED_OPEN_POSITION'; end if;
  qty:=r.filled_quantity;
  if qty is null or qty<=0 or r.filled_notional is null or r.filled_notional<=0
     or abs(entry_value-r.filled_notional/qty)>greatest(1e-8,abs(entry_value)*1e-9) then
    raise exception 'RISK_REBASE_ENTRY_MUST_MATCH_AUTHORITATIVE_FILLS';
  end if;
  if (r.side='BUY' and stop_value>=entry_value) or (r.side='SELL' and stop_value<=entry_value) then
    raise exception 'RISK_REBASE_STOP_IS_NOT_PROTECTIVE';
  end if;
  fee:=r.fee_rate;
  risk_value:=qty*abs(entry_value-stop_value)+qty*(entry_value+stop_value)*fee;
  exposure_value:=qty*entry_value;
  if risk_value<=0 or exposure_value<=0
     or risk_value::text in ('NaN','Infinity','-Infinity')
     or exposure_value::text in ('NaN','Infinity','-Infinity') then
    raise exception 'RISK_REBASE_CALCULATION_INVALID';
  end if;
  update public.execution_risk_fill_events
    set risk_cash=quantity*(abs(entry_value-stop_value)+(entry_value+stop_value)*fee)
    where idempotency_key=k;
  update public.execution_risk_reservations
    set entry_price=entry_value,stop_loss_price=stop_value,notional=exposure_value,
        risk_cash=risk_value,filled_risk_cash=risk_value,updated_ms=ts
    where idempotency_key=k returning * into r;
  select
    coalesce(sum(case when status='OPEN' then filled_notional
      when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
      then filled_notional+greatest(0,quantity-filled_quantity)*entry_price else notional end),0),
    coalesce(sum(case when status='OPEN' then filled_risk_cash
      when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
      then filled_risk_cash+greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)
        +greatest(0,quantity-filled_quantity)*(entry_price+stop_loss_price)*fee_rate else risk_cash end),0),
    min(max_total_exposure_cash),min(max_total_open_risk_cash),min(max_daily_loss_cash)
    into total_exposure,total_risk,max_exposure,max_open_risk,max_daily_loss
    from public.execution_risk_reservations where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN');
  day_start:=(extract(epoch from (date_trunc('day',to_timestamp(ts/1000.0) at time zone 'UTC') at time zone 'UTC'))*1000)::bigint;
  select coalesce(sum(net_pnl),0) into daily_net from public.execution_risk_closed_trades
    where closed_ms between day_start and ts;
  if risk_value>r.max_risk_per_trade_cash then breaches:=array_append(breaches,'PER_TRADE_RISK_LIMIT_BREACHED_AFTER_STOP_REBASE'); end if;
  if exposure_value>r.max_position_notional_cash then breaches:=array_append(breaches,'POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_STOP_REBASE'); end if;
  if total_exposure>max_exposure then breaches:=array_append(breaches,'TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_STOP_REBASE'); end if;
  if total_risk>max_open_risk then breaches:=array_append(breaches,'TOTAL_OPEN_RISK_LIMIT_BREACHED_AFTER_STOP_REBASE'); end if;
  if greatest(0,-daily_net)+total_risk>max_daily_loss then breaches:=array_append(breaches,'DAILY_LOSS_RISK_BUDGET_BREACHED_AFTER_STOP_REBASE'); end if;
  if cardinality(breaches)>0 then
    update public.execution_risk_reservations set risk_breach_reason=left(array_to_string(breaches,','),150) where idempotency_key=k;
    update public.execution_risk_control_state set kill_switch_active=true,
      kill_switch_reason=left('POST_FILL_STOP_REBASE_RISK_BREACH:'||array_to_string(breaches,','),160),
      updated_ms=ts where singleton_id=1;
  end if;
  select to_jsonb(x) into result from public.execution_risk_reservations x where idempotency_key=k;
  return result||jsonb_build_object('risk_breach',to_jsonb(breaches));
end;
$$;
revoke all on function public.execution_risk_rebase_filled_position(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_rebase_filled_position(jsonb) to service_role;
