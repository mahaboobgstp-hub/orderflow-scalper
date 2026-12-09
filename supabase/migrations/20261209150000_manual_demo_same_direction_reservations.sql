-- Step 1A: allow additional confirmed same-direction Manual Demo reservations.
-- Opposite-side, autonomous, and unresolved same-symbol reservations remain locked.
-- The existing advisory transaction lock makes the eligibility and aggregate cap check atomic.
create or replace function public.execution_risk_reserve_entry(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  v_key text := p_payload->>'idempotency_key';
  v_mode text := upper(coalesce(p_payload->>'execution_mode','AUTONOMOUS_DEMO'));
  v_client text := p_payload->>'client_order_id';
  v_symbol text := upper(p_payload->>'symbol');
  v_side text := upper(p_payload->>'side');
  v_qty double precision := (p_payload->>'quantity')::double precision;
  v_entry double precision := (p_payload->>'entry_price')::double precision;
  v_stop double precision := (p_payload->>'stop_loss_price')::double precision;
  v_fee double precision := coalesce((p_payload->>'fee_rate')::double precision,0.0004);
  v_equity double precision := (p_payload->>'equity')::double precision;
  v_leverage double precision := (p_payload->>'leverage')::double precision;
  v_now bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
  v_day_start bigint;
  v_daily_pct double precision := coalesce((p_payload->>'max_daily_loss_pct')::double precision,2.0);
  v_exposure_pct double precision := coalesce((p_payload->>'max_total_exposure_pct')::double precision,25.0);
  v_position_pct double precision := coalesce((p_payload->>'max_position_notional_pct')::double precision,25.0);
  v_open_risk_pct double precision := coalesce((p_payload->>'max_total_open_risk_pct')::double precision,3.0);
  v_trade_risk_pct double precision := coalesce((p_payload->>'max_risk_per_trade_pct')::double precision,0.5);
  v_max_leverage double precision := coalesce((p_payload->>'max_leverage')::double precision,5.0);
  v_max_trades integer := coalesce((p_payload->>'max_trades_per_day')::integer,20);
  v_max_positions integer := coalesce((p_payload->>'max_open_positions')::integer,10);
  v_same_symbol_cooldown_seconds integer := coalesce((p_payload->>'same_symbol_cooldown_seconds')::integer,120);
  v_max_losses integer := coalesce((p_payload->>'max_consecutive_losses')::integer,3);
  v_notional double precision;
  v_risk double precision;
  v_daily_limit double precision;
  v_single_limit double precision;
  v_total_limit double precision;
  v_open_limit double precision;
  v_per_trade_limit double precision;
  v_active_notional double precision;
  v_active_risk double precision;
  v_active_positions integer;
  v_symbol_active_notional double precision;
  v_symbol_active_risk double precision;
  v_daily_net double precision;
  v_daily_entries integer;
  v_consecutive integer;
  v_existing public.execution_risk_reservations%rowtype;
  v_kill boolean;
begin
  if v_mode not in ('MANUAL_DEMO','AUTONOMOUS_DEMO') then raise exception 'INVALID_EXECUTION_MODE'; end if;
  if v_key is null or length(v_key) not between 1 and 128
     or v_client is null or v_client !~ '^[A-Za-z0-9_-]{1,36}$'
     or v_symbol is null or v_symbol !~ '^[A-Z0-9]{1,30}$'
     or v_side not in ('BUY','SELL')
     or v_qty is null or v_qty <= 0 or v_entry is null or v_entry <= 0
     or v_stop is null or v_stop <= 0 or v_equity is null or v_equity <= 0
     or v_leverage is null or v_leverage < 1 or v_fee < 0 or v_fee > 0.05
     or v_same_symbol_cooldown_seconds < 0 or v_same_symbol_cooldown_seconds > 3600
     or v_max_positions < 1 or v_max_positions > 10 then
    raise exception 'INVALID_RESERVATION_INPUT';
  end if;
  if (v_side='BUY' and v_stop>=v_entry) or (v_side='SELL' and v_stop<=v_entry) then
    raise exception 'STOP_NOT_PROTECTIVE';
  end if;

  v_notional := v_qty*v_entry;
  v_risk := v_qty*abs(v_entry-v_stop)+v_qty*(v_entry+v_stop)*v_fee;
  v_daily_limit := v_equity*v_daily_pct/100;
  v_single_limit := v_equity*v_position_pct/100;
  v_total_limit := v_equity*v_exposure_pct/100;
  v_open_limit := v_equity*v_open_risk_pct/100;
  v_per_trade_limit := v_equity*v_trade_risk_pct/100;

  if v_risk>v_per_trade_limit then raise exception 'PER_TRADE_RISK_LIMIT_EXCEEDED'; end if;
  if v_notional>v_single_limit then raise exception 'SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED'; end if;
  if v_leverage>v_max_leverage then raise exception 'MAX_LEVERAGE_EXCEEDED'; end if;

  perform pg_advisory_xact_lock(7319061201);
  select kill_switch_active into v_kill
  from public.execution_risk_control_state where singleton_id=1 for update;
  if v_mode <> 'MANUAL_DEMO' and (v_kill is null or v_kill) then raise exception 'RISK_KILL_SWITCH_ACTIVE_OR_UNINITIALIZED'; end if;

  select * into v_existing from public.execution_risk_reservations where idempotency_key=v_key;
  if found then
    if v_existing.execution_mode=v_mode and v_existing.client_order_id=v_client and v_existing.symbol=v_symbol and v_existing.side=v_side
       and v_existing.quantity=v_qty and v_existing.entry_price=v_entry
       and v_existing.stop_loss_price=v_stop and v_existing.fee_rate=v_fee
       and v_existing.notional=v_notional and v_existing.risk_cash=v_risk
       and v_existing.leverage=v_leverage then
      return to_jsonb(v_existing);
    end if;
    raise exception 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_ORDER';
  end if;

  if v_mode = 'MANUAL_DEMO' then
    -- Add-ons are permitted only to a fully confirmed Manual Demo position
    -- on the same side. Any in-flight, ambiguous, partial, or autonomous
    -- reservation for this symbol keeps the symbol locked.
    if exists(
      select 1 from public.execution_risk_reservations
      where symbol=v_symbol and status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')
    ) then
      if exists(
        select 1 from public.execution_risk_reservations
        where symbol=v_symbol and status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')
          and (execution_mode <> 'MANUAL_DEMO' or status <> 'OPEN' or side <> v_side)
      ) then
        raise exception 'SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT';
      end if;
      select coalesce(sum(filled_notional),0), coalesce(sum(filled_risk_cash),0)
        into v_symbol_active_notional, v_symbol_active_risk
      from public.execution_risk_reservations
      where symbol=v_symbol and execution_mode='MANUAL_DEMO' and side=v_side and status='OPEN';
      if v_symbol_active_notional + v_notional > v_single_limit then
        raise exception 'AGGREGATE_POSITION_NOTIONAL_LIMIT_EXCEEDED';
      end if;
      if v_symbol_active_risk + v_risk > v_open_limit then
        raise exception 'AGGREGATE_POSITION_RISK_LIMIT_EXCEEDED';
      end if;
    end if;
  else
    if exists(select 1 from public.execution_risk_reservations
              where symbol=v_symbol and status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')) then
      raise exception 'DUPLICATE_SYMBOL_ACTIVE_RESERVATION';
    end if;
  end if;

  if v_mode <> 'MANUAL_DEMO' and v_same_symbol_cooldown_seconds > 0 and (
    exists(
      select 1 from public.execution_risk_reservations
      where symbol=v_symbol and status<>'RELEASED'
        and created_ms > v_now - (v_same_symbol_cooldown_seconds::bigint * 1000)
    )
    or exists(
      select 1 from public.execution_risk_closed_trades
      where symbol=v_symbol
        and closed_ms > v_now - (v_same_symbol_cooldown_seconds::bigint * 1000)
    )
  ) then
    raise exception 'SAME_SYMBOL_ENTRY_COOLDOWN_ACTIVE';
  end if;

  select coalesce(sum(
    case when status='OPEN' then filled_notional
         when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
           then filled_notional + greatest(0,quantity-filled_quantity)*entry_price
         else notional end
  ),0),
  coalesce(sum(
    case when status='OPEN' then filled_risk_cash
         when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
           then filled_risk_cash + greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)
                + greatest(0,quantity-filled_quantity)*(entry_price+stop_loss_price)*fee_rate
         else risk_cash end
  ),0),
  count(distinct symbol)
  into v_active_notional,v_active_risk,v_active_positions
  from public.execution_risk_reservations
  where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN');

  if v_mode <> 'MANUAL_DEMO' then
    if v_active_notional+v_notional>v_total_limit then raise exception 'TOTAL_EXPOSURE_LIMIT_EXCEEDED'; end if;
    if v_active_risk+v_risk>v_open_limit then raise exception 'TOTAL_OPEN_RISK_LIMIT_EXCEEDED'; end if;
    if v_active_positions+1>v_max_positions then raise exception 'MAX_OPEN_POSITIONS_REACHED'; end if;
  end if;

  v_day_start := (extract(epoch from (date_trunc('day',to_timestamp(v_now/1000.0) at time zone 'UTC') at time zone 'UTC'))*1000)::bigint;
  select coalesce(sum(net_pnl),0) into v_daily_net
  from public.execution_risk_closed_trades where closed_ms between v_day_start and v_now;
  if v_mode <> 'MANUAL_DEMO' and (greatest(0,-v_daily_net)>=v_daily_limit or greatest(0,-v_daily_net)+v_active_risk+v_risk>v_daily_limit) then
    raise exception 'DAILY_LOSS_RISK_BUDGET_EXCEEDED';
  end if;

  select count(*) into v_daily_entries from public.execution_risk_reservations
  where created_ms between v_day_start and v_now and status<>'RELEASED';
  if v_mode <> 'MANUAL_DEMO' and v_daily_entries>=v_max_trades then raise exception 'DAILY_TRADE_LIMIT_REACHED'; end if;

  with ordered_losses as (
    select net_pnl,row_number() over(order by closed_ms desc,idempotency_key desc) as rn
    from public.execution_risk_closed_trades where closed_ms between v_day_start and v_now
  )
  select count(*) into v_consecutive from ordered_losses
  where rn <= (select coalesce(min(rn) filter(where net_pnl>=0),2147483647)-1 from ordered_losses)
    and net_pnl<0;
  if v_mode <> 'MANUAL_DEMO' and v_consecutive>=v_max_losses then raise exception 'CONSECUTIVE_LOSS_LIMIT_REACHED'; end if;

  insert into public.execution_risk_reservations(
    idempotency_key,client_order_id,symbol,side,quantity,entry_price,stop_loss_price,execution_mode,
    fee_rate,equity,max_daily_loss_cash,max_total_exposure_cash,max_total_open_risk_cash,
    max_position_notional_cash,max_risk_per_trade_cash,max_consecutive_losses,
    notional,risk_cash,leverage,status,created_ms,updated_ms
  ) values (
    v_key,v_client,v_symbol,v_side,v_qty,v_entry,v_stop,v_mode,v_fee,v_equity,v_daily_limit,
    v_total_limit,v_open_limit,v_single_limit,v_per_trade_limit,v_max_losses,
    v_notional,v_risk,v_leverage,'RESERVED',v_now,v_now
  ) returning * into v_existing;
  return to_jsonb(v_existing);
end;
$$;

revoke all on function public.execution_risk_reserve_entry(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_reserve_entry(jsonb) to service_role;
