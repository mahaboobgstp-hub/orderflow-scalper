-- Enforce aggregate post-fill budgets and realized-loss halts inside the DB transaction.
create or replace function public.execution_risk_after_reservation_update()
returns trigger language plpgsql security invoker set search_path=''
as $$
declare v_exposure float8; v_open_risk float8; v_daily_net float8; v_day_start bigint;
 v_reason text[]:=array[]::text[];
begin
 if new.status not in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN') then return new; end if;
 select coalesce(sum(case when status='OPEN' then filled_notional
   when status in ('PARTIAL','UNKNOWN') and filled_quantity>0 then filled_notional+greatest(0,quantity-filled_quantity)*entry_price
   else notional end),0),
  coalesce(sum(case when status='OPEN' then filled_risk_cash
   when status in ('PARTIAL','UNKNOWN') and filled_quantity>0 then filled_risk_cash+
    greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)+
    greatest(0,quantity-filled_quantity)*(entry_price+stop_loss_price)*fee_rate
   else risk_cash end),0)
 into v_exposure,v_open_risk from public.execution_risk_reservations
 where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN');
 v_day_start:=(extract(epoch from (date_trunc('day',to_timestamp(new.updated_ms/1000.0) at time zone 'UTC') at time zone 'UTC'))*1000)::bigint;
 select coalesce(sum(net_pnl),0) into v_daily_net from public.execution_risk_closed_trades
 where closed_ms between v_day_start and new.updated_ms;
 if v_exposure>new.max_total_exposure_cash then v_reason:=array_append(v_reason,'TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL'); end if;
 if v_open_risk>new.max_total_open_risk_cash then v_reason:=array_append(v_reason,'TOTAL_OPEN_RISK_LIMIT_BREACHED_AFTER_FILL'); end if;
 if greatest(0,-v_daily_net)+v_open_risk>new.max_daily_loss_cash then v_reason:=array_append(v_reason,'DAILY_LOSS_RISK_BUDGET_BREACHED_AFTER_FILL'); end if;
 if cardinality(v_reason)>0 then
  update public.execution_risk_reservations set risk_breach_reason=left(concat_ws(',',nullif(risk_breach_reason,''),array_to_string(v_reason,',')),150)
   where idempotency_key=new.idempotency_key;
  update public.execution_risk_control_state set kill_switch_active=true,
   kill_switch_reason=left('POST_FILL_RISK_BREACH:'||array_to_string(v_reason,','),160),updated_ms=new.updated_ms where singleton_id=1;
 end if;
 return new;
end; $$;
drop trigger if exists execution_risk_reservation_budget_guard on public.execution_risk_reservations;
create trigger execution_risk_reservation_budget_guard
after update of filled_quantity,filled_notional,filled_risk_cash,status
on public.execution_risk_reservations
for each row execute function public.execution_risk_after_reservation_update();

create or replace function public.execution_risk_after_close()
returns trigger language plpgsql security invoker set search_path=''
as $$
declare v_day_start bigint; v_daily_net float8; v_active_risk float8; v_consecutive int:=0;
 v_max_loss float8; v_max_consecutive int; v_reason text[]:=array[]::text[];
begin
 v_day_start:=(extract(epoch from (date_trunc('day',to_timestamp(new.closed_ms/1000.0) at time zone 'UTC') at time zone 'UTC'))*1000)::bigint;
 select coalesce(sum(net_pnl),0) into v_daily_net from public.execution_risk_closed_trades
  where closed_ms between v_day_start and new.closed_ms;
 select coalesce(sum(case when status='OPEN' then filled_risk_cash
   when status in ('PARTIAL','UNKNOWN') and filled_quantity>0 then filled_risk_cash+
    greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)+
    greatest(0,quantity-filled_quantity)*(entry_price+stop_loss_price)*fee_rate
   else risk_cash end),0) into v_active_risk
  from public.execution_risk_reservations where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN');
 select max_daily_loss_cash,max_consecutive_losses into v_max_loss,v_max_consecutive
  from public.execution_risk_reservations where idempotency_key=new.idempotency_key;
 with ordered as (select net_pnl,row_number() over(order by closed_ms desc,idempotency_key desc) rn
   from public.execution_risk_closed_trades where closed_ms between v_day_start and new.closed_ms)
 select count(*) into v_consecutive from ordered
  where rn <= coalesce((select min(rn) filter(where net_pnl>=0) from ordered),2147483647)
   and net_pnl<0;
 if greatest(0,-v_daily_net)>=v_max_loss then v_reason:=array_append(v_reason,'DAILY_REALIZED_LOSS_LIMIT_REACHED'); end if;
 if greatest(0,-v_daily_net)+v_active_risk>v_max_loss then v_reason:=array_append(v_reason,'DAILY_LOSS_PLUS_OPEN_RISK_LIMIT_REACHED'); end if;
 if v_consecutive>=v_max_consecutive then v_reason:=array_append(v_reason,'MAX_CONSECUTIVE_LOSSES_REACHED'); end if;
 if cardinality(v_reason)>0 then
  update public.execution_risk_control_state set kill_switch_active=true,
   kill_switch_reason=left('CLOSED_TRADE_RISK_HALT:'||array_to_string(v_reason,','),160),updated_ms=new.closed_ms where singleton_id=1;
 end if;
 return new;
end; $$;
drop trigger if exists execution_risk_closed_trade_halt on public.execution_risk_closed_trades;
create trigger execution_risk_closed_trade_halt after insert on public.execution_risk_closed_trades
for each row execute function public.execution_risk_after_close();
