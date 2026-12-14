-- Change the Binance Futures Demo consecutive-loss cooldown from 2 hours to 3 minutes.
-- Preserve the existing loss calculations and halt-priority protections.
create or replace function public.execution_risk_after_close()
returns trigger
language plpgsql
security invoker
set search_path=''
as $$
declare
 v_day_start bigint; v_daily_net float8; v_active_risk float8; v_consecutive int:=0;
 v_max_loss float8; v_max_consecutive int; v_reason text[]:=array[]::text[];
 v_existing_active boolean; v_existing_reason text;
 v_lock_ms bigint:=(extract(epoch from clock_timestamp())*1000)::bigint;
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
  select kill_switch_active,kill_switch_reason into v_existing_active,v_existing_reason
   from public.execution_risk_control_state where singleton_id=1 for update;
  -- Never replace an operator, reconciliation, exposure, or other non-loss halt.
  if coalesce(v_existing_active,false) is false
     or v_existing_reason like 'CLOSED_TRADE_RISK_HALT:%' then
   update public.execution_risk_control_state set kill_switch_active=true,
    kill_switch_reason=left('CLOSED_TRADE_RISK_HALT:'||array_to_string(v_reason,','),160),
    cooldown_started_ms=case when cardinality(v_reason)=1 and v_reason[1]='MAX_CONSECUTIVE_LOSSES_REACHED' then v_lock_ms else null end,
    cooldown_until_ms=case when cardinality(v_reason)=1 and v_reason[1]='MAX_CONSECUTIVE_LOSSES_REACHED' then v_lock_ms+180000 else null end,
    updated_ms=v_lock_ms where singleton_id=1;
  end if;
 end if;
 return new;
end;
$$;

-- Restart only an already-active exact consecutive-loss lock under the new
-- duration. Other kill-switch reasons remain untouched.
with activation as (
 select (extract(epoch from clock_timestamp())*1000)::bigint as now_ms
)
update public.execution_risk_control_state c
set cooldown_started_ms=activation.now_ms,
    cooldown_until_ms=activation.now_ms+180000,
    updated_ms=activation.now_ms
from activation
where c.singleton_id=1
  and c.kill_switch_active is true
  and c.kill_switch_reason='CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED';

comment on column public.execution_risk_control_state.cooldown_until_ms is
 'UTC epoch milliseconds when the three-minute consecutive-loss cooldown may expire, subject to unresolved-order and protection checks.';
