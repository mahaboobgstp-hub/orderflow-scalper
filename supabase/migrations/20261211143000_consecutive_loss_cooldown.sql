-- Two-hour persistent cooldown for consecutive-loss halts, with guarded early operator release.
alter table public.execution_risk_control_state
  add column if not exists cooldown_started_ms bigint,
  add column if not exists cooldown_until_ms bigint;

-- Start the new policy's first two-hour window for any already-active exact
-- consecutive-loss lock when this migration is installed.
with activation as (
  select (extract(epoch from clock_timestamp())*1000)::bigint as now_ms
)
update public.execution_risk_control_state c
set cooldown_started_ms=activation.now_ms,
    cooldown_until_ms=activation.now_ms+7200000,
    updated_ms=activation.now_ms
from activation
where c.singleton_id=1
  and c.kill_switch_active is true
  and c.kill_switch_reason='CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED'
  and c.cooldown_until_ms is null;

create or replace function public.execution_risk_after_close()
returns trigger language plpgsql security invoker set search_path=''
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
  -- A close event must never replace an operator, reconciliation, exposure,
  -- or other non-loss halt with a timed consecutive-loss lock.
  if coalesce(v_existing_active,false) is false
     or v_existing_reason like 'CLOSED_TRADE_RISK_HALT:%' then
   update public.execution_risk_control_state set kill_switch_active=true,
    kill_switch_reason=left('CLOSED_TRADE_RISK_HALT:'||array_to_string(v_reason,','),160),
    cooldown_started_ms=case when cardinality(v_reason)=1 and v_reason[1]='MAX_CONSECUTIVE_LOSSES_REACHED' then v_lock_ms else null end,
    cooldown_until_ms=case when cardinality(v_reason)=1 and v_reason[1]='MAX_CONSECUTIVE_LOSSES_REACHED' then v_lock_ms+7200000 else null end,
    updated_ms=v_lock_ms where singleton_id=1;
  end if;
 end if;
 return new;
end; $$;

-- Never let a generic operator activation/reset accidentally retain or create a
-- timed cooldown. Only the closed-trade trigger may start this specific lock.
-- The persistent switch itself enforces the consecutive-loss lock. Remove the
-- old permanent reservation-level check so a valid expiry/early release really
-- permits entries again; daily loss and all other reservation gates stay intact.
do $migration$
declare
 v_def text;
 v_old text := '  if v_mode <> ''MANUAL_DEMO'' and v_consecutive>=v_max_losses then raise exception ''CONSECUTIVE_LOSS_LIMIT_REACHED''; end if;';
 v_new text := '  -- Consecutive-loss blocking is enforced by the persistent cooldown lock.';
begin
 v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);
 if position(v_old in v_def)=0 then raise exception 'CONSECUTIVE_LOSS_RESERVATION_GATE_NOT_FOUND'; end if;
 v_def := replace(v_def,v_old,v_new);
 execute v_def;
end;
$migration$;

create or replace function public.execution_risk_clear_stale_cooldown_fields()
returns trigger language plpgsql security invoker set search_path=''
as $$
begin
 if new.kill_switch_reason is distinct from 'CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED' then
  new.cooldown_started_ms:=null;
  new.cooldown_until_ms:=null;
 end if;
 return new;
end; $$;

drop trigger if exists execution_risk_clear_stale_cooldown_fields on public.execution_risk_control_state;
create trigger execution_risk_clear_stale_cooldown_fields
before insert or update of kill_switch_active,kill_switch_reason,cooldown_started_ms,cooldown_until_ms
on public.execution_risk_control_state
for each row execute function public.execution_risk_clear_stale_cooldown_fields();

create or replace function public.execution_risk_release_consecutive_loss_cooldown(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path=''
as $$
declare
 v_ctl public.execution_risk_control_state%rowtype;
 v_now bigint:=coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
 v_automatic boolean:=coalesce((p_payload->>'automatic')::boolean,false);
begin
 perform pg_advisory_xact_lock(7319061201);
 select * into v_ctl from public.execution_risk_control_state where singleton_id=1 for update;
 if not found then raise exception 'RISK_CONTROL_STATE_MISSING'; end if;
 if v_ctl.kill_switch_active is not true
    or v_ctl.kill_switch_reason is distinct from 'CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED'
    or v_ctl.cooldown_until_ms is null then
  raise exception 'ONLY_CONSECUTIVE_LOSS_COOLDOWN_CAN_BE_RELEASED';
 end if;
 if v_automatic and v_now<v_ctl.cooldown_until_ms then
  raise exception 'CONSECUTIVE_LOSS_COOLDOWN_NOT_EXPIRED';
 end if;
 if exists(select 1 from public.execution_risk_reservations
           where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL')) then
  raise exception 'COOLDOWN_RELEASE_HAS_UNRESOLVED_RESERVATIONS';
 end if;
 if exists(
   select 1 from public.execution_risk_reservations r
   where r.status='OPEN'
     and not (
       exists(select 1 from public.execution_risk_protective_orders p
              where p.idempotency_key=r.idempotency_key and p.role='STOP_LOSS' and p.status='CONFIRMED')
       and exists(select 1 from public.execution_risk_protective_orders p
                  where p.idempotency_key=r.idempotency_key and p.role='TAKE_PROFIT' and p.status='CONFIRMED')
     )
 ) then
  raise exception 'COOLDOWN_RELEASE_HAS_UNPROTECTED_POSITIONS';
 end if;
 update public.execution_risk_control_state
   set kill_switch_active=false,kill_switch_reason=null,
       cooldown_started_ms=null,cooldown_until_ms=null,updated_ms=v_now
 where singleton_id=1 returning * into v_ctl;
 return jsonb_build_object('active',v_ctl.kill_switch_active,'reason',v_ctl.kill_switch_reason,
   'updated_ms',v_ctl.updated_ms,'cooldown_started_ms',v_ctl.cooldown_started_ms,
   'cooldown_until_ms',v_ctl.cooldown_until_ms,'released_automatically',v_automatic);
end;
$$;

revoke all on function public.execution_risk_release_consecutive_loss_cooldown(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_release_consecutive_loss_cooldown(jsonb) to service_role;

comment on column public.execution_risk_control_state.cooldown_started_ms is
 'UTC epoch milliseconds when the consecutive-loss cooling lock began.';
comment on column public.execution_risk_control_state.cooldown_until_ms is
 'UTC epoch milliseconds when the two-hour consecutive-loss cooling lock may automatically expire.';
