-- Repair unqualified Demo-object references left by the original Live clone.
-- The initial clone rewrote public.execution_risk_* references but missed
-- unqualified function/table names in PL/pgSQL bodies and trigger definitions.
-- This migration changes only Live function definitions and Live triggers.

do $$
declare
  item record;
  v_definition text;
begin
  for item in
    select p.oid
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'live_execution_risk_%'
    order by p.proname
  loop
    v_definition := pg_get_functiondef(item.oid);
    v_definition := regexp_replace(
      v_definition,
      '(^|[^a-zA-Z0-9_.])execution_risk_',
      '\1public.live_execution_risk_',
      'g'
    );
    v_definition := replace(
      v_definition,
      'insert into public.live_execution_risk_protective_orders(',
      'insert into public.live_execution_risk_protective_orders as live_protection('
    );
    v_definition := replace(v_definition, 'public.live_execution_risk_protective_orders.client_order_id', 'live_protection.client_order_id');
    v_definition := replace(v_definition, 'public.live_execution_risk_protective_orders.side', 'live_protection.side');
    v_definition := replace(v_definition, 'public.live_execution_risk_protective_orders.trigger_price', 'live_protection.trigger_price');
    execute v_definition;
  end loop;
end
$$;

-- Live reservations must never inherit the cloned Demo execution-mode default.
alter table public.live_execution_risk_reservations
  alter column execution_mode set default 'AUTONOMOUS_LIVE';

-- Recreate all three Live ledger triggers so they invoke Live trigger
-- functions, never the corresponding Demo trigger functions.
drop trigger if exists execution_risk_closed_trade_halt
  on public.live_execution_risk_closed_trades;
drop trigger if exists live_execution_risk_closed_trade_halt
  on public.live_execution_risk_closed_trades;
create trigger live_execution_risk_closed_trade_halt
  after insert on public.live_execution_risk_closed_trades
  for each row execute function public.live_execution_risk_after_close();

drop trigger if exists execution_risk_clear_stale_cooldown_fields
  on public.live_execution_risk_control_state;
drop trigger if exists live_execution_risk_clear_stale_cooldown_fields
  on public.live_execution_risk_control_state;
create trigger live_execution_risk_clear_stale_cooldown_fields
  before insert or update of kill_switch_active, kill_switch_reason,
    cooldown_started_ms, cooldown_until_ms
  on public.live_execution_risk_control_state
  for each row execute function public.live_execution_risk_clear_stale_cooldown_fields();

drop trigger if exists execution_risk_reservation_budget_guard
  on public.live_execution_risk_reservations;
drop trigger if exists live_execution_risk_reservation_budget_guard
  on public.live_execution_risk_reservations;
create trigger live_execution_risk_reservation_budget_guard
  after update of filled_quantity, filled_notional, filled_risk_cash, status
  on public.live_execution_risk_reservations
  for each row execute function public.live_execution_risk_after_reservation_update();

-- Fail the migration if any Live function or trigger still refers to an
-- unprefixed Demo execution_risk_* object.
do $$
begin
  if (
    select column_default
    from information_schema.columns
    where table_schema='public'
      and table_name='live_execution_risk_reservations'
      and column_name='execution_mode'
  ) is distinct from '''AUTONOMOUS_LIVE''::text' then
    raise exception 'LIVE_EXECUTION_MODE_DEFAULT_IS_NOT_LIVE';
  end if;

  if exists (
    select 1
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'live_execution_risk_%'
      and (pg_get_functiondef(p.oid) ~ '(^|[^a-zA-Z0-9_.])execution_risk_' or pg_get_functiondef(p.oid) ~ 'public[.]execution_risk_')
  ) then
    raise exception 'LIVE_RISK_FUNCTION_PREFIX_ISOLATION_FAILED';
  end if;

  if exists (
    select 1
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'live_execution_risk_%'
      and pg_get_functiondef(p.oid) ~ '(^|[^a-zA-Z0-9_.])live_execution_risk_'
  ) then
    raise exception 'LIVE_RISK_FUNCTIONS_MUST_SCHEMA_QUALIFY_LIVE_OBJECTS';
  end if;

  if exists (
    select 1
    from pg_trigger t
    join pg_class c on c.oid=t.tgrelid
    join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='public'
      and c.relname like 'live_execution_risk_%'
      and not t.tgisinternal
      and pg_get_triggerdef(t.oid) ~ 'EXECUTE FUNCTION[[:space:]]+(public\.)?execution_risk_'
  ) then
    raise exception 'LIVE_RISK_TRIGGER_FUNCTION_ISOLATION_FAILED';
  end if;

  if not exists (
    select 1
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.proname='live_execution_risk_transition'
      and pg_get_functiondef(p.oid) like '%as live_protection%'
      and pg_get_functiondef(p.oid) like '%live_protection.client_order_id%'
      and pg_get_functiondef(p.oid) like '%live_protection.side%'
      and pg_get_functiondef(p.oid) like '%live_protection.trigger_price%'
      and pg_get_functiondef(p.oid) not like '%public.live_execution_risk_protective_orders.client_order_id%'
      and pg_get_functiondef(p.oid) not like '%public.live_execution_risk_protective_orders.side%'
      and pg_get_functiondef(p.oid) not like '%public.live_execution_risk_protective_orders.trigger_price%'
  ) then
    raise exception 'LIVE_PROTECTIVE_ORDER_CONFLICT_ALIAS_INVALID';
  end if;

  if not exists (
    select 1 from pg_trigger t
    join pg_proc p on p.oid=t.tgfoid
    where t.tgrelid='public.live_execution_risk_closed_trades'::regclass
      and not t.tgisinternal
      and p.proname='live_execution_risk_after_close'
  ) then
    raise exception 'LIVE_CLOSED_TRADE_TRIGGER_TARGET_INVALID';
  end if;

  if not exists (
    select 1 from pg_trigger t
    join pg_proc p on p.oid=t.tgfoid
    where t.tgrelid='public.live_execution_risk_control_state'::regclass
      and not t.tgisinternal
      and p.proname='live_execution_risk_clear_stale_cooldown_fields'
  ) then
    raise exception 'LIVE_CONTROL_STATE_TRIGGER_TARGET_INVALID';
  end if;

  if not exists (
    select 1 from pg_trigger t
    join pg_proc p on p.oid=t.tgfoid
    where t.tgrelid='public.live_execution_risk_reservations'::regclass
      and not t.tgisinternal
      and p.proname='live_execution_risk_after_reservation_update'
  ) then
    raise exception 'LIVE_RESERVATION_TRIGGER_TARGET_INVALID';
  end if;
end
$$;
