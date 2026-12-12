-- Isolated Live risk ledger.
-- Creates a second set of risk objects in public with a live_ prefix so the
-- existing Supabase Data API profile can be reused without exposing a new
-- schema. No Demo rows are copied or modified.
--
-- Live starts with its own persistent kill switch ACTIVE. The application
-- must never arm it until the Live account, order lifecycle and reconciliation
-- gates have been certified.

do $$
declare
  tbl record;
  item record;
  v_definition text;
begin
  -- Clone empty table structures, constraints, defaults and indexes.
  for tbl in
    select table_name
    from information_schema.tables
    where table_schema='public'
      and table_type='BASE TABLE'
      and table_name like 'execution_risk_%'
    order by table_name
  loop
    execute format(
      'create table public.%I (like public.%I including all)',
      'live_' || tbl.table_name,
      tbl.table_name
    );
  end loop;

  -- LIKE does not copy foreign keys; recreate them against Live tables.
  for item in
    select c.relname as table_name, con.conname,
           pg_get_constraintdef(con.oid) as definition
    from pg_constraint con
    join pg_class c on c.oid=con.conrelid
    join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='public'
      and c.relname like 'execution_risk_%'
      and con.contype='f'
    order by c.relname, con.conname
  loop
    v_definition := replace(
      item.definition,
      'public.execution_risk_',
      'public.live_execution_risk_'
    );
    v_definition := regexp_replace(
      v_definition,
      '(^|[^a-zA-Z0-9_])execution_risk_',
      '\1public.live_execution_risk_',
      'g'
    );
    execute format(
      'alter table public.%I add constraint %I %s',
      'live_' || item.table_name,
      item.conname,
      v_definition
    );
  end loop;

  -- Clone the complete RPC/trigger-function family. All table/function
  -- references are rewritten to Live-prefixed objects. The Live functions
  -- use a distinct advisory lock key so they do not contend with Demo locks.
  for item in
    select p.oid
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'execution_risk_%'
    order by p.proname
  loop
    v_definition := pg_get_functiondef(item.oid);
    v_definition := replace(
      v_definition,
      'public.execution_risk_',
      'public.live_execution_risk_'
    );
    v_definition := regexp_replace(
      v_definition,
      '(^|[^a-zA-Z0-9_])execution_risk_',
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
    v_definition := replace(v_definition, '7319061201', '7319061202');
    execute v_definition;
  end loop;

  -- Recreate risk-ledger triggers on the cloned Live tables.
  for item in
    select c.relname as table_name,
           pg_get_triggerdef(trig.oid) as definition
    from pg_trigger trig
    join pg_class c on c.oid=trig.tgrelid
    join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='public'
      and c.relname like 'execution_risk_%'
      and not trig.tgisinternal
    order by c.relname, trig.tgname
  loop
    v_definition := replace(
      item.definition,
      'public.execution_risk_',
      'public.live_execution_risk_'
    );
    v_definition := regexp_replace(
      v_definition,
      '(^|[^a-zA-Z0-9_])execution_risk_',
      '\1live_execution_risk_',
      'g'
    );
    v_definition := regexp_replace(
      v_definition,
      'EXECUTE FUNCTION[[:space:]]+live_execution_risk_',
      'EXECUTE FUNCTION public.live_execution_risk_',
      'g'
    );
    execute v_definition;
  end loop;

  -- Only the backend service role may access Live ledger records.
  for tbl in
    select table_name
    from information_schema.tables
    where table_schema='public'
      and table_type='BASE TABLE'
      and table_name like 'live_execution_risk_%'
  loop
    execute format('alter table public.%I enable row level security', tbl.table_name);
    execute format(
      'revoke all on table public.%I from public, anon, authenticated',
      tbl.table_name
    );
    execute format('grant all on table public.%I to service_role', tbl.table_name);
  end loop;

  -- Keep all Live RPCs private to the server-side service role.
  for item in
    select p.proname,
           pg_get_function_identity_arguments(p.oid) as args
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'live_execution_risk_%'
  loop
    execute format(
      'revoke all on function public.%I(%s) from public, anon, authenticated',
      item.proname, item.args
    );
    execute format(
      'grant execute on function public.%I(%s) to service_role',
      item.proname, item.args
    );
  end loop;

  -- Never inherit Demo kill-switch state. New Live starts halted.
  insert into public.live_execution_risk_control_state
    (singleton_id, kill_switch_active, kill_switch_reason, updated_ms)
  values
    (1, true, 'LIVE_NOT_ARMED',
     (extract(epoch from clock_timestamp()) * 1000)::bigint);
end
$$;

comment on table public.live_execution_risk_reservations is
  'Live-only risk reservations. Isolated from Demo execution_risk_reservations.';
comment on table public.live_execution_risk_control_state is
  'Live-only kill switch and cooldown state. Starts halted and is independent of Demo.';
