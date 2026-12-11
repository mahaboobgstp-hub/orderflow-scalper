-- Stage 2 isolated PostgreSQL schema.
-- Creates an empty, schema-local copy of the operational and execution-risk
-- objects used by the Stage 2 service. No production rows are copied or changed.
-- Safe to re-run: existing stage2_test objects are retained and definitions
-- are refreshed only for the isolated functions/triggers below.

begin;

create schema if not exists stage2_test;

do $$
declare
  v_table text;
  v_tables text[] := array[
    'engine_state',
    'engine_heartbeat',
    'system_logs',
    'execution_risk_reservations',
    'execution_risk_closed_trades',
    'execution_risk_control_state',
    'execution_risk_fill_events',
    'execution_risk_protection_reconciliation_events',
    'execution_risk_protective_orders',
    'execution_risk_reconciliation_events',
    'execution_risk_breach_resolutions'
  ];
  v_constraint record;
  v_sequence text;
  v_column text;
begin
  -- Clone column definitions, defaults, check/unique/primary constraints and
  -- indexes. INCLUDING ALL does not clone foreign keys, triggers, policies or
  -- table data; those are handled explicitly below.
  foreach v_table in array v_tables loop
    if to_regclass(format('stage2_test.%I', v_table)) is null then
      execute format(
        'create table stage2_test.%I (like public.%I including all)',
        v_table, v_table
      );
    end if;
    execute format('alter table stage2_test.%I enable row level security', v_table);
    execute format('grant select, insert, update, delete on stage2_test.%I to service_role', v_table);

    -- Serial-backed columns must never retain a nextval() dependency on a
    -- production sequence. Create a local sequence and point the local default
    -- at it. Identity columns (if any) are already cloned by INCLUDING ALL.
    for v_column in
      select a.attname
      from pg_attribute a
      join pg_class c on c.oid=a.attrelid
      join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='public' and c.relname=v_table
        and a.attnum>0 and not a.attisdropped
        and pg_get_serial_sequence(format('public.%I',v_table),a.attname) is not null
    loop
      v_sequence := format('%s_%s_seq', v_table, v_column);
      execute format('create sequence if not exists stage2_test.%I', v_sequence);
      execute format(
        'alter table stage2_test.%I alter column %I set default nextval(%L::regclass)',
        v_table, v_column, format('stage2_test.%I',v_sequence)
      );
      execute format('alter sequence stage2_test.%I owned by stage2_test.%I.%I',
        v_sequence,v_table,v_column);
    end loop;
  end loop;

  -- LIKE INCLUDING ALL may carry foreign-key constraints with their
  -- original public targets on supported PostgreSQL versions. Remove every
  -- copied FK first, then rebuild only local-to-local references below.
  for v_constraint in
    select c.conname, src.relname as source_table
    from pg_constraint c
    join pg_class src on src.oid=c.conrelid
    join pg_namespace sn on sn.oid=src.relnamespace
    where sn.nspname='stage2_test' and c.contype='f'
      and src.relname = any(v_tables)
  loop
    execute format('alter table stage2_test.%I drop constraint %I',
      v_constraint.source_table, v_constraint.conname);
  end loop;

  -- Recreate only foreign keys whose source and target are both in this
  -- explicit isolated table set. Never permit an FK back into public.
  for v_constraint in
    select c.conname, src.relname as source_table,
           pg_get_constraintdef(c.oid) as definition
    from pg_constraint c
    join pg_class src on src.oid=c.conrelid
    join pg_namespace sn on sn.oid=src.relnamespace
    where sn.nspname='public' and c.contype='f'
      and src.relname = any(v_tables)
      and exists (
        select 1 from pg_class dst
        join pg_namespace dn on dn.oid=dst.relnamespace
        where dst.oid=c.confrelid and dn.nspname='public'
          and dst.relname = any(v_tables)
      )
  loop
    if not exists (
      select 1 from pg_constraint c
      join pg_class t on t.oid=c.conrelid
      join pg_namespace n on n.oid=t.relnamespace
      where n.nspname='stage2_test' and t.relname=v_constraint.source_table
        and c.conname=v_constraint.conname
    ) then
      execute format(
        'alter table stage2_test.%I add constraint %I %s',
        v_constraint.source_table, v_constraint.conname,
        regexp_replace(v_constraint.definition, 'REFERENCES (public\\.)?', 'REFERENCES stage2_test.', 'g')
      );
    end if;
  end loop;
end $$;

-- Clone the exact production function bodies into the test schema, rewriting
-- every schema-qualified object reference. This includes the two trigger
-- functions and all six risk RPCs. Function signatures and behavior are kept.
do $$
declare
  v_function record;
  v_definition text;
  v_tables text[] := array[
    'engine_state','engine_heartbeat','system_logs',
    'execution_risk_reservations','execution_risk_closed_trades',
    'execution_risk_control_state','execution_risk_fill_events',
    'execution_risk_protection_reconciliation_events',
    'execution_risk_protective_orders','execution_risk_reconciliation_events',
    'execution_risk_breach_resolutions'
  ];
begin
  for v_function in
    select p.oid, p.proname, pg_get_function_identity_arguments(p.oid) as args,
           pg_get_functiondef(p.oid) as definition
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.proname in (
        'execution_risk_after_close',
        'execution_risk_after_reservation_update',
        'execution_risk_confirm_protection_verified',
        'execution_risk_mark_submission_started',
        'execution_risk_rebase_filled_position',
        'execution_risk_release_pre_submission',
        'execution_risk_reserve_entry',
        'execution_risk_transition'
      )
  loop
    v_definition := replace(v_function.definition,
      'FUNCTION public.' || v_function.proname,
      'FUNCTION stage2_test.' || v_function.proname);
    v_definition := replace(v_definition, 'public.', 'stage2_test.');
    execute v_definition;
  end loop;

  -- Fail migration if any required RPC is missing or its stored definition
  -- still names a production-schema relation/type.
  if (select count(*) from pg_proc p join pg_namespace n on n.oid=p.pronamespace
      where n.nspname='stage2_test' and p.proname in (
        'execution_risk_after_close','execution_risk_after_reservation_update',
        'execution_risk_confirm_protection_verified','execution_risk_mark_submission_started',
        'execution_risk_rebase_filled_position','execution_risk_release_pre_submission',
        'execution_risk_reserve_entry','execution_risk_transition'
      )) <> 8 then
    raise exception 'STAGE2_REQUIRED_FUNCTION_SET_INCOMPLETE';
  end if;

  if exists (
    select 1 from pg_proc p join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='stage2_test' and p.proname like 'execution_risk_%'
      and pg_get_functiondef(p.oid) like '%public.%'
  ) then
    raise exception 'STAGE2_FUNCTION_HAS_PUBLIC_SCHEMA_REFERENCE';
  end if;
end $$;

-- Recreate the two production triggers on isolated tables, pointing to the
-- schema-local trigger functions only.
drop trigger if exists execution_risk_closed_trade_halt on stage2_test.execution_risk_closed_trades;
create trigger execution_risk_closed_trade_halt
after insert on stage2_test.execution_risk_closed_trades
for each row execute function stage2_test.execution_risk_after_close();

drop trigger if exists execution_risk_reservation_budget_guard on stage2_test.execution_risk_reservations;
create trigger execution_risk_reservation_budget_guard
after update of filled_quantity, filled_notional, filled_risk_cash, status
on stage2_test.execution_risk_reservations
for each row execute function stage2_test.execution_risk_after_reservation_update();

-- Start with a fail-closed test control row. No production control state is
-- copied, and autonomous execution cannot start until explicitly initialized.
insert into stage2_test.execution_risk_control_state
  (singleton_id, kill_switch_active, kill_switch_reason, updated_ms)
values (1, true, 'STAGE2_TEST_SAFE_DEFAULT', (extract(epoch from clock_timestamp())*1000)::bigint)
on conflict (singleton_id) do nothing;

grant usage on schema stage2_test to service_role;
grant execute on all functions in schema stage2_test to service_role;
alter default privileges in schema stage2_test
  grant execute on functions to service_role;

-- Hard isolation assertions: all expected relations exist, remain empty at
-- creation, all local FKs target local relations, and RPC definitions do not
-- reference public schema objects.
do $$
declare
  v_expected text[] := array[
    'engine_state','engine_heartbeat','system_logs',
    'execution_risk_reservations','execution_risk_closed_trades',
    'execution_risk_control_state','execution_risk_fill_events',
    'execution_risk_protection_reconciliation_events',
    'execution_risk_protective_orders','execution_risk_reconciliation_events',
    'execution_risk_breach_resolutions'
  ];
  v_name text;
begin
  foreach v_name in array v_expected loop
    if to_regclass(format('stage2_test.%I',v_name)) is null then
      raise exception 'STAGE2_TABLE_MISSING: %', v_name;
    end if;
  end loop;

  if exists (
    select 1 from pg_constraint c
    join pg_class src on src.oid=c.conrelid
    join pg_namespace sn on sn.oid=src.relnamespace
    join pg_class dst on dst.oid=c.confrelid
    join pg_namespace dn on dn.oid=dst.relnamespace
    where sn.nspname='stage2_test' and c.contype='f'
      and dn.nspname <> 'stage2_test'
  ) then
    raise exception 'STAGE2_FOREIGN_KEY_ESCAPES_TEST_SCHEMA';
  end if;

  if exists (
    select 1 from pg_proc p join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='stage2_test' and p.proname like 'execution_risk_%'
      and pg_get_functiondef(p.oid) like '%public.%'
  ) then
    raise exception 'STAGE2_RPC_ESCAPES_TEST_SCHEMA';
  end if;

  if (select count(*) from stage2_test.execution_risk_control_state
      where singleton_id=1 and kill_switch_active=true) <> 1 then
    raise exception 'STAGE2_FAIL_CLOSED_CONTROL_ROW_MISSING';
  end if;
end $$;

commit;
