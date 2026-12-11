-- Give the isolated Stage 2 runtime its own operational tables.
-- Source definitions are copied from public, but runtime data is not shared.
-- Only strategy_config rows are seeded so the isolated service can restore
-- operator-approved configuration. All other tables start empty.
begin;

create table if not exists stage2_test.strategy_config
  (like public.strategy_config including all);
create table if not exists stage2_test.decision_logs
  (like public.decision_logs including all);
create table if not exists stage2_test.trade_signals
  (like public.trade_signals including all);
create table if not exists stage2_test.orders
  (like public.orders including all);
create table if not exists stage2_test.positions
  (like public.positions including all);
create table if not exists stage2_test.risk_events
  (like public.risk_events including all);
create table if not exists stage2_test.trade_history
  (like public.trade_history including all);
create table if not exists stage2_test.market_snapshots
  (like public.market_snapshots including all);
create table if not exists stage2_test.performance_metrics
  (like public.performance_metrics including all);
create table if not exists stage2_test.demo_trade_audit
  (like public.demo_trade_audit including all);
create table if not exists stage2_test.engine_monitoring_state
  (like public.engine_monitoring_state including all);

-- Use isolated sequences for copied bigserial-style tables.
create sequence if not exists stage2_test.market_snapshots_id_seq;
alter table stage2_test.market_snapshots
  alter column id set default nextval('stage2_test.market_snapshots_id_seq'::regclass);
alter sequence stage2_test.market_snapshots_id_seq
  owned by stage2_test.market_snapshots.id;

create sequence if not exists stage2_test.performance_metrics_id_seq;
alter table stage2_test.performance_metrics
  alter column id set default nextval('stage2_test.performance_metrics_id_seq'::regclass);
alter sequence stage2_test.performance_metrics_id_seq
  owned by stage2_test.performance_metrics.id;

-- Copy only the current versioned operator configuration into the isolated
-- schema. Do not copy live/public positions, orders, fills, or trading history.
insert into stage2_test.strategy_config (id, version, config, is_active, created_at, created_by)
select id, version, config, is_active, created_at, created_by
from public.strategy_config
on conflict (id) do nothing;

-- The Stage 2 service uses the service-role key only. No browser role access.
do $$
declare
  t text;
begin
  foreach t in array array[
    'strategy_config','decision_logs','trade_signals','orders','positions',
    'risk_events','trade_history','market_snapshots','performance_metrics',
    'demo_trade_audit','engine_monitoring_state'
  ] loop
    execute format('alter table stage2_test.%I enable row level security', t);
    execute format('revoke all privileges on table stage2_test.%I from public, anon, authenticated', t);
    execute format('grant select, insert, update, delete on table stage2_test.%I to service_role', t);
  end loop;
end $$;

revoke all privileges on sequence stage2_test.market_snapshots_id_seq from public, anon, authenticated;
revoke all privileges on sequence stage2_test.performance_metrics_id_seq from public, anon, authenticated;
grant usage, select, update on sequence stage2_test.market_snapshots_id_seq to service_role;
grant usage, select, update on sequence stage2_test.performance_metrics_id_seq to service_role;

commit;
