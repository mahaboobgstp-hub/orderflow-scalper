create table if not exists public.engine_monitoring_state (
  singleton_id smallint primary key default 1 check (singleton_id = 1),
  snapshot jsonb not null default '{}'::jsonb,
  scan_count bigint not null default 0 check (scan_count >= 0),
  last_successful_scan_at timestamptz,
  updated_at timestamptz not null default now()
);
alter table public.engine_monitoring_state enable row level security;
revoke all on table public.engine_monitoring_state from anon, authenticated;
grant select, insert, update on table public.engine_monitoring_state to service_role;
insert into public.engine_monitoring_state (singleton_id, snapshot, scan_count)
values (1, '{"status":"NOT_SCANNED","note":"Waiting for first completed engine scan"}'::jsonb, 0)
on conflict (singleton_id) do nothing;
