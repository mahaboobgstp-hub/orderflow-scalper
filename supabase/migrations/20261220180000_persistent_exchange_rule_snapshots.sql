create table if not exists public.exchange_rule_snapshots (
  id bigint generated always as identity primary key,
  exchange text not null,
  market_type text not null,
  snapshot_version text not null,
  fetched_at timestamptz not null,
  payload jsonb not null,
  symbol_count integer not null default 0,
  created_at timestamptz not null default now(),
  constraint exchange_rule_snapshots_exchange_market_version_unique unique (exchange, market_type, snapshot_version)
);
create index if not exists exchange_rule_snapshots_latest_idx
  on public.exchange_rule_snapshots (exchange, market_type, fetched_at desc);
alter table public.exchange_rule_snapshots enable row level security;
revoke all on public.exchange_rule_snapshots from anon, authenticated;
grant select, insert on public.exchange_rule_snapshots to service_role;
grant usage, select on sequence public.exchange_rule_snapshots_id_seq to service_role;