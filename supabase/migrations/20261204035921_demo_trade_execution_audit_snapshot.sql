create table if not exists public.demo_trade_audit (
  id uuid primary key default gen_random_uuid(),
  idempotency_key text not null unique,
  symbol text not null,
  side text not null check (side in ('BUY','SELL')),
  candidate_id text,
  execution_status text not null,
  config_version integer,
  decision_snapshot jsonb not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists demo_trade_audit_created_at_idx on public.demo_trade_audit (created_at desc);
create index if not exists demo_trade_audit_symbol_idx on public.demo_trade_audit (symbol, created_at desc);
alter table public.demo_trade_audit enable row level security;
revoke all on table public.demo_trade_audit from anon, authenticated;
grant select, insert, update on table public.demo_trade_audit to service_role;
