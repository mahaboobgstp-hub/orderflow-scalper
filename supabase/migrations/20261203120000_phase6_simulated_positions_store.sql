create table if not exists public.phase6_simulated_positions (
  position_id text primary key,
  symbol text not null,
  status text not null check (status in ('OPEN_SIMULATED','CLOSED_SIMULATED')),
  updated_ms bigint not null,
  payload jsonb not null,
  created_at timestamptz not null default now(),
  constraint phase6_simulated_positions_paper_only
    check (payload->>'mode' = 'PAPER_ONLY'),
  constraint phase6_simulated_positions_symbol_format
    check (symbol ~ '^[A-Z0-9]{2,30}$')
);

create index if not exists phase6_simulated_positions_symbol_updated_idx
  on public.phase6_simulated_positions(symbol, updated_ms desc);

alter table public.phase6_simulated_positions enable row level security;
revoke all on table public.phase6_simulated_positions from anon, authenticated;
grant all on table public.phase6_simulated_positions to service_role;
