-- Immutable operator resolution record for historical Demo risk incidents.
-- This never edits or removes the original risk_breach_reason on the reservation.
create table if not exists public.execution_risk_breach_resolutions (
  id uuid primary key default gen_random_uuid(),
  idempotency_key text not null unique
    references public.execution_risk_reservations(idempotency_key) on delete restrict,
  symbol text not null check (symbol = upper(symbol)),
  breach_reason text not null,
  resolution_status text not null default 'RESOLVED'
    check (resolution_status = 'RESOLVED'),
  resolution_notes text not null check (length(trim(resolution_notes)) between 10 and 2000),
  reservation_closed boolean not null check (reservation_closed is true),
  exchange_position_flat boolean not null check (exchange_position_flat is true),
  no_open_orders boolean not null check (no_open_orders is true),
  exchange_snapshot jsonb not null,
  resolved_by text not null,
  resolved_at timestamptz not null default now(),
  created_at timestamptz not null default now()
);

create index if not exists execution_risk_breach_resolutions_symbol_idx
  on public.execution_risk_breach_resolutions (symbol, resolved_at desc);

alter table public.execution_risk_breach_resolutions enable row level security;
revoke all on table public.execution_risk_breach_resolutions from anon, authenticated;
grant select, insert on table public.execution_risk_breach_resolutions to service_role;
