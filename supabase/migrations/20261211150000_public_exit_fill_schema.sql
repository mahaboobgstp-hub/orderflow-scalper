-- Public schema: durable Binance exit-fill ledger and remaining exposure columns.
begin;
create table if not exists public.execution_risk_exit_fill_events (
  trade_id text primary key,
  symbol text not null,
  closing_side text not null check (closing_side in ('BUY','SELL')),
  position_side text not null check (position_side in ('BOTH','LONG','SHORT')),
  quantity double precision not null check (quantity > 0),
  price double precision not null check (price > 0),
  realized_pnl double precision not null,
  commission double precision not null check (commission >= 0),
  trade_time_ms bigint not null,
  order_id text,
  client_order_id text,
  payload_hash text not null,
  created_ms bigint not null
);
create table if not exists public.execution_risk_exit_allocations (
  trade_id text not null references public.execution_risk_exit_fill_events(trade_id),
  idempotency_key text not null references public.execution_risk_reservations(idempotency_key),
  allocation_sequence integer not null,
  quantity double precision not null check (quantity > 0),
  realized_pnl double precision not null,
  commission double precision not null check (commission >= 0),
  created_ms bigint not null,
  primary key (trade_id,idempotency_key),
  unique (trade_id,allocation_sequence)
);
alter table public.execution_risk_reservations
 add column if not exists remaining_quantity double precision not null default 0,
 add column if not exists remaining_notional double precision not null default 0,
 add column if not exists remaining_risk_cash double precision not null default 0;
update public.execution_risk_reservations
set remaining_quantity=filled_quantity,remaining_notional=filled_notional,remaining_risk_cash=filled_risk_cash
where status in ('OPEN','PARTIAL') and remaining_quantity=0 and remaining_notional=0
 and remaining_risk_cash=0 and filled_quantity>0;
alter table public.execution_risk_exit_fill_events enable row level security;
alter table public.execution_risk_exit_allocations enable row level security;
revoke all on public.execution_risk_exit_fill_events,public.execution_risk_exit_allocations from public,anon,authenticated;
grant select,insert,update,delete on public.execution_risk_exit_fill_events,public.execution_risk_exit_allocations to service_role;
commit;
