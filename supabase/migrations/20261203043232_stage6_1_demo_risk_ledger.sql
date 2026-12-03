-- Stage 6.1 durable Demo risk ledger (free existing Supabase project).
-- Tables are server-only: RLS enabled, no anon/authenticated grants.
create table if not exists public.execution_risk_reservations (
  idempotency_key text primary key check (length(idempotency_key) between 1 and 128),
  client_order_id text not null unique check (client_order_id ~ '^[A-Za-z0-9_-]{1,36}$'),
  symbol text not null check (symbol ~ '^[A-Z0-9]{1,30}$'),
  side text not null check (side in ('BUY','SELL')),
  quantity double precision not null check (quantity > 0 and quantity < 'Infinity'::float8),
  entry_price double precision not null check (entry_price > 0 and entry_price < 'Infinity'::float8),
  stop_loss_price double precision not null check (stop_loss_price > 0 and stop_loss_price < 'Infinity'::float8),
  fee_rate double precision not null default 0.0004 check (fee_rate between 0 and 0.05),
  equity double precision not null check (equity > 0 and equity < 'Infinity'::float8),
  max_daily_loss_cash double precision not null,
  max_total_exposure_cash double precision not null,
  max_total_open_risk_cash double precision not null,
  max_position_notional_cash double precision not null,
  max_risk_per_trade_cash double precision not null,
  max_consecutive_losses integer not null,
  risk_breach_reason text,
  notional double precision not null,
  risk_cash double precision not null,
  filled_quantity double precision not null default 0,
  filled_notional double precision not null default 0,
  filled_risk_cash double precision not null default 0,
  leverage double precision not null check (leverage >= 1 and leverage <= 20),
  status text not null check (status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN','RELEASED','CLOSED')),
  exchange_order_id text unique,
  created_ms bigint not null,
  updated_ms bigint not null
);
create table if not exists public.execution_risk_closed_trades (
  idempotency_key text primary key references public.execution_risk_reservations(idempotency_key),
  symbol text not null, net_pnl double precision not null, closed_ms bigint not null
);
create table if not exists public.execution_risk_fill_events (
  fill_id text primary key,
  idempotency_key text not null references public.execution_risk_reservations(idempotency_key),
  quantity double precision not null check (quantity > 0),
  notional double precision not null check (notional > 0),
  risk_cash double precision not null check (risk_cash >= 0),
  created_ms bigint not null
);
create table if not exists public.execution_risk_reconciliation_events (
  reconciliation_id text primary key,
  idempotency_key text not null references public.execution_risk_reservations(idempotency_key),
  client_order_id text not null, exchange_status text not null, order_id text,
  filled_quantity double precision not null, filled_notional double precision not null,
  filled_risk_cash double precision not null, created_ms bigint not null
);
create table if not exists public.execution_risk_protective_orders (
  protection_id text primary key,
  idempotency_key text not null references public.execution_risk_reservations(idempotency_key),
  role text not null check (role in ('STOP_LOSS','TAKE_PROFIT')),
  side text not null check (side in ('BUY','SELL')),
  trigger_price double precision not null check (trigger_price > 0),
  client_order_id text not null unique, exchange_order_id text unique,
  status text not null check (status in ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN','CANCELED','FAILED','TRIGGERED')),
  failure_reason text, created_ms bigint not null, updated_ms bigint not null,
  unique(idempotency_key, role)
);
create table if not exists public.execution_risk_protection_reconciliation_events (
  reconciliation_id text primary key,
  protection_id text not null references public.execution_risk_protective_orders(protection_id),
  client_order_id text not null, exchange_status text not null,
  exchange_order_id text, created_ms bigint not null
);
create table if not exists public.execution_risk_control_state (
  singleton_id integer primary key check (singleton_id = 1),
  kill_switch_active boolean not null default true,
  kill_switch_reason text not null default 'SAFE_DEFAULT_UNINITIALIZED',
  updated_ms bigint not null
);
insert into public.execution_risk_control_state(singleton_id,kill_switch_active,kill_switch_reason,updated_ms)
values (1,true,'SAFE_DEFAULT_UNINITIALIZED',0) on conflict (singleton_id) do nothing;
create index if not exists execution_risk_reservations_active_idx on public.execution_risk_reservations(status,symbol);
create index if not exists execution_risk_closed_trades_day_idx on public.execution_risk_closed_trades(closed_ms,idempotency_key);
create index if not exists execution_risk_fills_key_idx on public.execution_risk_fill_events(idempotency_key,created_ms);
alter table public.execution_risk_reservations enable row level security;
alter table public.execution_risk_closed_trades enable row level security;
alter table public.execution_risk_fill_events enable row level security;
alter table public.execution_risk_reconciliation_events enable row level security;
alter table public.execution_risk_protective_orders enable row level security;
alter table public.execution_risk_protection_reconciliation_events enable row level security;
alter table public.execution_risk_control_state enable row level security;
revoke all on public.execution_risk_reservations,public.execution_risk_closed_trades,public.execution_risk_fill_events,public.execution_risk_reconciliation_events,public.execution_risk_protective_orders,public.execution_risk_protection_reconciliation_events,public.execution_risk_control_state from anon,authenticated;
grant select,insert,update,delete on public.execution_risk_reservations,public.execution_risk_closed_trades,public.execution_risk_fill_events,public.execution_risk_reconciliation_events,public.execution_risk_protective_orders,public.execution_risk_protection_reconciliation_events,public.execution_risk_control_state to service_role;
