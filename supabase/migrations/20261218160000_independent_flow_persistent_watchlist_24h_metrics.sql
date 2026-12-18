-- Durable independent Flow configuration, opportunity events, and engine-owned positions.
create table if not exists public.independent_flow_config (
    singleton_id smallint primary key default 1 check (singleton_id = 1),
    watchlist text[] not null default array['BTCUSDT']::text[],
    margin_usdt numeric(24,8) not null default 10 check (margin_usdt > 0),
    leverage integer not null default 5 check (leverage between 1 and 20),
    updated_at timestamptz not null default now()
);

create table if not exists public.independent_flow_events (
    event_id text primary key,
    event_type text not null check (event_type in ('IDENTIFIED','EXECUTED','CLOSED')),
    symbol text not null,
    side text not null check (side in ('BUY','SELL')),
    occurred_at timestamptz not null default now(),
    order_id text,
    metadata jsonb not null default '{}'::jsonb
);
create index if not exists independent_flow_events_time_type_idx
    on public.independent_flow_events (occurred_at desc, event_type);

create table if not exists public.independent_flow_positions (
    order_id text primary key,
    symbol text not null,
    side text not null check (side in ('BUY','SELL')),
    quantity numeric(30,12) not null,
    entry_price numeric(30,12),
    opened_at timestamptz not null default now(),
    closed_at timestamptz,
    status text not null default 'ACTIVE' check (status in ('ACTIVE','CLOSED')),
    close_reason text,
    metadata jsonb not null default '{}'::jsonb
);
create index if not exists independent_flow_positions_active_idx
    on public.independent_flow_positions (status, opened_at desc);

alter table public.independent_flow_config enable row level security;
alter table public.independent_flow_events enable row level security;
alter table public.independent_flow_positions enable row level security;
revoke all on table public.independent_flow_config, public.independent_flow_events,
    public.independent_flow_positions from public, anon, authenticated;
grant select, insert, update on table public.independent_flow_config,
    public.independent_flow_events, public.independent_flow_positions to service_role;

create or replace function public.independent_flow_metrics_range(
    p_start_at timestamptz,
    p_end_at timestamptz
)
returns jsonb
language plpgsql
stable
security definer
set search_path = public
as $$
begin
    if p_start_at is null or p_end_at is null or p_end_at <= p_start_at
       or p_end_at - p_start_at > interval '90 days' then
        raise exception 'Invalid Flow metrics date range';
    end if;
    return (
        select jsonb_build_object(
            'identified', count(*) filter (where event_type = 'IDENTIFIED'),
            'taken', count(*) filter (where event_type = 'EXECUTED'),
            'closed', count(*) filter (where event_type = 'CLOSED')
        )
        from public.independent_flow_events
        where occurred_at >= p_start_at and occurred_at < p_end_at
    );
end;
$$;
revoke all on function public.independent_flow_metrics_range(timestamptz, timestamptz) from public, anon, authenticated;
grant execute on function public.independent_flow_metrics_range(timestamptz, timestamptz) to service_role;
