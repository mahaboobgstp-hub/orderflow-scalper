-- Durable retryable outbox for Stage 4 outcomes linked to Momentum Survival samples.
-- This is an audit/research record only; it is not an execution or risk-control dependency.
create table if not exists public.momentum_survival_stage4_outbox (
    sample_id uuid primary key,
    status text not null,
    outcome jsonb not null default '{}'::jsonb,
    delivery_status text not null default 'PENDING'
        check (delivery_status in ('PENDING', 'DELIVERED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    delivered_at timestamptz
);

create index if not exists momentum_survival_stage4_outbox_pending_idx
    on public.momentum_survival_stage4_outbox (created_at asc)
    where delivery_status = 'PENDING';

alter table public.momentum_survival_stage4_outbox enable row level security;
revoke all on table public.momentum_survival_stage4_outbox from public, anon, authenticated;
grant select, insert, update on table public.momentum_survival_stage4_outbox to service_role;
