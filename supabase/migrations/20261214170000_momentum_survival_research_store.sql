-- Durable, bounded training corpus for Stage 3 directional momentum opportunities.
-- This stores candidate-origin feature vectors and their 5-60 second forward labels,
-- not every raw book update. That keeps the training corpus proportional to actual
-- directional opportunities rather than millions of per-symbol market ticks.

create table if not exists public.momentum_survival_samples (
    id uuid primary key,
    symbol text not null,
    side text not null check (side in ('BUY', 'SELL')),
    observed_at_ms bigint not null,
    origin_price numeric(30, 12) not null check (origin_price > 0),
    feature_vector jsonb not null default '{}'::jsonb,
    decision_snapshot jsonb not null default '{}'::jsonb,
    market_evidence jsonb not null default '{}'::jsonb,
    labels jsonb,
    label_status text not null default 'PENDING'
        check (label_status in ('PENDING', 'COMPLETE', 'INCOMPLETE_GAP',
                                'UNTRAINABLE_DIRECTION', 'UNTRAINABLE_MISSING_ORIGIN',
                                'UNTRAINABLE_FEATURES')),
    stage4_status text not null default 'NOT_ATTEMPTED',
    stage4_outcome jsonb not null default '{}'::jsonb,
    labelled_at_ms bigint,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create index if not exists momentum_survival_samples_symbol_time_idx
    on public.momentum_survival_samples (symbol, observed_at_ms desc);

create index if not exists momentum_survival_samples_completed_idx
    on public.momentum_survival_samples (symbol, observed_at_ms desc)
    where label_status = 'COMPLETE';

create index if not exists momentum_survival_samples_status_time_idx
    on public.momentum_survival_samples (label_status, observed_at_ms desc);

alter table public.momentum_survival_samples enable row level security;

-- Research data is backend-only. Do not expose it to browser/API user roles.
revoke all on table public.momentum_survival_samples from public, anon, authenticated;
grant select, insert, update on table public.momentum_survival_samples to service_role;
