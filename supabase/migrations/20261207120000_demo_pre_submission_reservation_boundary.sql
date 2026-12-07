-- Proof-gated reservation lifecycle boundary for Demo execution.
-- Existing reservation rows are retained; new columns default to "not submitted".
alter table public.execution_risk_reservations
  add column if not exists submission_started boolean not null default true,
  add column if not exists submission_started_ms bigint;
-- Legacy rows predate the durable boundary and must be treated as ambiguous.
-- Only reservations inserted after this migration receive the false default.
alter table public.execution_risk_reservations
  alter column submission_started set default false;

create or replace function public.execution_risk_mark_submission_started(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  reservation_key text := nullif(p_payload->>'key','');
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,
    (extract(epoch from clock_timestamp())*1000)::bigint);
  r public.execution_risk_reservations%rowtype;
  result jsonb;
begin
  if jsonb_typeof(p_payload) is distinct from 'object'
     or reservation_key is null or ts <= 0 then
    raise exception 'INVALID_SUBMISSION_START_REQUEST';
  end if;
  perform pg_advisory_xact_lock(7319061201);
  select * into r from public.execution_risk_reservations
    where idempotency_key=reservation_key for update;
  if not found or r.status <> 'RESERVED'
     or r.submission_started
     or r.exchange_order_id is not null
     or r.filled_quantity <> 0
     or r.filled_notional <> 0
     or r.filled_risk_cash <> 0 then
    raise exception 'INVALID_SUBMISSION_START_TRANSITION';
  end if;
  update public.execution_risk_reservations
    set submission_started=true, submission_started_ms=ts, updated_ms=ts
    where idempotency_key=reservation_key and status='RESERVED'
      and submission_started=false and exchange_order_id is null
      and filled_quantity=0 and filled_notional=0 and filled_risk_cash=0;
  if not found then raise exception 'SUBMISSION_START_RACE'; end if;
  select to_jsonb(x) into result from public.execution_risk_reservations x
    where idempotency_key=reservation_key;
  return result;
end;
$$;

create or replace function public.execution_risk_release_pre_submission(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  reservation_key text := nullif(p_payload->>'key','');
  reason_value text := nullif(p_payload->>'reason','');
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,
    (extract(epoch from clock_timestamp())*1000)::bigint);
  r public.execution_risk_reservations%rowtype;
  result jsonb;
begin
  if jsonb_typeof(p_payload) is distinct from 'object'
     or reservation_key is null or reason_value is null
     or p_payload->>'preflight_completed' is distinct from 'true'
     or p_payload->>'submission_not_started' is distinct from 'true'
     or ts <= 0 then
    raise exception 'PRE_SUBMISSION_RELEASE_PROOF_REQUIRED';
  end if;
  perform pg_advisory_xact_lock(7319061201);
  select * into r from public.execution_risk_reservations
    where idempotency_key=reservation_key for update;
  if not found then raise exception 'UNKNOWN_RESERVATION_KEY'; end if;
  if r.status <> 'RESERVED'
     or r.submission_started
     or r.submission_started_ms is not null
     or r.exchange_order_id is not null
     or r.filled_quantity <> 0
     or r.filled_notional <> 0
     or r.filled_risk_cash <> 0 then
    raise exception 'PRE_SUBMISSION_RELEASE_STATE_NOT_PROVEN';
  end if;
  update public.execution_risk_reservations
    set status='RELEASED', updated_ms=ts
    where idempotency_key=reservation_key and status='RESERVED'
      and submission_started=false and submission_started_ms is null
      and exchange_order_id is null and filled_quantity=0
      and filled_notional=0 and filled_risk_cash=0;
  if not found then raise exception 'PRE_SUBMISSION_RELEASE_RACE'; end if;
  insert into public.system_logs(level,component,message,details)
    values ('INFO','execution-lifecycle','Demo reservation released before exchange submission',
      jsonb_build_object('idempotency_key',reservation_key,'reason',left(reason_value,200),
        'preflight_completed',true,'submission_not_started',true,'released_at_ms',ts));
  select to_jsonb(x) into result from public.execution_risk_reservations x
    where idempotency_key=reservation_key;
  return result;
end;
$$;

revoke all on function public.execution_risk_mark_submission_started(jsonb)
  from public, anon, authenticated;
revoke all on function public.execution_risk_release_pre_submission(jsonb)
  from public, anon, authenticated;
grant execute on function public.execution_risk_mark_submission_started(jsonb)
  to service_role;
grant execute on function public.execution_risk_release_pre_submission(jsonb)
  to service_role;
