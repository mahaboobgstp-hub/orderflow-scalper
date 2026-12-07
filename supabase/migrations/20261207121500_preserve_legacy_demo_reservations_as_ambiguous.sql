-- Existing reservations predate the durable submission boundary.
-- Preserve them as ambiguous; only newly inserted reservations default to false.
update public.execution_risk_reservations
set submission_started=true
where submission_started=false;

alter table public.execution_risk_reservations
  alter column submission_started set default false;
