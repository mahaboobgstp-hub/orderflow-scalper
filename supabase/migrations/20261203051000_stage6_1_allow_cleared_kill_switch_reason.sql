-- Match SQLite semantics: clearing the kill switch clears its reason.
alter table public.execution_risk_control_state alter column kill_switch_reason drop not null;
