-- Include MANUAL_DEMO active reservations in restart recovery snapshots.
-- The kill-switch activation predicate remains autonomous-only. This allows
-- the application to reconcile manual rows per reservation without letting a
-- manual-only recovery issue halt the autonomous engine.
do $$
declare
  v_definition text;
  v_old text := 'from (select * from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and execution_mode <> ''MANUAL_DEMO'' order by created_ms) x;';
  v_new text := 'from (select * from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') order by created_ms) x;';
begin
  select pg_get_functiondef('public.execution_risk_transition(jsonb)'::regprocedure)
    into v_definition;
  if position(v_old in v_definition) > 0 then
    v_definition := replace(v_definition, v_old, v_new);
    execute v_definition;
  elsif position(v_new in v_definition) = 0 then
    raise exception 'Expected recover_after_restart reservation query was not found; refusing unsafe function rewrite';
  end if;
end $$;
