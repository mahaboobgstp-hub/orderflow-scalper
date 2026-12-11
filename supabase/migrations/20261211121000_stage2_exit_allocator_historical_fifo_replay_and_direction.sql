-- Stage 2 only: bring the isolated exit allocator up to the verified
-- historical closed-lot replay and per-event direction-aware FIFO logic.
-- This deliberately reads the already-certified public function definition,
-- rewrites every public schema qualifier to stage2_test, and changes no
-- public objects or rows. The guards make the operation fail closed if the
-- source function no longer contains the expected logic.
begin;

do $migration$
declare
  v_definition text;
begin
  select pg_get_functiondef('public.execution_risk_allocate_exit(jsonb)'::regprocedure)
    into v_definition;

  if v_definition is null
     or position('v_historical_closed_keys' in v_definition)=0
     or position('v_event_entry_side' in v_definition)=0 then
    raise exception 'Public exit allocator lacks the required replay logic; refusing Stage 2 update';
  end if;

  v_definition := replace(v_definition, 'public.', 'stage2_test.');

  if position('stage2_test.execution_risk_allocate_exit' in v_definition)=0
     or position('public.' in v_definition)>0 then
    raise exception 'Schema rewrite validation failed; refusing Stage 2 update';
  end if;

  execute v_definition;
end
$migration$;

revoke all on function stage2_test.execution_risk_allocate_exit(jsonb) from public, anon, authenticated;
grant execute on function stage2_test.execution_risk_allocate_exit(jsonb) to service_role;

commit;
