-- Stage 2 only: recognize Binance Algo Service TRIGGERED terminal state.
-- Do not modify public schema or the main service.
begin;

do $migration$
declare
  v_definition text;
  v_old text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'')';
  v_new text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'',''TRIGGERED'')';
  v_target_old text := 'when stat=''FILLED'' then ''TRIGGERED''';
  v_target_new text := 'when stat in (''FILLED'',''TRIGGERED'') then ''TRIGGERED''';
begin
  select pg_get_functiondef('stage2_test.execution_risk_transition(jsonb)'::regprocedure)
    into v_definition;
  if position(v_new in v_definition)>0 and position(v_target_new in v_definition)>0 then
    return;
  end if;
  if position(v_old in v_definition)=0 or position(v_target_old in v_definition)=0 then
    raise exception 'Expected Stage 2 protection reconciliation status map not found; refusing unsafe rewrite';
  end if;
  v_definition:=replace(v_definition,v_old,v_new);
  v_definition:=replace(v_definition,v_target_old,v_target_new);
  execute v_definition;
end
$migration$;

commit;
