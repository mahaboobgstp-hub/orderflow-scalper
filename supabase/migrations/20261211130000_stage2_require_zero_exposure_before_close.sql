-- Stage 2 only: prevent a reservation from being marked CLOSED while exposure remains.
-- Apply only to stage2_test; the public schema and main service are untouched.
begin;

do $migration$
declare
  v_definition text;
  v_old text := '      if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;';
  v_new text := '      if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;
      if coalesce(r.remaining_quantity,r.filled_quantity)>greatest(1e-10,r.filled_quantity*1e-8)
         or coalesce(r.remaining_risk_cash,r.filled_risk_cash)>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_ZERO_REMAINING_QUANTITY_AND_RISK'';
      end if;
      if abs(r.filled_quantity-coalesce((select sum(a.quantity)
          from stage2_test.execution_risk_exit_allocations a
          where a.idempotency_key=k),0))>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_COMPLETE_DURABLE_EXIT_ALLOCATIONS'';
      end if;';
begin
  select pg_get_functiondef('stage2_test.execution_risk_transition(jsonb)'::regprocedure)
    into v_definition;
  if position(v_new in v_definition)>0 then
    return;
  end if;
  if position(v_old in v_definition)=0 then
    raise exception 'Expected Stage 2 record_close guard not found; refusing unsafe function rewrite';
  end if;
  v_definition:=replace(v_definition,v_old,v_new);
  execute v_definition;
end
$migration$;

commit;
