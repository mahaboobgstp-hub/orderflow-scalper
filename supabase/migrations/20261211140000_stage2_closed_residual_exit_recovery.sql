-- Stage 2 only: permit deterministic FIFO recovery of previously CLOSED lots
-- that still have positive unallocated exposure, and harden the close RPC.
-- No public-schema objects are changed.
begin;

do $migration$
declare
  v_exit text;
  v_transition text;
  v_old text := 'r.status in (''OPEN'',''PARTIAL'')';
  v_new text := 'r.status in (''OPEN'',''PARTIAL'',''CLOSED'')';
  v_old_close text := 'if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;';
  v_new_close text := 'if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;
      if coalesce(r.remaining_quantity,r.filled_quantity)>greatest(1e-10,r.filled_quantity*1e-8)
         or coalesce(r.remaining_risk_cash,r.filled_risk_cash)>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_ZERO_REMAINING_QUANTITY_AND_RISK'';
      end if;
      if abs(r.filled_quantity-coalesce((select sum(a.quantity)
          from stage2_test.execution_risk_exit_allocations a
          where a.idempotency_key=k),0))>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_COMPLETE_DURABLE_EXIT_ALLOCATIONS'';
      end if;';
  v_old_algo text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'')';
  v_new_algo text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'',''TRIGGERED'')';
  v_count integer;
begin
  select pg_get_functiondef('stage2_test.execution_risk_allocate_exit(jsonb)'::regprocedure)
    into v_exit;
  v_count := (length(v_exit)-length(replace(v_exit,v_old,'')))/length(v_old);
  if v_count=0 and position(v_new in v_exit)=0 then
    raise exception 'Exit allocator status filter not found; refusing unsafe recovery migration';
  end if;
  if v_count>0 then
    v_exit:=replace(v_exit,v_old,v_new);
    execute v_exit;
  end if;

  select pg_get_functiondef('stage2_test.execution_risk_transition(jsonb)'::regprocedure)
    into v_transition;
  if position(v_new_algo in v_transition)=0 then
    if position(v_old_algo in v_transition)=0 then
      raise exception 'Protection status filter not found; refusing unsafe Algo migration';
    end if;
    v_transition:=replace(v_transition,v_old_algo,v_new_algo);
  end if;
  if position(v_new_close in v_transition)=0 then
    if position(v_old_close in v_transition)=0 then
      raise exception 'Close transition guard not found; refusing unsafe close migration';
    end if;
    v_transition:=replace(v_transition,v_old_close,v_new_close);
  end if;
  execute v_transition;
end
$migration$;

commit;
