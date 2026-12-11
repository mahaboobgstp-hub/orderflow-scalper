-- Stage 2: reserve only the still-open portion of previously filled exposure.
-- Keep this migration scoped to the isolated Stage 2 schema; production/public
-- risk functions are intentionally unchanged.
do $migration$
declare
  v_reserve text;
  v_transition text;
  v_old text;
begin
  if to_regprocedure('stage2_test.execution_risk_reserve_entry(jsonb)') is null
     or to_regprocedure('stage2_test.execution_risk_transition(jsonb)') is null then
    raise exception 'Stage 2 risk functions are missing; refusing partial exposure migration';
  end if;

  v_reserve := pg_get_functiondef('stage2_test.execution_risk_reserve_entry(jsonb)'::regprocedure);
  v_old := v_reserve;
  if position('case when status=''OPEN'' then filled_notional' in v_old)=0
     or position('case when status=''OPEN'' then filled_risk_cash' in v_old)=0
     or position('then filled_notional + greatest(0,quantity-filled_quantity)*entry_price' in v_old)=0
     or position('then filled_risk_cash + greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)' in v_old)=0 then
    raise exception 'Stage 2 reserve function is missing expected filled-exposure aggregation expressions';
  end if;
  v_reserve := replace(v_reserve,
    'case when status=''OPEN'' then filled_notional',
    'case when status=''OPEN'' then remaining_notional');
  v_reserve := replace(v_reserve,
    'case when status=''OPEN'' then filled_risk_cash',
    'case when status=''OPEN'' then remaining_risk_cash');
  v_reserve := replace(v_reserve,
    'then filled_notional + greatest(0,quantity-filled_quantity)*entry_price',
    'then remaining_notional + greatest(0,quantity-filled_quantity)*entry_price');
  v_reserve := replace(v_reserve,
    'then filled_risk_cash + greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)',
    'then remaining_risk_cash + greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)');
  if v_reserve = v_old then
    raise exception 'Stage 2 reserve function did not match expected pre-migration body';
  end if;
  execute v_reserve;

  v_transition := pg_get_functiondef('stage2_test.execution_risk_transition(jsonb)'::regprocedure);
  v_old := v_transition;
  if position('update stage2_test.execution_risk_reservations set filled_quantity=totalq,filled_notional=totaln,filled_risk_cash=totalr,' in v_old)=0
     or position('update stage2_test.execution_risk_reservations set status=target,filled_quantity=q,filled_notional=n,filled_risk_cash=fr,' in v_old)=0 then
    raise exception 'Stage 2 transition function is missing expected fill-update expressions';
  end if;

  -- Each new entry fill adds to the still-open filled portion after subtracting
  -- all authoritative exit allocations already attributed to this reservation.
  v_transition := replace(v_transition,
    'update stage2_test.execution_risk_reservations set filled_quantity=totalq,filled_notional=totaln,filled_risk_cash=totalr,',
    'update stage2_test.execution_risk_reservations set filled_quantity=totalq,filled_notional=totaln,filled_risk_cash=totalr,'
    || 'remaining_quantity=greatest(0,totalq-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0)),'
    || 'remaining_notional=greatest(0,totalq-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0))*(totaln/totalq),'
    || 'remaining_risk_cash=greatest(0,totalq-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0))*(abs(totaln/totalq-r.stop_loss_price)+(totaln/totalq+r.stop_loss_price)*r.fee_rate),');

  -- Unknown-order recovery can discover additional cumulative fills. Rebase
  -- remaining values from the authoritative cumulative fill and exit totals.
  v_transition := replace(v_transition,
    'update stage2_test.execution_risk_reservations set status=target,filled_quantity=q,filled_notional=n,filled_risk_cash=fr,',
    'update stage2_test.execution_risk_reservations set status=target,filled_quantity=q,filled_notional=n,filled_risk_cash=fr,'
    || 'remaining_quantity=case when q>0 then greatest(0,q-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0)) else 0 end,'
    || 'remaining_notional=case when q>0 then greatest(0,q-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0))*(n/q) else 0 end,'
    || 'remaining_risk_cash=case when q>0 then greatest(0,q-coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a where a.idempotency_key=k),0))*(abs(n/q-r.stop_loss_price)+(n/q+r.stop_loss_price)*r.fee_rate) else 0 end,');

  if v_transition = v_old then
    raise exception 'Stage 2 transition function did not match expected pre-migration body';
  end if;
  execute v_transition;
end;
$migration$;
