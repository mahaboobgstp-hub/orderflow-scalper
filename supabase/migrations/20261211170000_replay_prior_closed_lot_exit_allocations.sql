-- Rebuild symbol FIFO allocations without dropping historical CLOSED lots.
-- Earlier exit events must remain attributed to the already-closed lots that
-- originally owned them; otherwise replay incorrectly allocates them to newer
-- OPEN reservations and aborts with EXIT_ALLOCATION_INCOMPLETE.
begin;

do $migration$
declare
  v_definition text;
  v_old_decl text := '  v_remaining_risk double precision;\nbegin';
  v_new_decl text := '  v_remaining_risk double precision;\n  v_historical_closed_keys text[] := array[]::text[];\nbegin';
  v_old_delete text := '  delete from public.execution_risk_exit_allocations a\n    where a.trade_id in (\n      select e.trade_id from public.execution_risk_exit_fill_events e\n      where e.symbol=v_symbol\n    );';
  v_new_delete text := '  -- Preserve the identities of CLOSED lots that already owned historical\n  -- exits before rebuilding their allocations. Legacy CLOSED rows with no\n  -- exit allocations are deliberately excluded from this replay set.\n  select coalesce(array_agg(distinct a.idempotency_key),array[]::text[])\n    into v_historical_closed_keys\n    from public.execution_risk_exit_allocations a\n    join public.execution_risk_reservations r using (idempotency_key)\n    where r.symbol=v_symbol and r.status=''CLOSED'';\n\n  delete from public.execution_risk_exit_allocations a\n    where a.trade_id in (\n      select e.trade_id from public.execution_risk_exit_fill_events e\n      where e.symbol=v_symbol\n    );';
  v_old_loop text := '      where r.symbol=v_symbol and r.side=v_entry_side and r.status in (''OPEN'',''PARTIAL'')\n      order by r.created_ms asc,r.idempotency_key asc\n      for update of r';
  v_new_loop text := '      where r.symbol=v_symbol and r.side=v_entry_side\n        and (r.status in (''OPEN'',''PARTIAL'') or r.idempotency_key=any(v_historical_closed_keys))\n      order by r.created_ms asc,r.idempotency_key asc\n      for update of r';
begin
  select pg_get_functiondef('public.execution_risk_allocate_exit(jsonb)'::regprocedure)
    into v_definition;

  if position(v_new_decl in v_definition)=0 then
    if position(v_old_decl in v_definition)=0 then
      raise exception 'Exit allocator declaration differs; refusing migration';
    end if;
    v_definition := replace(v_definition,v_old_decl,v_new_decl);
  end if;

  if position(v_new_delete in v_definition)=0 then
    if position(v_old_delete in v_definition)=0 then
      raise exception 'Exit allocator allocation-rebuild block differs; refusing migration';
    end if;
    v_definition := replace(v_definition,v_old_delete,v_new_delete);
  end if;

  if position(v_new_loop in v_definition)=0 then
    if position(v_old_loop in v_definition)=0 then
      raise exception 'Exit allocator FIFO replay loop differs; refusing migration';
    end if;
    v_definition := replace(v_definition,v_old_loop,v_new_loop);
  end if;

  execute v_definition;
end
$migration$;

commit;
