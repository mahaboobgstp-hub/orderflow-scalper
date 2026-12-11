-- Rebuild symbol FIFO allocations without dropping historical CLOSED lots.
-- Earlier exit events must remain attributed to the already-closed lots that
-- originally owned them; otherwise replay incorrectly allocates them to newer
-- OPEN reservations and aborts with EXIT_ALLOCATION_INCOMPLETE.
begin;

do $migration$
declare
  v_definition text;
  v_old_decl text := $old_decl$  v_remaining_risk double precision;
begin$old_decl$;
  v_new_decl text := $new_decl$  v_remaining_risk double precision;
  v_historical_closed_keys text[] := array[]::text[];
begin$new_decl$;
  v_old_delete text := $old_delete$  delete from public.execution_risk_exit_allocations a
    where a.trade_id in (
      select e.trade_id from public.execution_risk_exit_fill_events e
      where e.symbol=v_symbol
    );$old_delete$;
  v_new_delete text := $new_delete$  -- Preserve the identities of CLOSED lots that already owned historical
  -- exits before rebuilding their allocations. Legacy CLOSED rows with no
  -- exit allocations are deliberately excluded from this replay set.
  select coalesce(array_agg(distinct a.idempotency_key),array[]::text[])
    into v_historical_closed_keys
    from public.execution_risk_exit_allocations a
    join public.execution_risk_reservations r using (idempotency_key)
    where r.symbol=v_symbol and r.status='CLOSED';

  delete from public.execution_risk_exit_allocations a
    where a.trade_id in (
      select e.trade_id from public.execution_risk_exit_fill_events e
      where e.symbol=v_symbol
    );$new_delete$;
  v_old_loop text := $old_loop$      where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL')
      order by r.created_ms asc,r.idempotency_key asc
      for update of r$old_loop$;
  v_new_loop text := $new_loop$      where r.symbol=v_symbol and r.side=v_entry_side
        and (r.status in ('OPEN','PARTIAL') or r.idempotency_key=any(v_historical_closed_keys))
      order by r.created_ms asc,r.idempotency_key asc
      for update of r$new_loop$;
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
