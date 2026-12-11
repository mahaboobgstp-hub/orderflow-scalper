-- Replay each historical exit against the entry direction implied by that
-- event's own closing side. A symbol can have completed long and short lots
-- in its history even though Binance one-way mode has only one current net side.
begin;
do $migration$
declare
  v_definition text;
  v_old_decl text := $old_decl$  v_historical_closed_keys text[] := array[]::text[];$old_decl$;
  v_new_decl text := $new_decl$  v_historical_closed_keys text[] := array[]::text[];
  v_event_entry_side text;$new_decl$;
  v_old_loop text := $old_loop$  for v_event in
    select * from public.execution_risk_exit_fill_events
    where symbol=v_symbol order by trade_time_ms asc,trade_id asc
  loop
    v_event_remaining := v_event.quantity;$old_loop$;
  v_new_loop text := $new_loop$  for v_event in
    select * from public.execution_risk_exit_fill_events
    where symbol=v_symbol order by trade_time_ms asc,trade_id asc
  loop
    -- Each historical exit belongs to the entry direction implied by its own
    -- closing side. Do not reuse the newest event's direction for all events.
    v_event_entry_side := case when v_event.closing_side='SELL' then 'BUY' else 'SELL' end;
    v_event_remaining := v_event.quantity;$new_loop$;
  v_old_filter text := $old_filter$      where r.symbol=v_symbol and r.side=v_entry_side
        and (r.status in ('OPEN','PARTIAL') or r.idempotency_key=any(v_historical_closed_keys))$old_filter$;
  v_new_filter text := $new_filter$      where r.symbol=v_symbol and r.side=v_event_entry_side
        and (r.status in ('OPEN','PARTIAL') or r.idempotency_key=any(v_historical_closed_keys))$new_filter$;
begin
  select pg_get_functiondef('public.execution_risk_allocate_exit(jsonb)'::regprocedure)
    into v_definition;

  if position(v_new_decl in v_definition)=0 then
    if position(v_old_decl in v_definition)=0 then
      raise exception 'Exit allocator declaration differs; refusing direction-aware replay migration';
    end if;
    v_definition := replace(v_definition,v_old_decl,v_new_decl);
  end if;

  if position(v_new_loop in v_definition)=0 then
    if position(v_old_loop in v_definition)=0 then
      raise exception 'Exit allocator event loop differs; refusing direction-aware replay migration';
    end if;
    v_definition := replace(v_definition,v_old_loop,v_new_loop);
  end if;

  if position(v_new_filter in v_definition)=0 then
    if position(v_old_filter in v_definition)=0 then
      raise exception 'Exit allocator FIFO direction filter differs; refusing direction-aware replay migration';
    end if;
    v_definition := replace(v_definition,v_old_filter,v_new_filter);
  end if;

  execute v_definition;
end
$migration$;
commit;
