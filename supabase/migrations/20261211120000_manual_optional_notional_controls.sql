-- Optional manual-only notional controls. Autonomous limits remain mandatory.
-- Preserve current production RPC bodies and patch only verified guard expressions.
alter table public.execution_risk_reservations
  add column if not exists enforce_single_position_notional boolean not null default true,
  add column if not exists enforce_total_exposure boolean not null default true;

do $migration$
declare
  v_def text;
  v_old text;
  v_new text;
begin
  -- Atomic reservation: default true preserves legacy/autonomous behavior.
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);
  v_old := '  v_max_losses integer := coalesce((p_payload->>''max_consecutive_losses'')::integer,3);';
  v_new := v_old || E'\n  v_enforce_single_position_notional boolean := coalesce((p_payload->>''enforce_single_position_notional'')::boolean,true);\n  v_enforce_total_exposure boolean := coalesce((p_payload->>''enforce_total_exposure'')::boolean,true);';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_DECLARATION_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);

  v_old := '  if v_notional>v_single_limit then raise exception ''SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED''; end if;';
  v_new := '  if v_enforce_single_position_notional and v_notional>v_single_limit then raise exception ''SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED''; end if;';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_SINGLE_LIMIT_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);

  v_old := '  if v_mode <> ''MANUAL_DEMO'' then' || E'\n    if v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;' || E'\n    if v_active_risk+v_risk>v_open_limit then raise exception ''TOTAL_OPEN_RISK_LIMIT_EXCEEDED''; end if;';
  v_new := '  if (v_mode <> ''MANUAL_DEMO'' or v_enforce_total_exposure or exists(select 1 from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure)) and v_active_notional+v_notional>least(v_total_limit,coalesce((select min(max_total_exposure_cash) from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure),v_total_limit)) then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;' || E'\n  if v_mode <> ''MANUAL_DEMO'' then' || E'\n    if v_active_risk+v_risk>v_open_limit then raise exception ''TOTAL_OPEN_RISK_LIMIT_EXCEEDED''; end if;';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_TOTAL_LIMIT_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);

  v_old := '    max_position_notional_cash,max_risk_per_trade_cash,max_consecutive_losses,';
  v_new := '    max_position_notional_cash,max_risk_per_trade_cash,max_consecutive_losses,enforce_single_position_notional,enforce_total_exposure,';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_INSERT_COLUMNS_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  v_old := '    v_total_limit,v_open_limit,v_single_limit,v_per_trade_limit,v_max_losses,';
  v_new := '    v_total_limit,v_open_limit,v_single_limit,v_per_trade_limit,v_max_losses,v_enforce_single_position_notional,v_enforce_total_exposure,';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_INSERT_VALUES_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  -- Restrict the no-add-on rule to manual entries. Autonomous same-direction
  -- scale-ins remain supported; opposing one-way entries remain prohibited.
  v_old := '  if exists(select 1 from public.execution_risk_reservations' || E'\n            where symbol=v_symbol and status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'')) then' || E'\n    raise exception ''DUPLICATE_SYMBOL_ACTIVE_RESERVATION'';' || E'\n  end if;';
  v_new := '  if exists(select 1 from public.execution_risk_reservations' || E'\n            where symbol=v_symbol and side<>v_side and status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'')) then' || E'\n    raise exception ''CONFLICTING_DIRECTION_ACTIVE_FOR_SYMBOL'';' || E'\n  end if;' || E'\n  if v_mode=''MANUAL_DEMO'' and exists(select 1 from public.execution_risk_reservations' || E'\n            where symbol=v_symbol and status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'')) then' || E'\n    raise exception ''DUPLICATE_SYMBOL_ACTIVE_RESERVATION'';' || E'\n  end if;';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_MANUAL_DUPLICATE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  -- Fill-time per-position notional check follows the option stored on the reservation.
  v_def := pg_get_functiondef('public.execution_risk_transition(jsonb)'::regprocedure);
  v_old := '      if totaln>r.max_position_notional_cash then breaches:=array_append(breaches,''POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_FILL''); end if;';
  v_new := '      if r.enforce_single_position_notional and totaln>r.max_position_notional_cash then breaches:=array_append(breaches,''POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_FILL''); end if;';
  if position(v_old in v_def)=0 then raise exception 'TRANSITION_SINGLE_LIMIT_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  -- Fill-trigger: enforce total exposure only when an active reservation opted in.
  -- Manual-only breaches are recorded on the reservation but never flip the autonomous global halt.
  v_def := pg_get_functiondef('public.execution_risk_after_reservation_update()'::regprocedure);
  v_old := ' if v_exposure>new.max_total_exposure_cash then v_reason:=array_append(v_reason,''TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL''); end if;';
  v_new := ' if exists(select 1 from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure) and v_exposure>(select min(max_total_exposure_cash) from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure) then v_reason:=array_append(v_reason,''TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL''); end if;';
  if position(v_old in v_def)=0 then raise exception 'TRIGGER_EXPOSURE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  v_old := '  update public.execution_risk_control_state set kill_switch_active=true,';
  v_new := '  if new.execution_mode <> ''MANUAL_DEMO'' then' || E'\n  update public.execution_risk_control_state set kill_switch_active=true,';
  if position(v_old in v_def)=0 then raise exception 'TRIGGER_KILL_SWITCH_OPEN_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  v_old := '   kill_switch_reason=left(''POST_FILL_RISK_BREACH:''||array_to_string(v_reason,'',''),160),updated_ms=new.updated_ms where singleton_id=1;' || E'\n end if;';
  v_new := '   kill_switch_reason=left(''POST_FILL_RISK_BREACH:''||array_to_string(v_reason,'',''),160),updated_ms=new.updated_ms where singleton_id=1;' || E'\n  end if;\n end if;';
  if position(v_old in v_def)=0 then raise exception 'TRIGGER_KILL_SWITCH_CLOSE_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  -- Stop-rebase checks must use the persisted opt-in flags too.
  v_def := pg_get_functiondef('public.execution_risk_rebase_filled_position(jsonb)'::regprocedure);
  v_old := '    min(max_total_exposure_cash), min(max_total_open_risk_cash),';
  v_new := '    min(max_total_exposure_cash) filter (where enforce_total_exposure), min(max_total_open_risk_cash),';
  if position(v_old in v_def)=0 then raise exception 'REBASE_TOTAL_AGGREGATE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  v_old := '  if exposure_value > r.max_position_notional_cash then';
  v_new := '  if r.enforce_single_position_notional and exposure_value > r.max_position_notional_cash then';
  if position(v_old in v_def)=0 then raise exception 'REBASE_SINGLE_LIMIT_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  v_old := '  if total_exposure > max_exposure then';
  v_new := '  if max_exposure is not null and total_exposure > max_exposure then';
  if position(v_old in v_def)=0 then raise exception 'REBASE_TOTAL_LIMIT_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  -- Manual stop-rebase breaches remain per-order incidents; they never set the autonomous global halt.
  v_old := '  if cardinality(breaches)>0 then' || E'\n    update public.execution_risk_reservations' || E'\n      set risk_breach_reason=left(array_to_string(breaches,'',''),150)' || E'\n      where idempotency_key=k;' || E'\n    update public.execution_risk_control_state' || E'\n      set kill_switch_active=true,' || E'\n          kill_switch_reason=left(''POST_FILL_STOP_REBASE_RISK_BREACH:''||array_to_string(breaches,'',''),160),' || E'\n          updated_ms=ts where singleton_id=1;' || E'\n  end if;';
  v_new := '  if cardinality(breaches)>0 then' || E'\n    update public.execution_risk_reservations' || E'\n      set risk_breach_reason=left(array_to_string(breaches,'',''),150)' || E'\n      where idempotency_key=k;' || E'\n    if r.execution_mode <> ''MANUAL_DEMO'' then' || E'\n      update public.execution_risk_control_state' || E'\n        set kill_switch_active=true,' || E'\n            kill_switch_reason=left(''POST_FILL_STOP_REBASE_RISK_BREACH:''||array_to_string(breaches,'',''),160),' || E'\n            updated_ms=ts where singleton_id=1;' || E'\n    end if;' || E'\n  end if;';
  if position(v_old in v_def)=0 then raise exception 'REBASE_MANUAL_KILL_SWITCH_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;
end;
$migration$;

comment on column public.execution_risk_reservations.enforce_single_position_notional is
  'Per-reservation opt-in for the single-position notional cap; defaults true for legacy/autonomous reservations.';
comment on column public.execution_risk_reservations.enforce_total_exposure is
  'Per-reservation opt-in for account-wide exposure cap; defaults true for legacy/autonomous reservations.';
