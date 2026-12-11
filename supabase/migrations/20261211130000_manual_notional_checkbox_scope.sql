-- Scope optional manual notional controls to the reservation that opted in.
-- An unchecked manual entry must not inherit another legacy/manual reservation's
-- notional checkbox state; autonomous entries continue enforcing the cap.
do $migration$
declare
  v_def text;
  v_old text;
  v_new text;
begin
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);
  v_old := 'if (v_mode <> ''MANUAL_DEMO'' or v_enforce_total_exposure or exists(select 1 from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure)) and v_active_notional+v_notional>least(v_total_limit,coalesce((select min(max_total_exposure_cash) from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure),v_total_limit)) then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';
  v_new := 'if (v_mode <> ''MANUAL_DEMO'' or v_enforce_total_exposure) and v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';
  if position(v_old in v_def)=0 then raise exception 'RESERVE_MANUAL_CHECKBOX_SCOPE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  v_def := pg_get_functiondef('public.execution_risk_after_reservation_update()'::regprocedure);
  v_old := 'if exists(select 1 from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure) and v_exposure>(select min(max_total_exposure_cash) from public.execution_risk_reservations where status in (''RESERVED'',''SUBMITTED'',''UNKNOWN'',''PARTIAL'',''OPEN'') and enforce_total_exposure) then v_reason:=array_append(v_reason,''TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL''); end if;';
  v_new := 'if new.enforce_total_exposure and v_exposure>new.max_total_exposure_cash then v_reason:=array_append(v_reason,''TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL''); end if;';
  if position(v_old in v_def)=0 then raise exception 'TRIGGER_MANUAL_CHECKBOX_SCOPE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  v_def := pg_get_functiondef('public.execution_risk_rebase_filled_position(jsonb)'::regprocedure);
  v_old := 'if max_exposure is not null and total_exposure > max_exposure then';
  v_new := 'if r.enforce_total_exposure and max_exposure is not null and total_exposure > max_exposure then';
  if position(v_old in v_def)=0 then raise exception 'REBASE_MANUAL_CHECKBOX_SCOPE_PATCH_NOT_FOUND'; end if;
  v_def := replace(v_def,v_old,v_new);
  execute v_def;
end;
$migration$;
