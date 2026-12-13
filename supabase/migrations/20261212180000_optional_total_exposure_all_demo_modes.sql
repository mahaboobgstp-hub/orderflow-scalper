-- Make the total-exposure checkbox authoritative for every Demo execution mode.
-- The autonomous-mode bypass was intentionally retained by the first checkbox
-- migration; it must not override an explicit false value from the Control panel.
do $migration$
declare
  v_def text;
  v_old text;
  v_new text;
begin
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);

  v_old := 'if (v_mode <> ''MANUAL_DEMO'' or v_enforce_total_exposure) and v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';
  v_new := 'if v_enforce_total_exposure and v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';

  if position(v_old in v_def)=0 then
    raise exception 'RESERVE_TOTAL_EXPOSURE_CHECKBOX_OVERRIDE_NOT_FOUND';
  end if;

  v_def := replace(v_def,v_old,v_new);
  execute v_def;

  -- Verify the persisted function now uses the checkbox as the sole gate.
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);
  if position(v_new in v_def)=0 then
    raise exception 'RESERVE_TOTAL_EXPOSURE_CHECKBOX_PATCH_VERIFICATION_FAILED';
  end if;
end;
$migration$;
