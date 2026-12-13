-- Make operator opt-in checkboxes authoritative for both autonomous and manual Demo entries.
-- An unchecked checkbox must disable only its corresponding notional cap.
-- Independent risk controls (per-trade loss, daily loss, open risk, leverage,
-- margin, position count, exchange filters, and SL/TP protection) remain active.

alter table public.execution_risk_reservations
  alter column enforce_single_position_notional set default false,
  alter column enforce_total_exposure set default false;

-- Persist explicit safe opt-out values when legacy operator config omitted the
-- newly introduced checkbox fields. Never overwrite an explicit operator choice.
update public.strategy_config
set config = jsonb_set(
              jsonb_set(coalesce(config, '{}'::jsonb),
                '{enforce_single_position_notional}',
                coalesce(config->'enforce_single_position_notional', 'false'::jsonb), true),
              '{enforce_total_exposure}',
              coalesce(config->'enforce_total_exposure', 'false'::jsonb), true)
where is_active is true
  and (not (coalesce(config, '{}'::jsonb) ? 'enforce_single_position_notional')
       or not (coalesce(config, '{}'::jsonb) ? 'enforce_total_exposure'));

do $migration$
declare
  v_def text;
  v_old text;
  v_new text;
begin
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);

  -- Missing checkbox values must mean unchecked, not silently opt-in.
  v_old := '  v_enforce_single_position_notional boolean := coalesce((p_payload->>''enforce_single_position_notional'')::boolean,true);'
        || E'\n'
        || '  v_enforce_total_exposure boolean := coalesce((p_payload->>''enforce_total_exposure'')::boolean,true);';
  v_new := '  v_enforce_single_position_notional boolean := coalesce((p_payload->>''enforce_single_position_notional'')::boolean,false);'
        || E'\n'
        || '  v_enforce_total_exposure boolean := coalesce((p_payload->>''enforce_total_exposure'')::boolean,false);';
  if position(v_old in v_def)=0 then
    raise exception 'OPTIONAL_NOTIONAL_DEFAULT_PATCH_NOT_FOUND';
  end if;
  v_def := replace(v_def,v_old,v_new);

  -- The previous autonomous-mode condition bypassed the checkbox entirely.
  v_old := '  if (v_mode <> ''MANUAL_DEMO'' or v_enforce_total_exposure) and v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';
  v_new := '  if v_enforce_total_exposure and v_active_notional+v_notional>v_total_limit then raise exception ''TOTAL_EXPOSURE_LIMIT_EXCEEDED''; end if;';
  if position(v_old in v_def)=0 then
    raise exception 'AUTONOMOUS_TOTAL_EXPOSURE_CHECKBOX_PATCH_NOT_FOUND';
  end if;
  v_def := replace(v_def,v_old,v_new);

  execute v_def;
end;
$migration$;

comment on column public.execution_risk_reservations.enforce_single_position_notional is
  'Operator opt-in for the single-position notional cap; false means this cap is not applied.';
comment on column public.execution_risk_reservations.enforce_total_exposure is
  'Operator opt-in for the account-wide notional exposure cap; false means this cap is not applied.';
