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
where is_active is true;

-- Persist the requested 100% / 10% values and the current unchecked states.
do $config_migration$
declare
  v_config jsonb;
  v_next_version integer;
begin
  select config into v_config
  from public.strategy_config
  where is_active is true
  order by version desc
  limit 1
  for update;

  if v_config is null then
    raise exception 'ACTIVE_STRATEGY_CONFIG_NOT_FOUND';
  end if;

  v_config := jsonb_set(coalesce(v_config, '{}'::jsonb), '{max_total_exposure_pct}', '100'::jsonb, true);
  v_config := jsonb_set(v_config, '{max_position_notional_pct}', '10'::jsonb, true);
  v_config := jsonb_set(v_config, '{enforce_single_position_notional}', 'false'::jsonb, true);
  v_config := jsonb_set(v_config, '{enforce_total_exposure}', 'false'::jsonb, true);

  update public.strategy_config set is_active = false where is_active is true;
  select coalesce(max(version), 0) + 1 into v_next_version from public.strategy_config;
  insert into public.strategy_config(version, config, is_active, created_by)
  values (v_next_version, v_config, true, 'operator_checkbox_notional_fix');
end;
$config_migration$;

do $migration$
declare
  v_def text;
  v_old text;
  v_new text;
begin
  v_def := pg_get_functiondef('public.execution_risk_reserve_entry(jsonb)'::regprocedure);

  -- Match SQL fallback percentages to the Control tab's 100% / 10% defaults.
  v_old := '  v_exposure_pct double precision := coalesce((p_payload->>''max_total_exposure_pct'')::double precision,25.0);'
        || E'\n'
        || '  v_position_pct double precision := coalesce((p_payload->>''max_position_notional_pct'')::double precision,25.0);';
  v_new := '  v_exposure_pct double precision := coalesce((p_payload->>''max_total_exposure_pct'')::double precision,100.0);'
        || E'\n'
        || '  v_position_pct double precision := coalesce((p_payload->>''max_position_notional_pct'')::double precision,10.0);';
  if position(v_old in v_def)=0 then
    raise exception 'OPTIONAL_NOTIONAL_PERCENT_DEFAULT_PATCH_NOT_FOUND';
  end if;
  v_def := replace(v_def,v_old,v_new);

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
