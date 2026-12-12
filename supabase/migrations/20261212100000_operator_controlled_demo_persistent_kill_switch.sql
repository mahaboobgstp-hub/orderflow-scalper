-- Test-mode operator master control for the persistent Binance Futures Demo kill switch.
-- The default remains enabled to preserve existing fail-closed deployments.
alter table public.execution_risk_control_state
  add column if not exists kill_switch_enabled boolean not null default true;

-- A disabled master switch must suppress every DB-triggered or RPC-triggered
-- activation, regardless of which historical reason attempted to set the latch.
create or replace function public.execution_risk_enforce_operator_kill_switch_toggle()
returns trigger
language plpgsql
security invoker
set search_path=''
as $$
begin
  if new.kill_switch_enabled is false then
    new.kill_switch_active := false;
    new.kill_switch_reason := null;
    new.cooldown_started_ms := null;
    new.cooldown_until_ms := null;
  end if;
  return new;
end;
$$;

drop trigger if exists execution_risk_operator_kill_switch_toggle
  on public.execution_risk_control_state;
create trigger execution_risk_operator_kill_switch_toggle
before insert or update on public.execution_risk_control_state
for each row
execute function public.execution_risk_enforce_operator_kill_switch_toggle();

-- Authenticated server-side RPC used by the Control tab. Turning the switch
-- off clears the active latch and the consecutive-loss timer atomically.
create or replace function public.execution_risk_set_kill_switch_enabled(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path=''
as $$
declare
  v_enabled boolean := (p_payload->>'enabled')::boolean;
  v_now bigint := coalesce(
    (p_payload->>'now_ms')::bigint,
    (extract(epoch from clock_timestamp())*1000)::bigint
  );
  v_state public.execution_risk_control_state%rowtype;
begin
  if v_enabled is null then
    raise exception 'KILL_SWITCH_ENABLED_FLAG_REQUIRED';
  end if;
  perform pg_advisory_xact_lock(7319061201);
  select * into v_state
    from public.execution_risk_control_state
    where singleton_id=1
    for update;
  if not found then
    raise exception 'RISK_CONTROL_STATE_MISSING';
  end if;

  update public.execution_risk_control_state
    set kill_switch_enabled=v_enabled,
        kill_switch_active=case when v_enabled then kill_switch_active else false end,
        kill_switch_reason=case when v_enabled then kill_switch_reason else null end,
        cooldown_started_ms=case when v_enabled then cooldown_started_ms else null end,
        cooldown_until_ms=case when v_enabled then cooldown_until_ms else null end,
        updated_ms=v_now
    where singleton_id=1
    returning * into v_state;

  return jsonb_build_object(
    'enabled',v_state.kill_switch_enabled,
    'active',v_state.kill_switch_active,
    'reason',v_state.kill_switch_reason,
    'updated_ms',v_state.updated_ms,
    'cooldown_started_ms',v_state.cooldown_started_ms,
    'cooldown_until_ms',v_state.cooldown_until_ms
  );
end;
$$;

revoke all on function public.execution_risk_set_kill_switch_enabled(jsonb)
  from public,anon,authenticated;
grant execute on function public.execution_risk_set_kill_switch_enabled(jsonb)
  to service_role;

comment on column public.execution_risk_control_state.kill_switch_enabled is
  'Operator master enable for automatic persistent Demo kill-switch triggers. False suppresses all persistent latch activations and clears any active latch/cooldown. Does not disable order-level protection or reconciliation.';
