-- Live ledger lifecycle labels must not inherit Demo-specific manual exemptions.
-- Every Live execution mode remains subject to its own persistent kill switch.

alter table public.live_execution_risk_reservations
  drop constraint execution_risk_reservations_execution_mode_check;

alter table public.live_execution_risk_reservations
  add constraint live_execution_risk_reservations_execution_mode_check
  check (execution_mode in ('MANUAL_LIVE', 'AUTONOMOUS_LIVE'));

alter table public.live_execution_risk_reservations
  alter column execution_mode set default 'AUTONOMOUS_LIVE';

do $$
declare
  item record;
  v_definition text;
begin
  for item in
    select p.oid
    from pg_proc p
    join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public'
      and p.prokind='f'
      and p.proname like 'live_execution_risk_%'
  loop
    v_definition := pg_get_functiondef(item.oid);
    v_definition := replace(v_definition, 'MANUAL_DEMO', 'MANUAL_LIVE');
    v_definition := replace(v_definition, 'AUTONOMOUS_DEMO', 'AUTONOMOUS_LIVE');
    execute v_definition;
  end loop;
end
$$;
