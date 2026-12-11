-- Unlike Demo's manual-only exception, Live manual and autonomous orders
-- must both obey the independent Live kill switch and post-fill breach halts.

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
    v_definition := replace(
      v_definition,
      'if v_mode <> ''MANUAL_LIVE'' and (v_kill is null or v_kill) then',
      'if v_kill is null or v_kill then'
    );
    v_definition := replace(
      v_definition,
      'if r.execution_mode <> ''MANUAL_LIVE'' then',
      'if true then'
    );
    v_definition := replace(
      v_definition,
      'if new.execution_mode <> ''MANUAL_LIVE'' then',
      'if true then'
    );
    execute v_definition;
  end loop;
end
$$;
