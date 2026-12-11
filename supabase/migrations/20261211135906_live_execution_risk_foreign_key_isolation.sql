-- Ensure every Live ledger foreign key targets the corresponding Live table.
-- PostgreSQL omits schema qualification from pg_get_constraintdef when the
-- referenced table is in the same schema, so the initial clone must explicitly
-- rewrite the unqualified REFERENCES names as well.

do $$
declare
  item record;
  v_definition text;
begin
  for item in
    select c.relname as source_table, con.conname,
           pg_get_constraintdef(con.oid) as definition
    from pg_constraint con
    join pg_class c on c.oid=con.conrelid
    join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='public'
      and c.relname like 'live_execution_risk_%'
      and con.contype='f'
    order by c.relname, con.conname
  loop
    execute format(
      'alter table public.%I drop constraint %I',
      item.source_table, item.conname
    );
    v_definition := replace(
      item.definition,
      'REFERENCES execution_risk_',
      'REFERENCES live_execution_risk_'
    );
    execute format(
      'alter table public.%I add constraint %I %s',
      item.source_table, item.conname, v_definition
    );
  end loop;
end
$$;
