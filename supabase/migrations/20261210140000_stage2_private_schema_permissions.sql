-- Stage 2 schema is private to the backend service role.
-- The schema is not an end-user PostgREST surface. Authenticated and anon
-- clients must not read or mutate risk reservations, fills, protections, or
-- simulated positions. The backend uses the service-role credential only.
begin;

revoke all on schema stage2_test from public, anon, authenticated;
grant usage on schema stage2_test to service_role;

revoke all privileges on all tables in schema stage2_test
  from public, anon, authenticated;
grant select, insert, update, delete on all tables in schema stage2_test
  to service_role;

revoke all privileges on all sequences in schema stage2_test
  from public, anon, authenticated;
grant usage, select, update on all sequences in schema stage2_test
  to service_role;

revoke execute on all functions in schema stage2_test
  from public, anon, authenticated;
grant execute on all functions in schema stage2_test to service_role;

-- Keep future objects private by default when created by the migration owner.
alter default privileges in schema stage2_test
  revoke all on tables from public, anon, authenticated;
alter default privileges in schema stage2_test
  revoke all on sequences from public, anon, authenticated;
alter default privileges in schema stage2_test
  revoke execute on functions from public, anon, authenticated;

do $$
declare
  v_bad_tables integer;
  v_bad_functions integer;
begin
  if has_schema_privilege('anon', 'stage2_test', 'USAGE')
     or has_schema_privilege('authenticated', 'stage2_test', 'USAGE')
     or not has_schema_privilege('service_role', 'stage2_test', 'USAGE') then
    raise exception 'STAGE2_SCHEMA_USAGE_PRIVILEGE_CHECK_FAILED';
  end if;

  select count(*) into v_bad_tables
  from information_schema.role_table_grants
  where table_schema = 'stage2_test'
    and grantee in ('PUBLIC', 'anon', 'authenticated');

  select count(*) into v_bad_functions
  from pg_proc p
  join pg_namespace n on n.oid = p.pronamespace
  where n.nspname = 'stage2_test'
    and (
      has_function_privilege('anon', p.oid, 'EXECUTE')
      or has_function_privilege('authenticated', p.oid, 'EXECUTE')
    );

  if v_bad_tables <> 0 or v_bad_functions <> 0 then
    raise exception 'STAGE2_SCHEMA_PUBLIC_PRIVILEGES_REMAIN';
  end if;
end $$;

commit;
