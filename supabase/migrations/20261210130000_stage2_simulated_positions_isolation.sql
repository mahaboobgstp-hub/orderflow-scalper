-- Add the paper-position persistence table used by PostgresRiskLedger
-- to the isolated Stage 2 schema. The source table is cloned structurally only;
-- no public rows are copied and all API requests remain schema-routed.
begin;

do $$
begin
  if to_regclass('stage2_test.phase6_simulated_positions') is null then
    execute 'create table stage2_test.phase6_simulated_positions (like public.phase6_simulated_positions including all)';
  end if;
end $$;

alter table stage2_test.phase6_simulated_positions enable row level security;
revoke all on table stage2_test.phase6_simulated_positions from anon, authenticated;
grant select, insert, update, delete on table stage2_test.phase6_simulated_positions to service_role;

do $$
begin
  if to_regclass('stage2_test.phase6_simulated_positions') is null then
    raise exception 'STAGE2_SIMULATED_POSITIONS_TABLE_MISSING';
  end if;
  if (select count(*) from stage2_test.phase6_simulated_positions) <> 0 then
    raise exception 'STAGE2_SIMULATED_POSITIONS_MUST_START_EMPTY';
  end if;
  if not exists (
    select 1 from pg_indexes
    where schemaname='stage2_test'
      and tablename='phase6_simulated_positions'
      and indexname='phase6_simulated_positions_symbol_updated_idx'
  ) then
    raise exception 'STAGE2_SIMULATED_POSITIONS_INDEX_MISSING';
  end if;
  if not exists (
    select 1 from pg_indexes
    where schemaname='stage2_test'
      and tablename='phase6_simulated_positions'
      and indexname='phase6_simulated_positions_one_open_per_symbol'
  ) then
    raise exception 'STAGE2_SIMULATED_POSITIONS_UNIQUE_INDEX_MISSING';
  end if;
end $$;

commit;
