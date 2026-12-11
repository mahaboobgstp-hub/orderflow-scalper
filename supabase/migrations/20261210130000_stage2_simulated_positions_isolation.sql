-- Add the paper-position persistence table used by PostgresRiskLedger
-- to the isolated Stage 2 schema. Clone structure only; never copy public rows.
begin;

do $$
begin
  if to_regclass('stage2_test.phase6_simulated_positions') is null then
    execute 'create table stage2_test.phase6_simulated_positions (like public.phase6_simulated_positions including all)';
  end if;
end $$;

-- LIKE INCLUDING ALL does not guarantee the source indexes are reproduced
-- under the destination schema on every supported PostgreSQL version.
create unique index if not exists phase6_simulated_positions_pkey
  on stage2_test.phase6_simulated_positions(position_id);
create index if not exists phase6_simulated_positions_symbol_updated_idx
  on stage2_test.phase6_simulated_positions(symbol, updated_ms desc);
create unique index if not exists phase6_simulated_positions_one_open_per_symbol
  on stage2_test.phase6_simulated_positions(symbol)
  where status = 'OPEN_SIMULATED';

alter table stage2_test.phase6_simulated_positions enable row level security;
revoke all on table stage2_test.phase6_simulated_positions from anon, authenticated;
grant select, insert, update, delete on table stage2_test.phase6_simulated_positions to service_role;

do $$
begin
  if (select count(*) from stage2_test.phase6_simulated_positions) <> 0 then
    raise exception 'STAGE2_SIMULATED_POSITIONS_MUST_START_EMPTY';
  end if;
  if not exists (
    select 1 from pg_indexes where schemaname='stage2_test'
      and tablename='phase6_simulated_positions'
      and indexname='phase6_simulated_positions_symbol_updated_idx'
  ) or not exists (
    select 1 from pg_indexes where schemaname='stage2_test'
      and tablename='phase6_simulated_positions'
      and indexname='phase6_simulated_positions_one_open_per_symbol'
  ) then
    raise exception 'STAGE2_SIMULATED_POSITIONS_INDEX_MISSING';
  end if;
end $$;

commit;
