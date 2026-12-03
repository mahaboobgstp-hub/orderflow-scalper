create unique index if not exists phase6_simulated_positions_one_open_per_symbol
  on public.phase6_simulated_positions(symbol)
  where status = 'OPEN_SIMULATED';
