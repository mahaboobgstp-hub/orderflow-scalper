-- Reject NaN and +/-Infinity in risk-event values. These values can poison
-- exposure, stop-risk, and realized-P&L aggregation despite passing simple > 0 checks.
alter table public.execution_risk_reservations
  add constraint execution_risk_reservations_notional_finite
    check (notional > 0 and notional < 'Infinity'::double precision) not valid,
  add constraint execution_risk_reservations_risk_cash_finite
    check (risk_cash > 0 and risk_cash < 'Infinity'::double precision) not valid,
  add constraint execution_risk_reservations_risk_limits_finite
    check (
      max_daily_loss_cash > 0 and max_daily_loss_cash < 'Infinity'::double precision
      and max_total_exposure_cash > 0 and max_total_exposure_cash < 'Infinity'::double precision
      and max_total_open_risk_cash > 0 and max_total_open_risk_cash < 'Infinity'::double precision
      and max_position_notional_cash > 0 and max_position_notional_cash < 'Infinity'::double precision
      and max_risk_per_trade_cash > 0 and max_risk_per_trade_cash < 'Infinity'::double precision
    ) not valid;

alter table public.execution_risk_fill_events
  add constraint execution_risk_fill_events_quantity_finite
    check (quantity > 0 and quantity < 'Infinity'::double precision) not valid,
  add constraint execution_risk_fill_events_notional_finite
    check (notional > 0 and notional < 'Infinity'::double precision) not valid,
  add constraint execution_risk_fill_events_risk_cash_finite
    check (risk_cash >= 0 and risk_cash < 'Infinity'::double precision) not valid;

alter table public.execution_risk_reconciliation_events
  add constraint execution_risk_reconciliation_fills_finite
    check (
      filled_quantity >= 0 and filled_quantity < 'Infinity'::double precision
      and filled_notional >= 0 and filled_notional < 'Infinity'::double precision
      and filled_risk_cash >= 0 and filled_risk_cash < 'Infinity'::double precision
    ) not valid;

alter table public.execution_risk_protective_orders
  add constraint execution_risk_protective_orders_trigger_finite
    check (trigger_price > 0 and trigger_price < 'Infinity'::double precision) not valid;

alter table public.execution_risk_closed_trades
  add constraint execution_risk_closed_trades_net_pnl_finite
    check (net_pnl > '-Infinity'::double precision and net_pnl < 'Infinity'::double precision) not valid;

alter table public.execution_risk_reservations
  validate constraint execution_risk_reservations_notional_finite,
  validate constraint execution_risk_reservations_risk_cash_finite,
  validate constraint execution_risk_reservations_risk_limits_finite;
alter table public.execution_risk_fill_events
  validate constraint execution_risk_fill_events_quantity_finite,
  validate constraint execution_risk_fill_events_notional_finite,
  validate constraint execution_risk_fill_events_risk_cash_finite;
alter table public.execution_risk_reconciliation_events
  validate constraint execution_risk_reconciliation_fills_finite;
alter table public.execution_risk_protective_orders
  validate constraint execution_risk_protective_orders_trigger_finite;
alter table public.execution_risk_closed_trades
  validate constraint execution_risk_closed_trades_net_pnl_finite;
