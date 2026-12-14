-- Durable, bounded dashboard aggregates for the Binance Futures Demo Live tab.
-- This RPC is server-only; the frontend never receives direct database credentials.
drop function if exists public.phase6_demo_dashboard_metrics();
create or replace function public.phase6_demo_dashboard_metrics(p_window_start_ms bigint default null)
returns jsonb
language sql
security definer
set search_path = public
as $$
with clock as (
  select (extract(epoch from now()) * 1000)::bigint as now_ms,
         ((extract(epoch from now()) * 1000)::bigint - 86400000) as day_start_ms
),
latest_scan as (
  select coalesce(
    nullif(snapshot->>'last_scan_at','')::timestamptz,
    updated_at
  ) as window_start
  from public.engine_monitoring_state
  where singleton_id = 1
  limit 1
),
window_bounds as (
  select
    coalesce(p_window_start_ms,(extract(epoch from (select window_start from latest_scan))*1000)::bigint,
             (select now_ms from clock)) as start_ms,
    least((select now_ms from clock),
          coalesce((extract(epoch from (select window_start from latest_scan))*1000)::bigint,
                   (select now_ms from clock)) + 180000) as end_ms
),
decisions_24h as (
  select
    count(*) filter (where upper(decision)='BUY')::integer as buy_identified,
    count(*) filter (where upper(decision)='SELL')::integer as sell_identified
  from public.decision_logs, clock
  where created_at >= to_timestamp(clock.day_start_ms / 1000.0)
    and created_at <= now()
),
decisions_window as (
  select count(*) filter (where upper(d.decision) in ('BUY','SELL'))::integer as identified
  from public.decision_logs d, window_bounds w
  where (extract(epoch from d.created_at)*1000)::bigint between w.start_ms and w.end_ms
),
executions_24h as (
  select
    count(*) filter (where execution_status='PROTECTED')::integer as executed,
    count(*) filter (where execution_status<>'PROTECTED')::integer as rejected
  from public.demo_trade_audit, clock
  where created_at >= to_timestamp(clock.day_start_ms / 1000.0)
    and created_at <= now()
),
executions_window as (
  select
    count(*) filter (where a.execution_status='PROTECTED')::integer as executed,
    count(*) filter (where a.execution_status not in ('PROTECTED'))::integer as rejected
  from public.demo_trade_audit a, window_bounds w
  where (extract(epoch from a.created_at)*1000)::bigint between w.start_ms and w.end_ms
),
closes_24h as (
  select count(*)::integer as closed,
         coalesce(sum(net_pnl),0)::double precision as realized_net_pnl
  from public.execution_risk_closed_trades, clock
  where closed_ms >= clock.day_start_ms and closed_ms <= clock.now_ms
),
closes_window as (
  select count(*)::integer as closed
  from public.execution_risk_closed_trades, window_bounds w, clock
  where closed_ms between w.start_ms and w.end_ms
),
active_now as (
  select count(*)::integer as active
  from public.execution_risk_reservations
  where status='OPEN' and coalesce(remaining_quantity,0)>0
),
active_window as (
  select count(*)::integer as active
  from public.execution_risk_reservations, window_bounds w
  where status='OPEN' and coalesce(remaining_quantity,0)>0
    and created_ms between w.start_ms and w.end_ms
)
select jsonb_build_object(
  'period','ROLLING_24_HOURS',
  'buy_identified_24h',(select buy_identified from decisions_24h),
  'sell_identified_24h',(select sell_identified from decisions_24h),
  'executed_24h',(select executed from executions_24h),
  'active_now',(select active from active_now),
  'closed_24h',(select closed from closes_24h),
  'realized_net_pnl_24h',(select realized_net_pnl from closes_24h),
  'stage4_rejected_24h',(select rejected from executions_24h),
  'stage2_window_start_ms',(select start_ms from window_bounds),
  'stage2_window_end_ms',(select end_ms from window_bounds),
  'stage2_identified',(select identified from decisions_window),
  'stage2_executed',(select executed from executions_window),
  'stage2_active',(select active from active_window),
  'stage2_closed',(select closed from closes_window),
  'stage2_rejected',(select rejected from executions_window),
  'as_of_ms',(select now_ms from clock)
);
$$;

revoke all on function public.phase6_demo_dashboard_metrics(bigint) from public, anon, authenticated;
grant execute on function public.phase6_demo_dashboard_metrics(bigint) to service_role;
