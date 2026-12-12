-- Independent Live execution audit. Do not copy Demo audit rows.
create table public.live_trade_audit
  (like public.demo_trade_audit including all);

alter table public.live_trade_audit enable row level security;
revoke all on table public.live_trade_audit from public, anon, authenticated;
grant all on table public.live_trade_audit to service_role;

comment on table public.live_trade_audit is
  'Live-only execution audit evidence, isolated from Demo trade audit records.';
