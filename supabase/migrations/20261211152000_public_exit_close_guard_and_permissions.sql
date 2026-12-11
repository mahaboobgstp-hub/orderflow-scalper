-- Public strict close guard, Binance Algo TRIGGERED status, and least-privilege RPC access.
begin;
do $migration$
declare v_definition text;
 v_old text := '      if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;';
 v_new text := '      if r.status<>''OPEN'' then raise exception ''POSITION_CLOSE_REQUIRES_OPEN_POSITION''; end if;
      if coalesce(r.remaining_quantity,r.filled_quantity)>greatest(1e-10,r.filled_quantity*1e-8)
         or coalesce(r.remaining_risk_cash,r.filled_risk_cash)>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_ZERO_REMAINING_QUANTITY_AND_RISK'';
      end if;
      if abs(r.filled_quantity-coalesce((select sum(a.quantity) from public.execution_risk_exit_allocations a
          where a.idempotency_key=k),0))>greatest(1e-10,r.filled_quantity*1e-8) then
        raise exception ''POSITION_CLOSE_REQUIRES_COMPLETE_DURABLE_EXIT_ALLOCATIONS'';
      end if;';
begin
 select pg_get_functiondef('public.execution_risk_transition(jsonb)'::regprocedure) into v_definition;
 if position(v_new in v_definition)=0 then
  if position(v_old in v_definition)=0 then raise exception 'Expected close guard not found; refusing rewrite'; end if;
  v_definition:=replace(v_definition,v_old,v_new); execute v_definition;
 end if;
end
$migration$;
do $migration$
declare v_definition text;
 v_old text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'')';
 v_new text := 'stat not in (''NEW'',''ACTIVE'',''WORKING'',''CANCELED'',''EXPIRED'',''REJECTED'',''FILLED'',''TRIGGERED'')';
begin
 select pg_get_functiondef('public.execution_risk_transition(jsonb)'::regprocedure) into v_definition;
 if position(v_new in v_definition)=0 then
  if position(v_old in v_definition)=0 then raise exception 'Public Algo status allowlist differs; refusing rewrite'; end if;
  v_definition:=replace(v_definition,v_old,v_new); execute v_definition;
 end if;
end
$migration$;
revoke all on function public.execution_risk_allocate_exit(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_allocate_exit(jsonb) to service_role;
alter table public.execution_risk_exit_fill_events enable row level security;
alter table public.execution_risk_exit_allocations enable row level security;
revoke all on public.execution_risk_exit_fill_events,public.execution_risk_exit_allocations from public,anon,authenticated;
grant select,insert,update,delete on public.execution_risk_exit_fill_events,public.execution_risk_exit_allocations to service_role;
commit;
