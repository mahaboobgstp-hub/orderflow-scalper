-- Isolate operator-initiated Manual Demo trades from the autonomous engine's
-- persistent kill switch and startup reconciliation lifecycle.
alter table public.execution_risk_reservations
  add column if not exists execution_mode text not null default 'AUTONOMOUS_DEMO'
  check (execution_mode in ('AUTONOMOUS_DEMO','MANUAL_DEMO'));

-- Atomic, serialized risk reservation RPC. The singleton row and advisory
-- transaction lock prevent concurrent requests from oversubscribing exposure.
create or replace function public.execution_risk_reserve_entry(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  v_key text := p_payload->>'idempotency_key';
  v_mode text := upper(coalesce(p_payload->>'execution_mode','AUTONOMOUS_DEMO'));
  v_client text := p_payload->>'client_order_id';
  v_symbol text := upper(p_payload->>'symbol');
  v_side text := upper(p_payload->>'side');
  v_qty double precision := (p_payload->>'quantity')::double precision;
  v_entry double precision := (p_payload->>'entry_price')::double precision;
  v_stop double precision := (p_payload->>'stop_loss_price')::double precision;
  v_fee double precision := coalesce((p_payload->>'fee_rate')::double precision,0.0004);
  v_equity double precision := (p_payload->>'equity')::double precision;
  v_leverage double precision := (p_payload->>'leverage')::double precision;
  v_now bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
  v_day_start bigint;
  v_daily_pct double precision := coalesce((p_payload->>'max_daily_loss_pct')::double precision,2.0);
  v_exposure_pct double precision := coalesce((p_payload->>'max_total_exposure_pct')::double precision,25.0);
  v_position_pct double precision := coalesce((p_payload->>'max_position_notional_pct')::double precision,25.0);
  v_open_risk_pct double precision := coalesce((p_payload->>'max_total_open_risk_pct')::double precision,3.0);
  v_trade_risk_pct double precision := coalesce((p_payload->>'max_risk_per_trade_pct')::double precision,0.5);
  v_max_leverage double precision := coalesce((p_payload->>'max_leverage')::double precision,5.0);
  v_max_trades integer := coalesce((p_payload->>'max_trades_per_day')::integer,20);
  v_max_positions integer := coalesce((p_payload->>'max_open_positions')::integer,10);
  v_same_symbol_cooldown_seconds integer := coalesce((p_payload->>'same_symbol_cooldown_seconds')::integer,120);
  v_max_losses integer := coalesce((p_payload->>'max_consecutive_losses')::integer,3);
  v_notional double precision;
  v_risk double precision;
  v_daily_limit double precision;
  v_single_limit double precision;
  v_total_limit double precision;
  v_open_limit double precision;
  v_per_trade_limit double precision;
  v_active_notional double precision;
  v_active_risk double precision;
  v_active_positions integer;
  v_daily_net double precision;
  v_daily_entries integer;
  v_consecutive integer;
  v_existing public.execution_risk_reservations%rowtype;
  v_kill boolean;
begin
  if v_mode not in ('MANUAL_DEMO','AUTONOMOUS_DEMO') then raise exception 'INVALID_EXECUTION_MODE'; end if;
  if v_key is null or length(v_key) not between 1 and 128
     or v_client is null or v_client !~ '^[A-Za-z0-9_-]{1,36}$'
     or v_symbol is null or v_symbol !~ '^[A-Z0-9]{1,30}$'
     or v_side not in ('BUY','SELL')
     or v_qty is null or v_qty <= 0 or v_entry is null or v_entry <= 0
     or v_stop is null or v_stop <= 0 or v_equity is null or v_equity <= 0
     or v_leverage is null or v_leverage < 1 or v_fee < 0 or v_fee > 0.05
     or v_same_symbol_cooldown_seconds < 0 or v_same_symbol_cooldown_seconds > 3600
     or v_max_positions < 1 or v_max_positions > 10 then
    raise exception 'INVALID_RESERVATION_INPUT';
  end if;
  if (v_side='BUY' and v_stop>=v_entry) or (v_side='SELL' and v_stop<=v_entry) then
    raise exception 'STOP_NOT_PROTECTIVE';
  end if;

  v_notional := v_qty*v_entry;
  v_risk := v_qty*abs(v_entry-v_stop)+v_qty*(v_entry+v_stop)*v_fee;
  v_daily_limit := v_equity*v_daily_pct/100;
  v_single_limit := v_equity*v_position_pct/100;
  v_total_limit := v_equity*v_exposure_pct/100;
  v_open_limit := v_equity*v_open_risk_pct/100;
  v_per_trade_limit := v_equity*v_trade_risk_pct/100;

  if v_risk>v_per_trade_limit then raise exception 'PER_TRADE_RISK_LIMIT_EXCEEDED'; end if;
  if v_notional>v_single_limit then raise exception 'SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED'; end if;
  if v_leverage>v_max_leverage then raise exception 'MAX_LEVERAGE_EXCEEDED'; end if;

  perform pg_advisory_xact_lock(7319061201);
  select kill_switch_active into v_kill
  from public.execution_risk_control_state where singleton_id=1 for update;
  if v_mode <> 'MANUAL_DEMO' and (v_kill is null or v_kill) then raise exception 'RISK_KILL_SWITCH_ACTIVE_OR_UNINITIALIZED'; end if;

  select * into v_existing from public.execution_risk_reservations where idempotency_key=v_key;
  if found then
    if v_existing.client_order_id=v_client and v_existing.symbol=v_symbol and v_existing.side=v_side
       and v_existing.quantity=v_qty and v_existing.entry_price=v_entry
       and v_existing.stop_loss_price=v_stop and v_existing.fee_rate=v_fee
       and v_existing.notional=v_notional and v_existing.risk_cash=v_risk
       and v_existing.leverage=v_leverage then
      return to_jsonb(v_existing);
    end if;
    raise exception 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_ORDER';
  end if;

  if exists(select 1 from public.execution_risk_reservations
            where symbol=v_symbol and status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')) then
    raise exception 'DUPLICATE_SYMBOL_ACTIVE_RESERVATION';
  end if;

  if v_mode <> 'MANUAL_DEMO' and v_same_symbol_cooldown_seconds > 0 and (
    exists(
      select 1 from public.execution_risk_reservations
      where symbol=v_symbol and status<>'RELEASED'
        and created_ms > v_now - (v_same_symbol_cooldown_seconds::bigint * 1000)
    )
    or exists(
      select 1 from public.execution_risk_closed_trades
      where symbol=v_symbol
        and closed_ms > v_now - (v_same_symbol_cooldown_seconds::bigint * 1000)
    )
  ) then
    raise exception 'SAME_SYMBOL_ENTRY_COOLDOWN_ACTIVE';
  end if;

  select coalesce(sum(
    case when status='OPEN' then filled_notional
         when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
           then filled_notional + greatest(0,quantity-filled_quantity)*entry_price
         else notional end
  ),0),
  coalesce(sum(
    case when status='OPEN' then filled_risk_cash
         when status in ('PARTIAL','UNKNOWN') and filled_quantity>0
           then filled_risk_cash + greatest(0,quantity-filled_quantity)*abs(entry_price-stop_loss_price)
                + greatest(0,quantity-filled_quantity)*(entry_price+stop_loss_price)*fee_rate
         else risk_cash end
  ),0),
  count(distinct symbol)
  into v_active_notional,v_active_risk,v_active_positions
  from public.execution_risk_reservations
  where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN');

  if v_mode <> 'MANUAL_DEMO' then
    if v_active_notional+v_notional>v_total_limit then raise exception 'TOTAL_EXPOSURE_LIMIT_EXCEEDED'; end if;
    if v_active_risk+v_risk>v_open_limit then raise exception 'TOTAL_OPEN_RISK_LIMIT_EXCEEDED'; end if;
    if v_active_positions+1>v_max_positions then raise exception 'MAX_OPEN_POSITIONS_REACHED'; end if;
  end if;

  v_day_start := (extract(epoch from (date_trunc('day',to_timestamp(v_now/1000.0) at time zone 'UTC') at time zone 'UTC'))*1000)::bigint;
  select coalesce(sum(net_pnl),0) into v_daily_net
  from public.execution_risk_closed_trades where closed_ms between v_day_start and v_now;
  if v_mode <> 'MANUAL_DEMO' and (greatest(0,-v_daily_net)>=v_daily_limit or greatest(0,-v_daily_net)+v_active_risk+v_risk>v_daily_limit) then
    raise exception 'DAILY_LOSS_RISK_BUDGET_EXCEEDED';
  end if;

  select count(*) into v_daily_entries from public.execution_risk_reservations
  where created_ms between v_day_start and v_now and status<>'RELEASED';
  if v_mode <> 'MANUAL_DEMO' and v_daily_entries>=v_max_trades then raise exception 'DAILY_TRADE_LIMIT_REACHED'; end if;

  with ordered_losses as (
    select net_pnl,row_number() over(order by closed_ms desc,idempotency_key desc) as rn
    from public.execution_risk_closed_trades where closed_ms between v_day_start and v_now
  )
  select count(*) into v_consecutive from ordered_losses
  where rn <= (select coalesce(min(rn) filter(where net_pnl>=0),2147483647)-1 from ordered_losses)
    and net_pnl<0;
  if v_mode <> 'MANUAL_DEMO' and v_consecutive>=v_max_losses then raise exception 'CONSECUTIVE_LOSS_LIMIT_REACHED'; end if;

  insert into public.execution_risk_reservations(
    idempotency_key,client_order_id,symbol,side,quantity,entry_price,stop_loss_price,execution_mode,
    fee_rate,equity,max_daily_loss_cash,max_total_exposure_cash,max_total_open_risk_cash,
    max_position_notional_cash,max_risk_per_trade_cash,max_consecutive_losses,
    notional,risk_cash,leverage,status,created_ms,updated_ms
  ) values (
    v_key,v_client,v_symbol,v_side,v_qty,v_entry,v_stop,v_mode,v_fee,v_equity,v_daily_limit,
    v_total_limit,v_open_limit,v_single_limit,v_per_trade_limit,v_max_losses,
    v_notional,v_risk,v_leverage,'RESERVED',v_now,v_now
  ) returning * into v_existing;
  return to_jsonb(v_existing);
end;
$$;

revoke all on function public.execution_risk_reserve_entry(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_reserve_entry(jsonb) to service_role;

-- Transactional Stage 6.1 lifecycle RPC. All state changes and audit events
-- are committed atomically. The function is executable only by service_role.
create or replace function public.execution_risk_transition(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  a text := p_payload->>'action';
  k text := p_payload->>'key';
  pid text := p_payload->>'protection_id';
  ts bigint := coalesce((p_payload->>'now_ms')::bigint,(extract(epoch from clock_timestamp())*1000)::bigint);
  r public.execution_risk_reservations%rowtype;
  pr public.execution_risk_protective_orders%rowtype;
  ctl public.execution_risk_control_state%rowtype;
  q double precision;
  n double precision;
  fp double precision;
  fr double precision;
  totalq double precision;
  totaln double precision;
  totalr double precision;
  tol double precision;
  target text;
  stat text;
  oid text;
  cid text;
  rid text;
  breaches text[] := array[]::text[];
  result jsonb;
begin
  if a is null then raise exception 'INVALID_TRANSITION_ACTION'; end if;
  perform pg_advisory_xact_lock(7319061201);
  select * into ctl from public.execution_risk_control_state where singleton_id=1 for update;
  if not found then raise exception 'RISK_CONTROL_STATE_MISSING'; end if;

  if a='set_kill_switch' then
    update public.execution_risk_control_state
      set kill_switch_active=coalesce((p_payload->>'active')::boolean,true),
          kill_switch_reason=case when coalesce((p_payload->>'active')::boolean,true)
            then left(coalesce(p_payload->>'reason','OPERATOR_HALT'),160) else null end,
          updated_ms=ts
      where singleton_id=1 returning * into ctl;
    return jsonb_build_object('active',ctl.kill_switch_active,'reason',ctl.kill_switch_reason,'updated_ms',ctl.updated_ms);
  elsif a='recover_after_restart' then
    if exists(select 1 from public.execution_risk_reservations where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN') and execution_mode <> 'MANUAL_DEMO') then
      update public.execution_risk_control_state set kill_switch_active=true,
        kill_switch_reason='STARTUP_RECONCILIATION_REQUIRED',updated_ms=ts where singleton_id=1;
    end if;
    select coalesce(jsonb_agg(to_jsonb(x)),'[]'::jsonb) into result
      from (select * from public.execution_risk_reservations where status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN') and execution_mode <> 'MANUAL_DEMO' order by created_ms) x;
    return jsonb_build_object('requires_reconciliation',jsonb_array_length(result)>0,
      'reservations',result,'kill_switch_active',(select kill_switch_active from public.execution_risk_control_state where singleton_id=1),
      'automatic_release_performed',false,'automatic_kill_switch_reset',false);
  elsif a='protection_status' then
    select coalesce(jsonb_agg(to_jsonb(x) order by x.role),'[]'::jsonb) into result
      from public.execution_risk_protective_orders x where x.idempotency_key=k;
    return jsonb_build_object('protected',
      (select count(*)=2 and bool_and(status='CONFIRMED') from public.execution_risk_protective_orders where idempotency_key=k),
      'orders',result,'missing_roles',
      (select coalesce(jsonb_agg(role),'[]'::jsonb) from (select unnest(array['STOP_LOSS','TAKE_PROFIT']) role
       except select role from public.execution_risk_protective_orders where idempotency_key=k) z));
  end if;

  if a in ('mark_submitted','mark_unknown','record_fill','release_confirmed','resolve_unknown','record_close') then
    select * into r from public.execution_risk_reservations where idempotency_key=k for update;
    if not found then raise exception 'UNKNOWN_RESERVATION_KEY'; end if;
    if a='mark_submitted' then
      oid := nullif(p_payload->>'order_id','');
      if oid is null or r.status<>'RESERVED' then raise exception 'INVALID_SUBMITTED_TRANSITION'; end if;
      update public.execution_risk_reservations set status='SUBMITTED',exchange_order_id=oid,updated_ms=ts
        where idempotency_key=k returning * into r;
    elsif a='mark_unknown' then
      if r.status not in ('RESERVED','SUBMITTED','PARTIAL') then raise exception 'INVALID_UNKNOWN_ORDER_TRANSITION'; end if;
      update public.execution_risk_reservations set status='UNKNOWN',updated_ms=ts where idempotency_key=k returning * into r;
      if r.execution_mode <> 'MANUAL_DEMO' then
        update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason=left('UNKNOWN_EXCHANGE_ORDER:'||k,160),updated_ms=ts where singleton_id=1;
      end if;
    elsif a='record_fill' then
      cid := p_payload->>'fill_id'; q := (p_payload->>'quantity')::double precision; n := (p_payload->>'notional')::double precision;
      if cid is null or length(cid) not between 1 and 128 or q is null or q<=0 or n is null or n<=0 then raise exception 'INVALID_FILL_INPUT'; end if;
      fp := n/q; fr := q*abs(fp-r.stop_loss_price)+q*(fp+r.stop_loss_price)*r.fee_rate;
      if exists(select 1 from public.execution_risk_fill_events where fill_id=cid) then
        if exists(select 1 from public.execution_risk_fill_events where fill_id=cid and idempotency_key=k and quantity=q and notional=n and risk_cash=fr) then
          return to_jsonb(r)||jsonb_build_object('risk_breach',coalesce(to_jsonb(string_to_array(r.risk_breach_reason,',')),'[]'::jsonb));
        end if;
        raise exception 'FILL_ID_REUSED_WITH_DIFFERENT_PAYLOAD';
      end if;
      if r.status not in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL') then raise exception 'INVALID_FILL_STATE'; end if;
      totalq:=r.filled_quantity+q; totaln:=r.filled_notional+n; totalr:=r.filled_risk_cash+fr;
      tol:=greatest(1e-12,r.quantity*1e-9);
      if totalq>r.quantity+tol then breaches:=array_append(breaches,'OVERFILL_EXCEEDS_RESERVED_QUANTITY'); end if;
      if (r.side='BUY' and fp<=r.stop_loss_price) or (r.side='SELL' and fp>=r.stop_loss_price) then breaches:=array_append(breaches,'FILL_CROSSED_PROTECTIVE_STOP'); end if;
      if totalr>r.max_risk_per_trade_cash then breaches:=array_append(breaches,'PER_TRADE_RISK_LIMIT_BREACHED_AFTER_FILL'); end if;
      if totaln>r.max_position_notional_cash then breaches:=array_append(breaches,'POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_FILL'); end if;
      insert into public.execution_risk_fill_events(fill_id,idempotency_key,quantity,notional,risk_cash,created_ms) values(cid,k,q,n,fr,ts);
      update public.execution_risk_reservations set filled_quantity=totalq,filled_notional=totaln,filled_risk_cash=totalr,
        status=case when totalq>=r.quantity-tol then 'OPEN' else 'PARTIAL' end,
        quantity=case when totalq>=r.quantity-tol then totalq else quantity end,
        entry_price=case when totalq>=r.quantity-tol then totaln/totalq else entry_price end,
        notional=case when totalq>=r.quantity-tol then totaln else notional end,
        risk_cash=case when totalq>=r.quantity-tol then totalr else risk_cash end,
        exchange_order_id=coalesce(nullif(p_payload->>'order_id',''),exchange_order_id),
        risk_breach_reason=case when cardinality(breaches)>0 then left(array_to_string(breaches,','),150) else risk_breach_reason end,
        updated_ms=ts where idempotency_key=k returning * into r;
      if cardinality(breaches)>0 and r.execution_mode <> 'MANUAL_DEMO' then
        update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason=left('POST_FILL_RISK_BREACH:'||array_to_string(breaches,','),160),updated_ms=ts where singleton_id=1;
      end if;
      return to_jsonb(r)||jsonb_build_object('risk_breach',to_jsonb(breaches));
    elsif a='release_confirmed' then
      stat:=upper(p_payload->>'exchange_status'); cid:=p_payload->>'client_order_id'; rid:=p_payload->>'reconciliation_id';
      if stat not in ('CANCELED','REJECTED','EXPIRED') or cid<>r.client_order_id or rid is null or length(rid) not between 1 and 128 then raise exception 'CONFIRMED_RELEASE_VALIDATION_FAILED'; end if;
      if exists(select 1 from public.execution_risk_reconciliation_events where reconciliation_id=rid) then
        if exists(select 1 from public.execution_risk_reconciliation_events where reconciliation_id=rid and idempotency_key=k and client_order_id=cid and exchange_status=stat) then return to_jsonb(r); end if;
        raise exception 'RECONCILIATION_ID_REUSED_WITH_DIFFERENT_PAYLOAD';
      end if;
      if r.status not in ('RESERVED','SUBMITTED','PARTIAL') then raise exception 'INVALID_CONFIRMED_RELEASE_STATE'; end if;
      target:=case when r.filled_quantity>0 then 'OPEN' else 'RELEASED' end;
      insert into public.execution_risk_reconciliation_events values(rid,k,cid,stat,r.exchange_order_id,r.filled_quantity,r.filled_notional,r.filled_risk_cash,ts);
      update public.execution_risk_reservations set status=target,
        quantity=case when target='OPEN' then r.filled_quantity else quantity end,
        entry_price=case when target='OPEN' then r.filled_notional/r.filled_quantity else entry_price end,
        notional=case when target='OPEN' then r.filled_notional else notional end,
        risk_cash=case when target='OPEN' then r.filled_risk_cash else risk_cash end,
        updated_ms=ts where idempotency_key=k returning * into r;
    elsif a='resolve_unknown' then
      rid:=p_payload->>'reconciliation_id'; stat:=upper(p_payload->>'exchange_status'); cid:=p_payload->>'client_order_id';
      oid:=nullif(p_payload->>'order_id',''); q:=(p_payload->>'filled_quantity')::double precision; n:=(p_payload->>'filled_notional')::double precision;
      if r.status<>'UNKNOWN' or stat not in ('CANCELED','REJECTED','EXPIRED','FILLED') or cid<>r.client_order_id or rid is null or q is null or n is null or q<r.filled_quantity or n<r.filled_notional or (q=0 and n<>0) then raise exception 'UNKNOWN_RECONCILIATION_VALIDATION_FAILED'; end if;
      if r.exchange_order_id is not null and oid is not null and r.exchange_order_id<>oid then raise exception 'EXCHANGE_ORDER_ID_MISMATCH'; end if;
      if exists(select 1 from public.execution_risk_reconciliation_events where reconciliation_id=rid) then
        if exists(select 1 from public.execution_risk_reconciliation_events where reconciliation_id=rid and idempotency_key=k and client_order_id=cid and exchange_status=stat and order_id=coalesce(oid,r.exchange_order_id) and filled_quantity=q and filled_notional=n) then return to_jsonb(r); end if;
        raise exception 'RECONCILIATION_ID_REUSED_WITH_DIFFERENT_PAYLOAD';
      end if;
      fp:=case when q>0 then n/q else r.entry_price end;
      fr:=case when q>0 then q*abs(fp-r.stop_loss_price)+q*(fp+r.stop_loss_price)*r.fee_rate else 0 end;
      if fr+1e-8<r.filled_risk_cash or (stat='FILLED' and q+greatest(1e-12,r.quantity*1e-9)<r.quantity) then raise exception 'UNKNOWN_RECONCILIATION_RISK_OR_FILL_MISMATCH'; end if;
      if r.execution_mode <> 'MANUAL_DEMO' and ((r.side='BUY' and q>0 and fp<=r.stop_loss_price) or (r.side='SELL' and q>0 and fp>=r.stop_loss_price) or q>r.quantity+greatest(1e-12,r.quantity*1e-9)) then
        update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason='RECONCILIATION_RISK_BREACH',updated_ms=ts where singleton_id=1;
      end if;
      target:=case when q>0 then 'OPEN' else 'RELEASED' end;
      insert into public.execution_risk_reconciliation_events values(rid,k,cid,stat,coalesce(oid,r.exchange_order_id),q,n,fr,ts);
      update public.execution_risk_reservations set status=target,filled_quantity=q,filled_notional=n,filled_risk_cash=fr,
        quantity=case when q>0 then q else quantity end,entry_price=case when q>0 then fp else entry_price end,
        notional=case when q>0 then n else notional end,risk_cash=case when q>0 then fr else risk_cash end,
        exchange_order_id=coalesce(oid,exchange_order_id),updated_ms=ts where idempotency_key=k returning * into r;
    elsif a='record_close' then
      if r.status<>'OPEN' then raise exception 'POSITION_CLOSE_REQUIRES_OPEN_POSITION'; end if;
      if exists(select 1 from public.execution_risk_protective_orders where idempotency_key=k and status in ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN')) then raise exception 'ACTIVE_PROTECTION_MUST_BE_RECONCILED_BEFORE_CLOSE'; end if;
      insert into public.execution_risk_closed_trades(idempotency_key,symbol,net_pnl,closed_ms)
        values(k,r.symbol,(p_payload->>'net_pnl')::double precision,ts);
      update public.execution_risk_reservations set status='CLOSED',updated_ms=ts where idempotency_key=k returning * into r;
    end if;
    return to_jsonb(r);
  end if;

  if a in ('register_protection','mark_protection_submitted','confirm_protection','mark_protection_unknown','mark_protection_failed','cancel_protection_confirmed','reconcile_protection') then
    if a='register_protection' then
      select * into r from public.execution_risk_reservations where idempotency_key=k for update;
      if not found or (
        r.status<>'OPEN'
        and not (r.execution_mode='MANUAL_DEMO' and r.status in ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL'))
      ) then raise exception 'PROTECTION_REQUIRES_OPEN_OR_MANUAL_PENDING_POSITION'; end if;
      stat:=upper(p_payload->>'role'); cid:=p_payload->>'client_order_id'; oid:=upper(p_payload->>'side');
      fp:=(p_payload->>'trigger_price')::double precision;
      if stat not in ('STOP_LOSS','TAKE_PROFIT') or oid not in ('BUY','SELL') or fp<=0 or
        (stat='STOP_LOSS' and fp<>r.stop_loss_price) or
        (r.side='BUY' and ((stat='STOP_LOSS' and oid<>'SELL') or (stat='TAKE_PROFIT' and (oid<>'SELL' or fp<=r.entry_price)))) or
        (r.side='SELL' and ((stat='STOP_LOSS' and oid<>'BUY') or (stat='TAKE_PROFIT' and (oid<>'BUY' or fp>=r.entry_price)))) then raise exception 'INVALID_PROTECTIVE_ORDER'; end if;
      pid:=k||':'||stat;
      insert into public.execution_risk_protective_orders(protection_id,idempotency_key,role,side,trigger_price,client_order_id,status,created_ms,updated_ms)
        values(pid,k,stat,oid,fp,cid,'PLANNED',ts,ts)
        on conflict(idempotency_key,role) do update set updated_ms=excluded.updated_ms
        where execution_risk_protective_orders.client_order_id=excluded.client_order_id
          and execution_risk_protective_orders.side=excluded.side
          and execution_risk_protective_orders.trigger_price=excluded.trigger_price;
      select * into pr from public.execution_risk_protective_orders where protection_id=pid;
      if not found then raise exception 'PROTECTION_IDEMPOTENCY_CONFLICT'; end if;
    else
      select * into pr from public.execution_risk_protective_orders where protection_id=pid for update;
      if not found then raise exception 'UNKNOWN_PROTECTION_ID'; end if;
      if a='mark_protection_submitted' then
        if pr.status<>'PLANNED' and not (
          pr.status='UNKNOWN'
          and exists(select 1 from public.execution_risk_reservations r where r.idempotency_key=pr.idempotency_key and r.execution_mode='MANUAL_DEMO')
          and (pr.exchange_order_id is null or pr.exchange_order_id=p_payload->>'exchange_order_id')
        ) then raise exception 'INVALID_PROTECTION_SUBMIT_STATE'; end if;
        update public.execution_risk_protective_orders set status='SUBMITTED',exchange_order_id=p_payload->>'exchange_order_id',updated_ms=ts where protection_id=pid returning * into pr;
      elsif a='confirm_protection' then
        stat:=upper(p_payload->>'exchange_status');
        if pr.status not in ('SUBMITTED','UNKNOWN') or p_payload->>'exchange_order_id' is distinct from pr.exchange_order_id or stat not in ('NEW','ACTIVE','WORKING') then raise exception 'INVALID_PROTECTION_CONFIRMATION'; end if;
        update public.execution_risk_protective_orders set status='CONFIRMED',updated_ms=ts where protection_id=pid returning * into pr;
      elsif a='mark_protection_unknown' then
        if pr.status not in ('PLANNED','SUBMITTED') then raise exception 'INVALID_PROTECTION_UNKNOWN_STATE'; end if;
        update public.execution_risk_protective_orders set status='UNKNOWN',updated_ms=ts where protection_id=pid returning * into pr;
        select * into r from public.execution_risk_reservations where idempotency_key=pr.idempotency_key;
        if r.execution_mode <> 'MANUAL_DEMO' then update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason='PROTECTIVE_ORDER_UNKNOWN',updated_ms=ts where singleton_id=1; end if;
      elsif a='mark_protection_failed' then
        if pr.status not in ('PLANNED','SUBMITTED','UNKNOWN') then raise exception 'INVALID_PROTECTION_FAILURE_STATE'; end if;
        update public.execution_risk_protective_orders set status='FAILED',failure_reason=left(p_payload->>'reason',160),updated_ms=ts where protection_id=pid returning * into pr;
        select * into r from public.execution_risk_reservations where idempotency_key=pr.idempotency_key;
        if r.execution_mode <> 'MANUAL_DEMO' then update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason='PROTECTIVE_ORDER_FAILED',updated_ms=ts where singleton_id=1; end if;
      elsif a='cancel_protection_confirmed' then
        if upper(p_payload->>'exchange_status') not in ('CANCELED','EXPIRED') then raise exception 'PROTECTION_CANCEL_REQUIRES_TERMINAL_STATUS'; end if;
        update public.execution_risk_protective_orders set status='CANCELED',updated_ms=ts where protection_id=pid returning * into pr;
        if exists(select 1 from public.execution_risk_reservations where idempotency_key=pr.idempotency_key and status='OPEN') then
          select * into r from public.execution_risk_reservations where idempotency_key=pr.idempotency_key;
          if r.execution_mode <> 'MANUAL_DEMO' then update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason='OPEN_POSITION_PROTECTION_CANCELED',updated_ms=ts where singleton_id=1; end if;
        end if;
      elsif a='reconcile_protection' then
        rid:=p_payload->>'reconciliation_id'; cid:=p_payload->>'client_order_id'; stat:=upper(p_payload->>'exchange_status'); oid:=nullif(p_payload->>'exchange_order_id','');
        if cid<>pr.client_order_id or rid is null or length(rid) not between 1 and 128 or stat not in ('NEW','ACTIVE','WORKING','CANCELED','EXPIRED','REJECTED','FILLED') then raise exception 'INVALID_PROTECTION_RECONCILIATION'; end if;
        if exists(select 1 from public.execution_risk_protection_reconciliation_events where reconciliation_id=rid) then
          if exists(select 1 from public.execution_risk_protection_reconciliation_events where reconciliation_id=rid and protection_id=pid and client_order_id=cid and exchange_status=stat and exchange_order_id is not distinct from oid) then return to_jsonb(pr); end if;
          raise exception 'PROTECTION_RECONCILIATION_ID_CONFLICT';
        end if;
        target:=case when stat in ('NEW','ACTIVE','WORKING') then 'CONFIRMED' when stat in ('CANCELED','EXPIRED') then 'CANCELED' when stat='REJECTED' then 'FAILED' else 'TRIGGERED' end;
        insert into public.execution_risk_protection_reconciliation_events values(rid,pid,cid,stat,oid,ts);
        update public.execution_risk_protective_orders set status=target,exchange_order_id=coalesce(oid,exchange_order_id),updated_ms=ts where protection_id=pid returning * into pr;
        if target<>'CONFIRMED' and exists(select 1 from public.execution_risk_reservations where idempotency_key=pr.idempotency_key and status='OPEN') then
          select * into r from public.execution_risk_reservations where idempotency_key=pr.idempotency_key;
          if r.execution_mode <> 'MANUAL_DEMO' then update public.execution_risk_control_state set kill_switch_active=true,kill_switch_reason='OPEN_POSITION_PROTECTION_NOT_ACTIVE',updated_ms=ts where singleton_id=1; end if;
        end if;
      end if;
    end if;
    return to_jsonb(pr);
  end if;
  raise exception 'UNSUPPORTED_TRANSITION_ACTION';
end;
$$;

revoke all on function public.execution_risk_transition(jsonb) from public,anon,authenticated;
grant execute on function public.execution_risk_transition(jsonb) to service_role;

