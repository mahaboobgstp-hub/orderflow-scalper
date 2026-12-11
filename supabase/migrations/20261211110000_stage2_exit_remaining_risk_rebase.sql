-- Stage 2 only: atomically persist exit-adjusted reservation quantities and risk.
-- This migration must be applied only to the isolated stage2_test schema.
begin;

alter table stage2_test.execution_risk_reservations
  add column if not exists remaining_quantity double precision not null default 0,
  add column if not exists remaining_notional double precision not null default 0,
  add column if not exists remaining_risk_cash double precision not null default 0;

update stage2_test.execution_risk_reservations
set remaining_quantity=filled_quantity,
    remaining_notional=filled_notional,
    remaining_risk_cash=filled_risk_cash
where remaining_quantity=0 and remaining_notional=0 and remaining_risk_cash=0
  and filled_quantity>0;

create or replace function stage2_test.execution_risk_allocate_exit(p_payload jsonb)
returns jsonb
language plpgsql
security invoker
set search_path = ''
as $$
declare
  v_trade_id text := p_payload->>'trade_id';
  v_symbol text := upper(trim(p_payload->>'symbol'));
  v_closing_side text := upper(p_payload->>'closing_side');
  v_position_side text := upper(coalesce(p_payload->>'position_side','BOTH'));
  v_entry_side text;
  v_qty double precision := (p_payload->>'quantity')::double precision;
  v_price double precision := (p_payload->>'price')::double precision;
  v_pnl double precision := (p_payload->>'realized_pnl')::double precision;
  v_fee double precision := (p_payload->>'commission')::double precision;
  v_time bigint := (p_payload->>'trade_time_ms')::bigint;
  v_now bigint := coalesce((p_payload->>'now_ms')::bigint,
    (extract(epoch from clock_timestamp())*1000)::bigint);
  v_hash text;
  v_existing text;
  v_remaining double precision;
  v_lot record;
  v_event record;
  v_event_remaining double precision;
  v_event_alloc jsonb;
  v_ratio double precision;
  v_take double precision;
  v_alloc jsonb := '[]'::jsonb;
  v_rebased jsonb := '[]'::jsonb;
  v_tol double precision;
  v_exited double precision;
  v_remaining_qty double precision;
  v_entry_price double precision;
  v_remaining_notional double precision;
  v_remaining_risk double precision;
begin
  if coalesce((p_payload->>'history_complete')::boolean,false) is not true then
    raise exception 'EXIT_TRADE_HISTORY_INCOMPLETE';
  end if;
  if v_trade_id is null or length(v_trade_id) not between 1 and 128
     or v_symbol is null or v_symbol='' or v_closing_side not in ('BUY','SELL')
     or v_qty is null or v_qty<=0 or v_qty in ('NaN'::double precision,'Infinity'::double precision,'-Infinity'::double precision)
     or v_price is null or v_price<=0 or v_price in ('NaN'::double precision,'Infinity'::double precision,'-Infinity'::double precision)
     or v_pnl is null or v_pnl in ('NaN'::double precision,'Infinity'::double precision,'-Infinity'::double precision)
     or v_fee is null or v_fee<0 or v_fee in ('NaN'::double precision,'Infinity'::double precision,'-Infinity'::double precision)
     or v_time is null then
    raise exception 'INVALID_EXIT_TRADE_INPUT';
  end if;
  if v_position_side not in ('BOTH','LONG','SHORT') then
    raise exception 'AMBIGUOUS_EXIT_POSITION_SIDE';
  end if;
  v_entry_side := case when v_closing_side='SELL' then 'BUY' else 'SELL' end;
  if (v_position_side='LONG' and v_entry_side<>'BUY')
     or (v_position_side='SHORT' and v_entry_side<>'SELL') then
    raise exception 'EXIT_SIDE_POSITION_SIDE_MISMATCH';
  end if;

  perform pg_advisory_xact_lock(7319061201);
  v_hash := pg_catalog.md5(convert_to(jsonb_build_object(
    'trade_id',v_trade_id,'symbol',v_symbol,'closing_side',v_closing_side,
    'position_side',v_position_side,'quantity',v_qty,'price',v_price,
    'realized_pnl',v_pnl,'commission',v_fee,'trade_time_ms',v_time,
    'order_id',p_payload->>'order_id','client_order_id',p_payload->>'client_order_id'
  )::text,'UTF8'));

  select payload_hash into v_existing
    from stage2_test.execution_risk_exit_fill_events
    where trade_id=v_trade_id for update;
  if found then
    if v_existing<>v_hash then
      raise exception 'EXIT_TRADE_ID_REUSED_WITH_DIFFERENT_PAYLOAD';
    end if;
    select coalesce(jsonb_agg(to_jsonb(a) order by a.allocation_sequence),'[]'::jsonb)
      into v_alloc from stage2_test.execution_risk_exit_allocations a
      where a.trade_id=v_trade_id;
    select coalesce(jsonb_agg(jsonb_build_object(
      'idempotency_key',r.idempotency_key,
      'original_filled_quantity',r.filled_quantity,
      'remaining_quantity',r.remaining_quantity,
      'remaining_notional',r.remaining_notional,
      'remaining_risk_cash',r.remaining_risk_cash
    ) order by r.created_ms,r.idempotency_key),'[]'::jsonb)
      into v_rebased
      from stage2_test.execution_risk_reservations r
      where r.idempotency_key in (
        select a.idempotency_key from stage2_test.execution_risk_exit_allocations a
        where a.trade_id=v_trade_id
      );
    return jsonb_build_object('trade_id',v_trade_id,'allocations',v_alloc,
      'rebased_reservations',v_rebased,'idempotent_replay',true);
  end if;

  if exists (
    select 1 from stage2_test.execution_risk_reservations r
    where r.symbol=v_symbol and r.status in ('OPEN','PARTIAL')
      and r.side<>v_entry_side
      and greatest(0,r.filled_quantity-coalesce((select sum(a.quantity)
        from stage2_test.execution_risk_exit_allocations a
        where a.idempotency_key=r.idempotency_key),0))>1e-12
  ) then raise exception 'MIXED_DIRECTION_EXIT_LOTS'; end if;

  select coalesce(sum(greatest(0,r.filled_quantity-coalesce(x.exited,0))),0)
    into v_remaining
    from stage2_test.execution_risk_reservations r
    left join lateral (select sum(a.quantity) exited
      from stage2_test.execution_risk_exit_allocations a
      where a.idempotency_key=r.idempotency_key) x on true
    where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL');
  v_tol := greatest(1e-12,v_qty*1e-9);
  if v_qty>v_remaining+v_tol then
    raise exception 'EXIT_EXCEEDS_REMAINING_ENTRY_QUANTITY';
  end if;

  insert into stage2_test.execution_risk_exit_fill_events
    (trade_id,symbol,closing_side,position_side,quantity,price,realized_pnl,commission,
     trade_time_ms,order_id,client_order_id,payload_hash,created_ms)
  values (v_trade_id,v_symbol,v_closing_side,v_position_side,v_qty,v_price,v_pnl,v_fee,
    v_time,nullif(p_payload->>'order_id',''),nullif(p_payload->>'client_order_id',''),v_hash,v_now);

  delete from stage2_test.execution_risk_exit_allocations a
    where a.trade_id in (
      select e.trade_id from stage2_test.execution_risk_exit_fill_events e
      where e.symbol=v_symbol
    );

  v_alloc := '[]'::jsonb;
  for v_event in
    select * from stage2_test.execution_risk_exit_fill_events
    where symbol=v_symbol order by trade_time_ms asc,trade_id asc
  loop
    v_event_remaining := v_event.quantity;
    v_event_alloc := '[]'::jsonb;
    for v_lot in
      select r.idempotency_key,
        greatest(0,r.filled_quantity-coalesce(x.exited,0)) remaining_qty
      from stage2_test.execution_risk_reservations r
      left join lateral (select sum(a.quantity) exited
        from stage2_test.execution_risk_exit_allocations a
        where a.idempotency_key=r.idempotency_key) x on true
      where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL')
      order by r.created_ms asc,r.idempotency_key asc
      for update of r
    loop
      exit when v_event_remaining<=v_tol;
      if v_lot.remaining_qty>v_tol then
        v_take := least(v_lot.remaining_qty,v_event_remaining);
        v_ratio := v_take/v_event.quantity;
        insert into stage2_test.execution_risk_exit_allocations
          (trade_id,idempotency_key,allocation_sequence,quantity,realized_pnl,commission,created_ms)
        values (v_event.trade_id,v_lot.idempotency_key,jsonb_array_length(v_event_alloc),v_take,
          v_event.realized_pnl*v_ratio,v_event.commission*v_ratio,v_now);
        v_event_alloc := v_event_alloc || jsonb_build_array(jsonb_build_object(
          'trade_id',v_event.trade_id,'idempotency_key',v_lot.idempotency_key,
          'allocation_sequence',jsonb_array_length(v_event_alloc),'quantity',v_take,
          'realized_pnl',v_event.realized_pnl*v_ratio,'commission',v_event.commission*v_ratio));
        v_event_remaining := v_event_remaining-v_take;
      end if;
    end loop;
    if v_event_remaining>v_tol then
      raise exception 'EXIT_ALLOCATION_INCOMPLETE';
    end if;
    if v_event.trade_id=v_trade_id then
      v_alloc := v_event_alloc;
    end if;
  end loop;

  -- Persist the rebase in the same transaction as event insertion and FIFO rebuild.
  for v_lot in
    select r.*,
      coalesce((select sum(a.quantity) from stage2_test.execution_risk_exit_allocations a
        where a.idempotency_key=r.idempotency_key),0) exited_quantity
    from stage2_test.execution_risk_reservations r
    where r.symbol=v_symbol and r.side=v_entry_side and r.status in ('OPEN','PARTIAL')
    order by r.created_ms asc,r.idempotency_key asc
    for update
  loop
    v_exited := v_lot.exited_quantity;
    v_remaining_qty := greatest(0,v_lot.filled_quantity-v_exited);
    v_entry_price := case when v_lot.filled_quantity>0
      then v_lot.filled_notional/v_lot.filled_quantity else v_lot.entry_price end;
    v_remaining_notional := v_remaining_qty*v_entry_price;
    v_remaining_risk := v_remaining_qty*abs(v_entry_price-v_lot.stop_loss_price)
      + v_remaining_qty*(v_entry_price+v_lot.stop_loss_price)*v_lot.fee_rate;
    update stage2_test.execution_risk_reservations
      set remaining_quantity=v_remaining_qty,
          remaining_notional=v_remaining_notional,
          remaining_risk_cash=v_remaining_risk,
          updated_ms=v_now
      where idempotency_key=v_lot.idempotency_key;
    v_rebased := v_rebased || jsonb_build_array(jsonb_build_object(
      'idempotency_key',v_lot.idempotency_key,
      'original_filled_quantity',v_lot.filled_quantity,
      'remaining_quantity',v_remaining_qty,
      'remaining_notional',v_remaining_notional,
      'remaining_risk_cash',v_remaining_risk
    ));
  end loop;

  return jsonb_build_object('trade_id',v_trade_id,'allocations',v_alloc,
    'rebased_reservations',v_rebased,'allocated_quantity',v_qty,
    'idempotent_replay',false);
end;
$$;

grant execute on function stage2_test.execution_risk_allocate_exit(jsonb) to service_role;
commit;
