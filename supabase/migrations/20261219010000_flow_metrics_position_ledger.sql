-- Atomic confirmed-fill persistence and ledger-backed reporting.
CREATE OR REPLACE FUNCTION public.persist_independent_flow_fill(
    p_order_id text, p_event_id text, p_symbol text, p_side text,
    p_quantity numeric, p_entry_price numeric, p_metadata jsonb DEFAULT '{}'::jsonb
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public
AS $$
BEGIN
    IF NULLIF(trim(p_order_id), '') IS NULL OR NULLIF(trim(p_event_id), '') IS NULL
       OR upper(p_side) NOT IN ('BUY','SELL') OR p_quantity <= 0 OR p_entry_price <= 0 THEN
        RAISE EXCEPTION 'Invalid confirmed Flow fill payload';
    END IF;

    INSERT INTO public.independent_flow_positions
        (order_id, symbol, side, quantity, entry_price, status, metadata)
    VALUES (p_order_id, upper(p_symbol), upper(p_side), p_quantity, p_entry_price,
            'ACTIVE', COALESCE(p_metadata, '{}'::jsonb))
    ON CONFLICT (order_id) DO UPDATE SET
        symbol = EXCLUDED.symbol, side = EXCLUDED.side,
        quantity = EXCLUDED.quantity, entry_price = EXCLUDED.entry_price,
        metadata = public.independent_flow_positions.metadata || EXCLUDED.metadata;

    INSERT INTO public.independent_flow_events
        (event_id, event_type, symbol, side, occurred_at, order_id, metadata)
    VALUES (p_event_id, 'EXECUTED', upper(p_symbol), upper(p_side), now(),
            p_order_id, COALESCE(p_metadata, '{}'::jsonb))
    ON CONFLICT (event_id) DO UPDATE SET
        order_id = EXCLUDED.order_id,
        metadata = public.independent_flow_events.metadata || EXCLUDED.metadata;
END;
$$;

REVOKE ALL ON FUNCTION public.persist_independent_flow_fill(text,text,text,text,numeric,numeric,jsonb)
    FROM public, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.persist_independent_flow_fill(text,text,text,text,numeric,numeric,jsonb)
    TO service_role;

CREATE OR REPLACE FUNCTION public.independent_flow_metrics_range(
    p_start_at timestamptz, p_end_at timestamptz
) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = public
AS $$
BEGIN
    IF p_start_at IS NULL OR p_end_at IS NULL OR p_end_at <= p_start_at
       OR p_end_at - p_start_at > interval '90 days' THEN
        RAISE EXCEPTION 'Invalid Flow metrics date range';
    END IF;
    RETURN jsonb_build_object(
        'identified', (SELECT count(*) FROM public.independent_flow_events
            WHERE event_type = 'IDENTIFIED' AND occurred_at >= p_start_at AND occurred_at < p_end_at),
        -- The position ledger is the source of truth for actual filled entries/exits.
        'taken', (SELECT count(*) FROM public.independent_flow_positions
            WHERE opened_at >= p_start_at AND opened_at < p_end_at),
        'closed', (SELECT count(*) FROM public.independent_flow_positions
            WHERE closed_at >= p_start_at AND closed_at < p_end_at),
        'skipped', (SELECT count(*) FROM public.independent_flow_events
            WHERE event_type = 'SKIPPED' AND occurred_at >= p_start_at AND occurred_at < p_end_at),
        'rejected', (SELECT count(*) FROM public.independent_flow_events
            WHERE event_type = 'REJECTED' AND occurred_at >= p_start_at AND occurred_at < p_end_at),
        'execution_event_gaps', (SELECT count(*) FROM public.independent_flow_positions p
            WHERE p.opened_at >= p_start_at AND p.opened_at < p_end_at
              AND NOT EXISTS (SELECT 1 FROM public.independent_flow_events e
                WHERE e.event_type = 'EXECUTED' AND e.order_id = p.order_id))
    );
END;
$$;

REVOKE ALL ON FUNCTION public.independent_flow_metrics_range(timestamptz,timestamptz)
    FROM public, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.independent_flow_metrics_range(timestamptz,timestamptz)
    TO service_role;
