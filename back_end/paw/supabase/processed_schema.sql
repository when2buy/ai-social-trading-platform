-- Processes raw supabase tables for easy use of dashboard 
-- Emphasis on efficient, incremental-friendly processing
-- @author: Enrico

-- 0) Safety: wrap in a transaction
BEGIN;

-- 1) Compact, write-time "ready" table (one row per (instance, strategy, minute))
CREATE TABLE IF NOT EXISTS processed_equity_minute (
  instance_identifier text NOT NULL,
  strategy_id         text NOT NULL,
  ts_minute           timestamptz NOT NULL,
  -- minute-level totals across all symbols in that strategy
  total_pnl           numeric NOT NULL,
  unrealized_pnl      numeric NOT NULL,
  realized_pnl        numeric NOT NULL,
  position            numeric NOT NULL,
  -- operational
  session_id          uuid,
  -- per-symbol snapshot for that minute (symbol -> {pnl, pos})
  per_symbol          jsonb NOT NULL DEFAULT '{}'::jsonb,
  -- keep your schema's "symbols" field for convenience
  symbols             text[] NOT NULL DEFAULT ARRAY[]::text[],
  PRIMARY KEY (instance_identifier, strategy_id, ts_minute)
);

-- Helps dashboard range queries
CREATE INDEX IF NOT EXISTS px_equity_minute_q
  ON processed_equity_minute (instance_identifier, strategy_id, ts_minute DESC);
CREATE INDEX IF NOT EXISTS pem_inst_ts_idx
  ON processed_equity_minute (instance_identifier, ts_minute);
CREATE INDEX IF NOT EXISTS pem_session_ts_idx
  ON processed_equity_minute (session_id, ts_minute);

-- 2) Support indexes on raw equity to make the minute upsert cheap
--    (latest-per-symbol within a single minute)
CREATE INDEX IF NOT EXISTS equity_instance_strategy_time_idx
  ON equity (instance_identifier, strategy_id, timestamp DESC);

CREATE INDEX IF NOT EXISTS equity_symbol_time_idx  
  ON equity (instance_identifier, strategy_id, symbol, timestamp DESC);

-- 3) Upsert a single (instance,strategy,minute) from raw equity rows
CREATE OR REPLACE FUNCTION upsert_processed_equity_minute(_inst text, _strat text, _min timestamptz)
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
  WITH latest_per_symbol AS (
    SELECT DISTINCT ON (symbol)
           instance_identifier, strategy_id, symbol,
           session_id, total_pnl, unrealized_pnl, realized_pnl, position
    FROM equity
    WHERE instance_identifier = _inst
      AND strategy_id         = _strat
      AND date_trunc('minute', timestamp) = _min
    ORDER BY symbol, timestamp DESC
  ),
  roll AS (
    SELECT
      COALESCE(SUM(total_pnl), 0)      AS total_pnl,
      COALESCE(SUM(unrealized_pnl), 0) AS unrealized_pnl,
      COALESCE(SUM(realized_pnl), 0)   AS realized_pnl,
      COALESCE(SUM(position), 0)       AS position,
      (ARRAY_AGG(session_id) FILTER (WHERE session_id IS NOT NULL))[1] AS session_id,
      COALESCE(jsonb_object_agg(symbol, jsonb_build_object('pnl', total_pnl, 'pos', position)), '{}'::jsonb) AS per_symbol,
      COALESCE(array_agg(symbol ORDER BY symbol), ARRAY[]::text[]) AS symbols
    FROM latest_per_symbol
  )
  INSERT INTO processed_equity_minute
    (instance_identifier, strategy_id, ts_minute,
     total_pnl, unrealized_pnl, realized_pnl, position,
     session_id, per_symbol, symbols)
  SELECT _inst, _strat, _min,
         roll.total_pnl, roll.unrealized_pnl, roll.realized_pnl, roll.position,
         roll.session_id, roll.per_symbol, roll.symbols
  FROM roll
  ON CONFLICT (instance_identifier, strategy_id, ts_minute)
  DO UPDATE SET
    total_pnl      = EXCLUDED.total_pnl,
    unrealized_pnl = EXCLUDED.unrealized_pnl,
    realized_pnl   = EXCLUDED.realized_pnl,
    position       = EXCLUDED.position,
    session_id     = EXCLUDED.session_id,
    per_symbol     = EXCLUDED.per_symbol,
    symbols        = EXCLUDED.symbols;
END;
$$;

-- 4) Trigger on raw equity: maintain the minute snapshot in real time
CREATE OR REPLACE FUNCTION equity_after_write_trg()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
  v_min timestamptz;
BEGIN
  -- bucket to minute in UTC (your equity.timestamp is UTC)
  v_min := date_trunc('minute', NEW.timestamp);
  PERFORM upsert_processed_equity_minute(NEW.instance_identifier, NEW.strategy_id, v_min);
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_equity_after_write ON equity;
CREATE TRIGGER trg_equity_after_write
AFTER INSERT OR UPDATE ON equity
FOR EACH ROW EXECUTE FUNCTION equity_after_write_trg();

-- 5) Starting equity as a regular view
CREATE OR REPLACE VIEW starting_equity AS
SELECT
    sc.instance_identifier,
    sc.strategy_id,
    COALESCE(sc.initial_capital, 0) as starting_equity,
    sc.strategy_type,
    sc.symbols
FROM strategy_configs sc;

-- 6) Thin view that adds NAV from your starting_equity (fixed per instance+strategy)
CREATE OR REPLACE VIEW processed_equity AS
SELECT
  p.instance_identifier,
  p.strategy_id,
  p.ts_minute        AS timestamp,
  p.total_pnl,
  p.unrealized_pnl,
  p.realized_pnl,
  p.position,
  se.starting_equity,
  (se.starting_equity + p.total_pnl)                                AS equity,
  (se.starting_equity + p.total_pnl) / NULLIF(se.starting_equity,0)  AS nav,
  p.per_symbol,
  p.symbols,
  p.session_id,  -- Keep for operational analysis
  DATE(p.ts_minute) AS trade_date
FROM processed_equity_minute p
JOIN starting_equity se
  ON se.instance_identifier = p.instance_identifier
 AND se.strategy_id         = p.strategy_id;

-- 7) Aggregated trades view (regular view, not materialized)
CREATE OR REPLACE VIEW trades_agg AS
SELECT 
    instance_identifier,  -- Primary organizing principle
    session_id,           -- Kept for operational analysis
    strategy_id,
    symbol,
    broker_order_id,
    -- Aggregated trade details
    MAX(timestamp) as timestamp,  -- Latest fill timestamp
    (ARRAY_AGG(side ORDER BY timestamp))[1] as side,           -- First fill's side chronologically
    SUM(quantity) as quantity,
    (ARRAY_AGG(old_position ORDER BY timestamp))[1] as old_position,     -- Position before first fill
    (ARRAY_AGG(new_position ORDER BY timestamp DESC))[1] as new_position,
    -- Weighted average price
    SUM(price * quantity) / NULLIF(SUM(quantity), 0) as price,
    -- Aggregated PnL
    SUM(pnl_gross) as pnl_gross,
    SUM(pnl_net) as pnl_net,
    SUM(slippage) as slippage,
    -- First fill metadata (assuming consistent across fills)
    MIN(signal_price) as signal_price,
    MIN(order_id) as order_id,
    (ARRAY_AGG(metadata ORDER BY timestamp))[1] as metadata,
    -- Derived fields
    DATE(MAX(timestamp)) as trade_date,
    EXTRACT(HOUR FROM MAX(timestamp)) as trade_hour,
    -- Trade type logic
    CASE 
        WHEN (ARRAY_AGG(new_position ORDER BY timestamp DESC))[1] = 0 THEN 'CLOSE'
        ELSE (ARRAY_AGG(side ORDER BY timestamp))[1]
    END as trade_type,
    -- Instance-level running totals
    SUM(SUM(pnl_net)) OVER (
        PARTITION BY instance_identifier, strategy_id 
        ORDER BY MAX(timestamp)
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) as cumulative_pnl_instance
FROM trades
WHERE instance_identifier IS NOT NULL
GROUP BY instance_identifier, session_id, strategy_id, symbol, broker_order_id;

-- Add helpful indexes for dashboard queries
CREATE INDEX IF NOT EXISTS trades_instance_strategy_time 
    ON trades (instance_identifier, strategy_id, timestamp DESC);
    
CREATE INDEX IF NOT EXISTS trades_instance_time 
    ON trades (instance_identifier, timestamp DESC);

-- Add RLS policies for processed_equity_minute table
ALTER TABLE processed_equity_minute ENABLE ROW LEVEL SECURITY;
CREATE POLICY "Public read access" ON processed_equity_minute FOR SELECT USING (true);
CREATE POLICY "Engine insert access" ON processed_equity_minute FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine update access" ON processed_equity_minute FOR UPDATE USING (true);

-- Enable realtime for processed_equity_minute (underlying table for processed_equity view)
ALTER PUBLICATION supabase_realtime ADD TABLE processed_equity_minute;

-- Add comments for documentation
COMMENT ON TABLE processed_equity_minute IS 'Real-time minute-level equity aggregation with trigger-based updates';
COMMENT ON VIEW starting_equity IS 'Instance-based starting equity calculation for each strategy';
COMMENT ON VIEW processed_equity IS 'Instance-based equity curves with NAV calculations, sourced from processed_equity_minute';
COMMENT ON VIEW trades_agg IS 'Instance-based aggregated trades from individual fills';

COMMIT;