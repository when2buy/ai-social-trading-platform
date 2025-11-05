-------- PAW System Raw Supabase Schema

-- The idea is to use supabase as a centralized logging database for our system, 
-- so that we can track, manage, and compare different sessions of our system on 
-- different servers and on different brokerage accounts

-- NOTE: Using DECIMALS allows for both strings and floats to be passed (we prefer the former for decimal.Decimals)

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

--- 1. Instances Table (Primary organizing principle)

CREATE TABLE instances (
    instance_identifier TEXT PRIMARY KEY,   -- 'greedy', 'iex', 'sip', 'crypto'
    created_at TIMESTAMPTZ DEFAULT NOW(),
    last_active TIMESTAMPTZ
);

-- Indexes for instances
CREATE INDEX idx_instances_last_active ON instances(last_active);

--- 2. Trading Sessions Table 

CREATE TABLE trading_sessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_start TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    session_end TIMESTAMPTZ,
    -- Identity
    branch_name TEXT NOT NULL,               -- 'supabase-wip', 'cloud-server', 'local-backup'
    deployment_mode TEXT NOT NULL,           -- 'paper', 'live', 'backtest'
    instance_identifier TEXT NOT NULL,       -- 'greedy', 'iex', 'sip', 'crypto'
    -- Broker account (for execution)
    broker_name TEXT NOT NULL,               -- 'alpaca', 'ibkr', 'kucoin'
    broker_mode TEXT,                        -- 'paper', 'live'
    broker_account_id TEXT,                 
    broker_api_key TEXT,                                        
    -- Account details
    initial_buying_power DECIMAL,
    initial_cash DECIMAL,
    initial_portfolio_value DECIMAL, 
    account_currency TEXT DEFAULT 'USD',
    account_type TEXT,                       -- 'cash', 'margin'
    pattern_day_trader BOOLEAN,
    -- Session health
    status TEXT DEFAULT 'starting',          -- 'starting', 'running', 'stopped', 'crashed'
    session_duration_seconds INTEGER,
    trade_count INTEGER DEFAULT 0,
    last_heartbeat TIMESTAMPTZ,
    end_reason TEXT,                         -- 'user_stop', 'crash', 'error'
    error_message TEXT,
    -- Instance continuity tracking  
    restart_reason TEXT,                     -- 'bug_fix', 'overnight_stop', 'code_update', 'config_change', 'crash_recovery', 'manual_stop', 'fresh_start'
    restart_metadata JSONB,                  -- Additional context about the restart
    is_continuation BOOLEAN DEFAULT TRUE,    -- FALSE only for completely fresh starts
    prior_session_id UUID REFERENCES trading_sessions(id), -- Links to previous session in instance chain
    -- System context
    server_hostname TEXT,
    config_snapshot JSONB,                   -- full session config with sensitive keys redacted
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for trading_sessions
CREATE INDEX idx_session_active ON trading_sessions(is_active, status);
CREATE INDEX idx_session_instance ON trading_sessions(instance_identifier, deployment_mode);
CREATE INDEX idx_session_timerange ON trading_sessions(session_start, session_end);
CREATE UNIQUE INDEX idx_session_unique ON trading_sessions(branch_name, instance_identifier, session_start);
CREATE INDEX idx_session_broker ON trading_sessions(broker_name, broker_mode);
CREATE INDEX idx_session_api_key ON trading_sessions(broker_api_key);
CREATE INDEX idx_session_account ON trading_sessions(broker_account_id);

--- 3. Trades Table

CREATE TABLE trades (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT NOT NULL REFERENCES instances(instance_identifier),  -- Primary organizing principle
    timestamp TIMESTAMPTZ NOT NULL,
    strategy_id TEXT NOT NULL,
    strategy_type TEXT NOT NULL,             -- Extracted from strategy_id
    symbols TEXT[] NOT NULL,                 -- Extracted from strategy_id
    -- Trade details
    side TEXT NOT NULL,                      -- 'BUY', 'SELL', 'BUY_TO_COVER', 'SELL_TO_SHORT'
    symbol TEXT NOT NULL,
    quantity DECIMAL NOT NULL,
    price DECIMAL NOT NULL,
    -- Position tracking
    old_position DECIMAL,
    new_position DECIMAL,
    -- PnL
    pnl_gross DECIMAL,
    pnl_net DECIMAL,
    slippage DECIMAL,
    signal_price DECIMAL,
    -- Order tracking
    order_id TEXT,
    broker_order_id TEXT,
    -- Metadata
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for trades
CREATE INDEX idx_trades_session_strategy ON trades(session_id, strategy_id);
CREATE INDEX idx_trades_timestamp ON trades(timestamp);
CREATE INDEX idx_trades_strategy_type ON trades(strategy_type);
CREATE INDEX idx_trades_symbols ON trades USING GIN(symbols);   -- GIN is PostgreSQL's specialized index for array datatypes
CREATE INDEX idx_trades_pnl ON trades(pnl_net);
CREATE INDEX idx_trades_symbol ON trades(symbol);
CREATE INDEX idx_trades_order_id ON trades(order_id);
CREATE INDEX idx_trades_broker_order_id ON trades(broker_order_id);
CREATE INDEX idx_trades_side ON trades(side);

--- 4. Equity Table

CREATE TABLE equity (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT NOT NULL REFERENCES instances(instance_identifier),  -- Primary organizing principle
    timestamp TIMESTAMPTZ NOT NULL,
    strategy_id TEXT NOT NULL,
    symbols TEXT[],
    symbol TEXT,
    total_pnl DECIMAL,
    unrealized_pnl DECIMAL,
    realized_pnl DECIMAL,
    position DECIMAL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for equity
CREATE INDEX idx_equity_session_strategy ON equity(session_id, strategy_id);
CREATE INDEX idx_equity_timestamp ON equity(timestamp);
CREATE INDEX idx_equity_unrealized_pnl ON equity(unrealized_pnl);
CREATE INDEX idx_equity_realized_pnl ON equity(realized_pnl);
CREATE INDEX idx_equity_total_pnl ON equity(total_pnl);
CREATE INDEX idx_equity_position ON equity(position);
CREATE INDEX idx_equity_symbols ON equity USING GIN(symbols);

--- 5. Indicators Table

CREATE TABLE indicators (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT NOT NULL REFERENCES instances(instance_identifier),  -- Primary organizing principle
    timestamp TIMESTAMPTZ NOT NULL,
    strategy_id TEXT NOT NULL,
    symbols TEXT[],
    symbol TEXT,
    indicator_name TEXT NOT NULL,
    value DECIMAL,
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for indicators
CREATE INDEX idx_indicators_session_strategy ON indicators(session_id, strategy_id, indicator_name);
CREATE INDEX idx_indicators_timestamp ON indicators(timestamp);
CREATE INDEX idx_indicators_name_value ON indicators(indicator_name, value);

--- 6. Missed Signals Table

CREATE TABLE missed_signals (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT NOT NULL REFERENCES instances(instance_identifier),  -- Primary organizing principle
    timestamp TIMESTAMPTZ NOT NULL,
    strategy_id TEXT NOT NULL,
    symbols TEXT[],
    symbol TEXT,
    signal_type TEXT,
    reason TEXT,
    target_position DECIMAL, -- this is more for PM layer-induced missed signals
    current_position DECIMAL, -- this is more for PM layer-induced missed signals
    signal_price DECIMAL,
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for missed_signals
CREATE INDEX idx_missed_session_strategy ON missed_signals(session_id, strategy_id);
CREATE INDEX idx_missed_reason ON missed_signals(reason);
CREATE INDEX idx_missed_timestamp ON missed_signals(timestamp);

--- 7. Strategy Configs Snapshots Table
-- Allows us to know historical parameter information

CREATE TABLE strategy_configs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT NOT NULL REFERENCES instances(instance_identifier),
    strategy_id TEXT NOT NULL,
    strategy_type TEXT NOT NULL,
    symbols TEXT[],
    -- Strategy parameters (still JSONB for flexibility)
    parameters JSONB,
    -- Position sizing (individual fields for common queries)
    position_size DECIMAL,
    initial_capital DECIMAL,
    -- Data feed configuration (individual fields matching YAML structure)
    market_data_broker TEXT,
    data_feed TEXT,
    market_data_mode TEXT,
    market_data_timeframe TEXT,
    execution_broker TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for strategy_configs
CREATE INDEX idx_strategy_configs_session ON strategy_configs(session_id);
CREATE INDEX idx_strategy_configs_instance ON strategy_configs(instance_identifier);
CREATE INDEX idx_strategy_configs_type ON strategy_configs(strategy_type);
CREATE UNIQUE INDEX idx_strategy_configs_unique ON strategy_configs(session_id, strategy_id);

-- NOTE: Removed near_misses because with supabase, that becomes useless

-- 8. Engine Errors Table

CREATE TABLE engine_errors (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT REFERENCES instances(instance_identifier),  -- For filtering errors by instance
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    error_level TEXT NOT NULL,               -- 'CRITICAL', 'ERROR', 'WARNING', 'INFO'
    error_type TEXT NOT NULL,                -- 'BrokerConnectionError', 'OrderError'
    error_message TEXT NOT NULL,
    exception_traceback TEXT,
    function_name TEXT,
    module_name TEXT,
    filename TEXT NOT NULL,                  -- Promoted from metadata
    line_number INTEGER,                     -- Promoted from metadata
    logger_name TEXT NOT NULL,               -- Promoted from metadata
    server_hostname TEXT,
    memory_usage_mb INTEGER,
    cpu_usage_percent DECIMAL,
    metadata JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for engine_errors
CREATE INDEX idx_errors_session_level ON engine_errors(session_id, error_level);
CREATE INDEX idx_errors_instance ON engine_errors(instance_identifier, error_level);
CREATE INDEX idx_errors_type ON engine_errors(error_type);
CREATE INDEX idx_errors_logger_name ON engine_errors(logger_name);
CREATE INDEX idx_errors_filename ON engine_errors(filename);

-- 9. Session Heartbeats Table

CREATE TABLE session_heartbeats (
    id BIGSERIAL PRIMARY KEY,
    session_id UUID REFERENCES trading_sessions(id) ON DELETE CASCADE,
    instance_identifier TEXT REFERENCES instances(instance_identifier),  -- For monitoring health per instance
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cpu_usage_percent DECIMAL,
    memory_usage_mb INTEGER,
    disk_usage_percent DECIMAL,
    queue_size INTEGER,
    active_strategies_count INTEGER,
    pending_orders_count INTEGER,
    positions_count INTEGER,
    broker_connection_status TEXT,
    market_data_lag_seconds INTEGER,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for session_heartbeats
CREATE INDEX idx_heartbeats_session ON session_heartbeats(session_id);
CREATE INDEX idx_heartbeats_instance ON session_heartbeats(instance_identifier, timestamp);
CREATE INDEX idx_heartbeats_timestamp ON session_heartbeats(timestamp);

-- ==== VIEWS ====

-- Strategy Session Configs View (for dashboard)
CREATE VIEW strategy_session_configs AS
SELECT 
    -- Trading session configuration
    ts.id as session_id,
    ts.instance_identifier,
    ts.branch_name,
    ts.broker_name,
    ts.session_start,
    ts.session_end,
    ts.status,
    -- Strategy configuration
    sc.strategy_id,
    sc.strategy_type,
    sc.symbols,
    sc.parameters->>'z_entry_threshold' as entry_threshold, -- Note that ->> is safe
    sc.parameters->>'z_exit_threshold' as exit_threshold,
    sc.parameters->>'lookback_window' as lookback_window,
    sc.parameters->>'z_stop_loss' as z_stop_loss,
    sc.parameters->>'max_holding_periods' as max_holding_periods,
    sc.position_size,
    sc.initial_capital,
    sc.market_data_broker,
    sc.data_feed,
    sc.market_data_mode,
    sc.market_data_timeframe,
    sc.execution_broker
FROM trading_sessions ts
JOIN strategy_configs sc ON ts.id = sc.session_id;

-- Removed critical_alerts view - alert_sent functionality deprecated

-- Session Health Status View
CREATE VIEW session_health_status AS
SELECT 
    ts.id,
    ts.branch_name,
    ts.instance_identifier,
    ts.status,
    ts.session_start,
    ts.trade_count,
    h.timestamp as last_heartbeat,
    h.broker_connection_status,
    h.active_strategies_count,
    h.pending_orders_count,
    CASE 
        WHEN ts.status = 'running' AND (h.timestamp IS NULL OR h.timestamp < NOW() - INTERVAL '5 minutes') THEN 'STALE'
        WHEN ts.status = 'running' AND h.broker_connection_status != 'connected' THEN 'DISCONNECTED'
        WHEN ts.status = 'running' THEN 'HEALTHY'
        ELSE ts.status
    END as health_status
FROM trading_sessions ts
LEFT JOIN LATERAL (
    SELECT * FROM session_heartbeats 
    WHERE session_id = ts.id 
    ORDER BY timestamp DESC 
    LIMIT 1
) h ON true
WHERE ts.is_active = true;

-- ==== ROW LEVEL SECURITY (RLS) ====
-- For now, allow public access to make it easier to read from it
-- Later we can add user authentication and restrict access

-- Enable RLS on all tables
ALTER TABLE instances ENABLE ROW LEVEL SECURITY;
ALTER TABLE trading_sessions ENABLE ROW LEVEL SECURITY;
ALTER TABLE trades ENABLE ROW LEVEL SECURITY;
ALTER TABLE indicators ENABLE ROW LEVEL SECURITY;
ALTER TABLE equity ENABLE ROW LEVEL SECURITY;
ALTER TABLE missed_signals ENABLE ROW LEVEL SECURITY;
ALTER TABLE strategy_configs ENABLE ROW LEVEL SECURITY;
ALTER TABLE engine_errors ENABLE ROW LEVEL SECURITY;
ALTER TABLE session_heartbeats ENABLE ROW LEVEL SECURITY;
-- Create policies for public read access (for now)
CREATE POLICY "Public read access" ON instances FOR SELECT USING (true);
CREATE POLICY "Public read access" ON trading_sessions FOR SELECT USING (true);
CREATE POLICY "Public read access" ON trades FOR SELECT USING (true);
CREATE POLICY "Public read access" ON indicators FOR SELECT USING (true);
CREATE POLICY "Public read access" ON equity FOR SELECT USING (true);
CREATE POLICY "Public read access" ON missed_signals FOR SELECT USING (true);
CREATE POLICY "Public read access" ON strategy_configs FOR SELECT USING (true);
CREATE POLICY "Public read access" ON engine_errors FOR SELECT USING (true);
CREATE POLICY "Public read access" ON session_heartbeats FOR SELECT USING (true);
-- Allow insert access for the engine
CREATE POLICY "Engine insert access" ON instances FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON trading_sessions FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON trades FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON indicators FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON equity FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON missed_signals FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON strategy_configs FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON engine_errors FOR INSERT WITH CHECK (true);
CREATE POLICY "Engine insert access" ON session_heartbeats FOR INSERT WITH CHECK (true);
-- Allow update access for session status updates
CREATE POLICY "Engine update access" ON instances FOR UPDATE USING (true);
CREATE POLICY "Engine update access" ON trading_sessions FOR UPDATE USING (true);
CREATE POLICY "Engine update access" ON engine_errors FOR UPDATE USING (true);

-- ===== REALTIME SUBSCRIPTIONS =====

-- Enable realtime for critical tables 
ALTER PUBLICATION supabase_realtime ADD TABLE trades;
ALTER PUBLICATION supabase_realtime ADD TABLE engine_errors;
ALTER PUBLICATION supabase_realtime ADD TABLE trading_sessions;
-- Enable realtime for tables used by dashboard
ALTER PUBLICATION supabase_realtime ADD TABLE equity;
-- Note: processed_equity is a view, so we enable realtime on the underlying table
-- ALTER PUBLICATION supabase_realtime ADD TABLE processed_equity_minute;  -- This will be added after views.sql is run
ALTER PUBLICATION supabase_realtime ADD TABLE indicators;
ALTER PUBLICATION supabase_realtime ADD TABLE missed_signals;

-- Add comments for documentation
COMMENT ON TABLE trading_sessions IS 'Tracks each engine run/deployment session';
COMMENT ON TABLE trades IS 'All trade executions with full context';
COMMENT ON TABLE indicators IS 'Strategy indicators and signals over time';
COMMENT ON TABLE equity IS 'Portfolio equity tracking per strategy';
COMMENT ON TABLE missed_signals IS 'Missed trading opportunities for analysis';
COMMENT ON TABLE strategy_configs IS 'Configuration snapshots per session';
COMMENT ON TABLE engine_errors IS 'Error tracking and alerting system';
COMMENT ON TABLE session_heartbeats IS 'Health monitoring for running sessions';