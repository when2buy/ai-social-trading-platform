# Instance vs Session Architecture Design

## Problem Statement

Our current data model uses `session_id` as the primary identifier linking trades, equity, and metrics. However, this doesn't reflect how the trading engine actually operates:

1. **State Persistence**: The `performance_tracker.json` maintains cumulative state (positions, realized PnL) across engine restarts within the same branch/deployment
2. **User Perspective**: Users care about overall strategy performance, not individual engine runs
3. **Operational Needs**: We need to track why restarts happen and their impact, but this shouldn't fragment trading analysis

## Proposed Architecture

### Two-Level Hierarchy

#### Level 1: `instance_id` (Primary Trading Identifier)
- **Definition**: Represents the complete lifecycle of a trading strategy deployment
- **Examples**: "greedy", "conservative", "iex-test", "sip-prod"
- **Scope**: Spans across ALL engine restarts, bug fixes, overnight stops, code updates
- **State**: Maps to the cumulative state in `performance_tracker.json`
- **User Value**: This is what users select to analyze trading performance

#### Level 2: `session_id` (Operational Metadata)  
- **Definition**: Represents a single continuous engine run (start → stop)
- **Purpose**: Operational debugging, stability tracking, change impact analysis
- **Relationship**: Many sessions belong to one instance over time
- **Context**: Should include `restart_reason` to explain why new session started

### Key Insight

**Trading continuity happens at the `instance_id` level, not `session_id` level.**

When we restart the engine for bug fixes or overnight stops, we're not starting a "new trading session" - we're continuing the same instance with accumulated state. The `session_id` just tracks operational events within that instance's lifetime.

## Implementation Changes

### 1. Database Schema Updates

```sql
-- Update trading_sessions table
ALTER TABLE trading_sessions 
ADD COLUMN restart_reason TEXT; -- 'bug_fix', 'overnight_stop', 'code_update', 'config_change', 'crash', 'manual_stop'

-- Consider adding instance lifecycle tracking
CREATE TABLE instance_lifecycles (
    instance_id TEXT PRIMARY KEY,
    first_session_id UUID REFERENCES trading_sessions(id),
    latest_session_id UUID REFERENCES trading_sessions(id),
    created_at TIMESTAMPTZ,
    last_active TIMESTAMPTZ,
    total_sessions INTEGER,
    state_reset_count INTEGER DEFAULT 0  -- Times performance_tracker.json was cleared
);
```

### 2. Materialized Views Restructure

Current approach (session-based):
```sql
CREATE MATERIALIZED VIEW trades_agg_mv AS
SELECT ... FROM trades
GROUP BY session_id, strategy_id, broker_order_id;
```

Proposed approach (instance-based with session detail):
```sql
CREATE MATERIALIZED VIEW trades_agg_mv AS
SELECT 
    instance_id,  -- Primary grouping
    session_id,   -- Kept for operational analysis
    strategy_id,
    ...
FROM trades t
JOIN trading_sessions ts ON t.session_id = ts.id
GROUP BY instance_id, session_id, strategy_id, broker_order_id;
```

### 3. Data Loading Strategy

```python
class DataManager:
    def load_all_data(self, instance_id: str = None, ...):
        """
        Load data for an entire instance (across all its sessions)
        This gives continuous trading performance view
        """
        
    def load_session_data(self, session_id: str):
        """
        Load data for specific session (for debugging/comparison)
        This gives operational insight into a specific run
        """
        
    def compare_sessions(self, instance_id: str, before_session: str, after_session: str):
        """
        Compare performance before/after a change
        Useful for validating bug fixes or updates
        """
```

## Benefits

### For Trading Analysis
- **Continuous Performance**: Analyze strategy performance without artificial session boundaries
- **Accurate PnL**: Accumulated realized PnL preserved across restarts
- **True Position Tracking**: Positions correctly maintained through instance lifetime

### For Operational Analysis  
- **Change Impact**: Compare metrics before/after updates using session boundaries
- **Stability Metrics**: Track restart frequency, reasons, and duration per instance
- **Debugging**: Pinpoint which session/code version had issues

### For Dashboard UX
- **Simple Selection**: Users select instance ("greedy") not individual sessions
- **Historical Comparison**: Easy to compare same instance across time periods
- **Operational Transparency**: Can drill down to session-level when needed

## Migration Path

1. **Phase 1**: Add `restart_reason` to trading_sessions table
2. **Phase 2**: Update materialized views to include instance_id 
3. **Phase 3**: Modify DataManager to support instance-based loading
4. **Phase 4**: Update dashboard to use instance as primary selector
5. **Phase 5**: Add operational analytics for session-level insights

## Example Use Cases

### Trading Performance (Instance-Level)
"Show me the complete performance of the 'greedy' instance over the last month"
- Loads ALL sessions for that instance
- Continuous equity curve despite restarts
- Accumulated PnL matches performance_tracker.json

### Operational Analysis (Session-Level)
"Did the slippage calculation fix improve performance?"
- Compare session before fix vs session after fix
- Both sessions part of same instance
- Clear attribution of performance change

### Debugging (Session-Specific)
"Why did we have negative PnL on Tuesday afternoon?"
- Drill down to specific session_id
- Check restart_reason for context
- Analyze logs for that exact run

## Conclusion

By elevating `instance_id` as the primary identifier for trading continuity and relegating `session_id` to operational metadata, we align our data model with how the trading engine actually operates. This provides both the continuous performance analysis users need and the operational insights required for system improvement.