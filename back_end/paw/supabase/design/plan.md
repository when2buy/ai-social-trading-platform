# PAW Engine Supabase Integration Plan

## Overview

This document outlines the comprehensive plan to integrate Supabase with PAW Engine for unified multi-account strategy comparison, real-time monitoring, and performance analytics.

Data Feed Configuration

instance -> wrapper -> engine -> default

## Goals

1. **Unified Data Repository**: Consolidate trades, indicators, equity curves from multiple accounts/configurations
2. **Strategy Comparison**: Compare performance across different:
   - Data feeds (IEX vs SIP)
   - Position sizing (greedy vs conservative)  
   - Risk parameters (stop loss variants)
   - Alpaca accounts (different API keys)
   - Deployment branches (testing features)
3. **Real-time Monitoring**: WebSocket-based dashboard updates and error alerting
4. **Multi-instance Coordination**: Track multiple engine instances simultaneously
5. **Historical Analysis**: Query and analyze performance across time periods and configurations

## Implementation Plan

1. ~~Database setup~~
- ~~Table schema and indices~~
- ~~RLS policies on tables~~
- ~~Configure realtime subscriptons for relevant tables~~
- ~~Client wrapper for supabase-py~~
  - ~~Decided on using async retry with exponential backoff for inserts~~
2. ~~Migrate already existing logs~~
- ~~Create a script to migrate already existing data~~
3. ~~Modify engine to track sessions and dual-write to both logs and supabase (maybe we just write to supabase if possible)~~
- ~~Session creation on start up~~
- ~~Implement session heartbeat updates~~
- ~~Add graceful session closure on shutdown~~
- ~~Add configuration snapshot capture at session start~~
-~~Integrate error logging with Supabase~~
  - ~~Set up email alerts for critical errors (WebSocket connection limits, broker disconnections, ValueError/TypeError exceptions, Memory/Disk Space issues)~~
- ~~Dual-write trades from manager.py~~
- ~~Dual-write missed signals from manager.py~~
- ~~Dual-write equity from performance.py~~
- ~~Dual-write indicators from strategies~~
- ~~Add logging fallback capability (meaning we can also just log to supabase if we want)~~
  - ~~Hmm logic seems twisted rn because actually if we want fallback to always kick in on failure we should have supadb write first THEN log write~~
4. Dashboard integration
- Update DataManager to read from Supabase instead of CSV files
- Replace 10-second polling with Supabase realtime subscriptions
- Add session/account selection dropdown
5. Engine startup confirmation system, as in Enhanced Startup Confirmation Display section

## Database Schema

Read supabase/schema.sql

## Configuration Changes

### Environment Variables
```bash
# Supabase connection
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_KEY=your-anon-key

# Email alerts (optional)
SMTP_USER=your-email@gmail.com  
SMTP_PASS=your-app-password
ALERT_EMAIL=alerts@yourdomain.com

# Instance identification (optional, overrides config)
PAW_INSTANCE_ID=live-trading
```

## Data Retention & Management

### Retention Policies
- **Active Sessions**: Keep indefinitely
- **Heartbeats**: 30 days (for system health trending)
- **Error Logs**: 90 days (for debugging patterns)
- **Backtest Results**: Archive after 1 year (separate from paper/live)

### Performance Optimization
- **Partitioning**: Partition trades and indicators tables by month
- **Indexes**: Optimize for common dashboard queries
- **Archival**: Move old backtest data to separate archive tables
- **Caching**: Use materialized views for complex aggregations

### Backup Strategy
- **Supabase**: Daily automated backups (built-in)
- **Local Files**: Continue CSV/JSON files as secondary backup
- **Cloud Storage**: Weekly exports to S3/Google Cloud for long-term storage

## Security & Access Control

### Row Level Security (RLS)
```sql
-- Example: Users can only see their own sessions
CREATE POLICY "Users can view own sessions" ON trading_sessions
    FOR SELECT USING (auth.uid() = user_id);

-- Public read access for dashboard (if desired)  
CREATE POLICY "Public read trades" ON trades
    FOR SELECT USING (true);
```

### API Key Management
- Store full Alpaca API keys in Supabase for identification
- Secret keys remain local only
- Use environment variables for Supabase credentials
- Consider API key rotation procedures

## Questions & Decisions Needed

### Immediate Setup Questions
1. **Supabase Project Details**: What's your Supabase project URL and keys?
2. **Email Configuration**: Gmail account for alerts, or should we set up dedicated SMTP?
3. **Instance Naming**: Prefer environment variables or config file for instance_identifier?

### Implementation Priority
1. **Most Valuable First**: Which phase would provide most immediate value?
   - Historical data analysis (Phase 1)?
   - Real-time monitoring (Phase 2)?
   - Dashboard improvements (Phase 3)?
2. **Parallel Development**: Any components we can build simultaneously?
3. **Testing Timeline**: Comprehensive testing per phase vs. iterative integration?

### Technical Decisions
1. **Session Granularity**: One session per day of historical data, or try to detect natural breaks?
2. **Configuration Versioning**: How to handle config changes mid-session?
3. **Alert Sensitivity**: What constitutes CRITICAL vs ERROR vs WARNING levels?
4. **Performance vs. Features**: Should we prioritize query performance or rich analytics features?

### Data Migration Strategy  
1. **Historical Sessions**: How to group existing data into meaningful sessions?
2. **Missing Metadata**: How to handle gaps in historical configuration data?
3. **Validation Thresholds**: What level of data inconsistency is acceptable during migration?
