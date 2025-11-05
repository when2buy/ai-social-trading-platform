# PAW Trading System - Paper Trading v1

**Principal Author:** Enrico (@SonicFlash703)  
**Branch:** `prod-pt-v1`  
**Instance ID:** `prod-pt-v1`  
**Mode:** Paper Trading  
**EOD Position Closure:** Disabled (Overnight Positions Allowed)

## Overview

This branch contains **Paper Trading Instance v1** - an advanced paper trading environment running optimized algorithmic trading strategies with performance-driven configurations. This instance features refined strategy parameters based on backtesting results and allows overnight positions for enhanced return potential.

## Purpose

Paper Trading v1 serves as the advanced validation environment:
- **Optimized Strategy Testing**: Deploy strategies with performance-tuned parameters
- **Overnight Position Analysis**: Test strategies that hold positions across market sessions
- **High-Performance Validation**: Validate strategies with exceptional backtested Sharpe ratios
- **Pre-Live Deployment**: Final validation before real trading deployment
- **Strategy Refinement**: A/B test optimized parameters against baseline configurations

## Key Differences from PT-v0

### Configuration Differences
- **EOD Position Closure**: **DISABLED** - allows overnight position holding
- **Market Open Avoidance**: **DISABLED** - can trade immediately at market open
- **Strategy Selection**: **Performance-optimized** strategies with proven track records
- **Parameter Tuning**: **Backtesting-driven** parameters for maximum Sharpe ratios

### Strategic Focus
- **Quality over Quantity**: 7 high-performing strategies vs. 14 in PT-v0
- **Performance-Driven**: All strategies selected based on backtested Sharpe ratios >1.0
- **Parameter Precision**: Fine-tuned entry/exit thresholds for optimal risk-adjusted returns

## Trading Configuration

### Active Strategies
The instance runs a **StrategyWrapper** containing performance-optimized strategies:

#### 1. ZScore Single Symbol Strategies (3 strategies)

**SPY Strategy (Sharpe: 1.084, Historical P&L: $705)**
- **Symbol**: SPY (SPDR S&P 500 ETF)
- **Parameters**:
  - Lookback Window: 40 periods
  - Entry Threshold: Z-score ≥ 3.0 (higher threshold for quality signals)
  - Exit Threshold: Z-score ≤ 0.3
- **Capital**: $10,000

**PYPL Strategy (Sharpe: 0.881, Historical P&L: $146.6)**
- **Symbol**: PYPL (PayPal Holdings)
- **Parameters**:
  - Lookback Window: 40 periods
  - Entry Threshold: Z-score ≥ 3.0
  - Exit Threshold: Z-score ≤ 0.3
- **Capital**: $10,000

**QQQ Strategy (Sharpe: 0.505, Historical P&L: $812.25)**
- **Symbol**: QQQ (Invesco QQQ ETF)
- **Parameters**:
  - Lookback Window: 30 periods
  - Entry Threshold: Z-score ≥ 2.5
  - Exit Threshold: Z-score ≤ 0.5
- **Capital**: $10,000

#### 2. ZScore Pair Strategies (3 pairs)

**SNAP/PLTR Pair (Sharpe: 6.397, Historical P&L: $877.2)**
- **Symbols**: SNAP (Snapchat) / PLTR (Palantir)
- **Parameters**:
  - Lookback Window: 300 periods (25 hours of trading)
  - Entry Threshold: Z-score ≥ 2.8
  - Exit Threshold: Z-score ≤ 0.05 (very tight exit for quick profits)
- **Capital**: $10,000

**BAC/WFC Pair (Sharpe: 5.717, Historical P&L: $537)**
- **Symbols**: BAC (Bank of America) / WFC (Wells Fargo)
- **Parameters**:
  - Lookback Window: 300 periods
  - Entry Threshold: Z-score ≥ 2.8
  - Exit Threshold: Z-score ≤ 0.05
- **Capital**: $10,000

**AMZN/WMT Pair (Sharpe: 1.663, Historical P&L: $1,465.47)**
- **Symbols**: AMZN (Amazon) / WMT (Walmart)
- **Parameters**:
  - Lookback Window: 200 periods
  - Entry Threshold: Z-score ≥ 2.2
  - Exit Threshold: Z-score ≤ 0.12
- **Capital**: $10,000

#### 3. Dynamic Hedge Pair Strategy (1 pair)

**AAPL/MSFT Pair (Sharpe: 1.922, Historical P&L: $7,552.5)**
- **Symbols**: AAPL (Apple) / MSFT (Microsoft)
- **Strategy Type**: Dynamic hedging with stop-loss and time controls
- **Parameters**:
  - Lookback Window: 50 periods
  - Entry Threshold: Z-score ≥ 2.0
  - Exit Threshold: Z-score ≤ 0.25
  - Stop Loss: 3.0σ (tighter than PT-v0)
  - Max Holding Period: 90 minutes (shorter than PT-v0)
- **Capital**: $10,000

### Portfolio Summary
- **Total Strategies**: 7 high-performance strategies
- **Total Virtual Capital**: $70,000 allocated across strategies
- **Average Historical Sharpe**: >2.0 (significantly above PT-v0)
- **Strategy Selection Criteria**: All strategies have proven backtested performance
- **Overnight Risk**: Enabled for enhanced return potential

## Key Features

### Performance-Optimized Configuration
- **Backtesting-Driven**: All parameters based on historical performance optimization
- **High Sharpe Focus**: Minimum Sharpe ratio threshold of 1.0 for inclusion
- **Overnight Positions**: Enabled to capture gap moves and extended trends
- **Market Open Trading**: No restrictions on opening market trading for momentum capture

### Advanced Risk Management
- **Selective Strategy Deployment**: Only highest-performing strategies from backtesting
- **Optimized Parameters**: Fine-tuned entry/exit thresholds for each strategy
- **Position Sizing**: Consistent $10K allocation for fair performance comparison
- **Stop Loss Integration**: Dynamic hedge strategies include protective stops

### Enhanced Return Potential
- **Overnight Holdings**: Capture gap moves and after-hours developments
- **Tight Exit Thresholds**: Quick profit-taking on pair strategies (0.05-0.12 Z-score exits)
- **Concentrated Positions**: Focus on proven performers rather than diversification
- **Professional Data**: Alpaca SIP feed for institutional-quality execution

## Architecture

### Tech Stack
- **Core Engine**: Full PAW trading engine with event-driven architecture
- **Market Data**: Redis DataHub client with centralized data distribution
- **Execution**: Alpaca Paper Trading API with realistic fill simulation
- **Database**: Supabase for performance tracking and analysis
- **Monitoring**: Real-time dashboard integration with performance metrics

### Strategy Selection Methodology
1. **Historical Backtesting**: Evaluate 12-month historical performance
2. **Sharpe Ratio Filtering**: Select strategies with Sharpe >1.0
3. **Parameter Optimization**: Fine-tune for maximum risk-adjusted returns
4. **Validation Testing**: Confirm performance in out-of-sample periods

## Configuration

### Environment Variables (`.env`)
```bash
# Supabase Database
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_KEY=your-anon-key

# Email Alerts
SMTP_USER=your-email@gmail.com
SMTP_PASS=your-app-password
ALERT_EMAIL=alerts@yourdomain.com

# Instance Identification
PAW_INSTANCE_ID=prod-pt-v1
```

### Engine Configuration (`config/engine.yaml`)
```yaml
instance_identifier: 'prod-pt-v1'
eod_close_positions: False       # DISABLED - allow overnight positions
eod_close_buffer_minutes: 11     
default_broker: 'alpaca'
reporting_timezone: 'US/Eastern'

strategies:
  strategy_wrapper:
    enabled: true
    class: StrategyWrapper
```

### Broker Configuration (`config/brokers.yaml`)
```yaml
alpaca:
  api_key: PK7G9JU824A23F81J6HL
  secret_key: [REDACTED]
  paper: true                    # Paper trading mode
  commission_rate: 0.0           # No commissions
  redis_host: "localhost"
  redis_port: 6379
```

### Strategy Configuration Highlights
```yaml
# Example: High-performing SNAP/PLTR pair
avoid_market_open: False         # No market open restrictions
parameters:
  lookback_window: 300          # Extended lookback for stability
  z_entry_threshold: 2.8        # Higher threshold for quality signals  
  z_exit_threshold: 0.05        # Very tight exit for quick profits
```

## Deployment

### Production Environment
- **Platform**: DigitalOcean server (167.71.209.243)
- **Service Management**: systemd with tmux session management
- **Data Source**: Connects to `prod-datahub_manager` for real-time market data
- **Monitoring**: Integrated with `prod-dashboard_manager` for performance oversight

### Running the Instance
```bash
# Start optimized paper trading instance
python scripts/run_paper_trading.py

# Monitor performance metrics
# Dashboard: http://167.71.209.243:8050/ (filter: 'prod-pt-v1')

# Run system tests
python run_redis_tests.py
```

## Performance Expectations

### Historical Performance (Backtested)
- **SNAP/PLTR**: Sharpe 6.397, $877.2 profit
- **BAC/WFC**: Sharpe 5.717, $537.0 profit  
- **AAPL/MSFT**: Sharpe 1.922, $7,552.5 profit
- **AMZN/WMT**: Sharpe 1.663, $1,465.47 profit
- **SPY**: Sharpe 1.084, $705.0 profit

### Risk Profile
- **Overnight Risk**: Accepted for enhanced return potential
- **Concentrated Exposure**: 7 strategies vs. 14 in PT-v0
- **Quality Focus**: All strategies pre-validated with strong performance
- **Position Limits**: $10K max per strategy prevents over-concentration

## Strategy Performance Analysis

### Top Performers
1. **SNAP/PLTR Pair**: Exceptional 6.4 Sharpe ratio with tech correlation arbitrage
2. **BAC/WFC Pair**: Strong 5.7 Sharpe on financial sector pair trading
3. **AAPL/MSFT Dynamic Hedge**: Consistent performer with $7.5K historical profits

### Optimization Techniques
- **Lookback Calibration**: Window sizes optimized per strategy (30-300 periods)
- **Threshold Tuning**: Entry/exit levels calibrated for maximum Sharpe
- **Exit Precision**: Ultra-tight exits (0.05) for high-frequency pair strategies
- **Risk Controls**: Tailored stop-losses and holding periods per strategy type

## Monitoring & Validation

### Performance Tracking
- **Real-time P&L**: Track live performance vs. backtested expectations
- **Sharpe Monitoring**: Continuous risk-adjusted return calculation
- **Drawdown Analysis**: Monitor maximum peak-to-trough declines
- **Trade Frequency**: Validate expected trade velocity per strategy

### Validation Metrics
- **Out-of-Sample Performance**: Compare live results to backtested projections
- **Risk-Adjusted Returns**: Maintain target Sharpe ratios above 1.0
- **Strategy Correlation**: Monitor correlation between strategies for diversification
- **Overnight Performance**: Analyze gap risk and overnight return contributions

## Support & Contact

- **Primary Contact**: Enrico (@SonicFlash703)
- **Live Monitoring**: http://167.71.209.243:8050/
- **Instance Filter**: 'prod-pt-v1' in dashboard
- **Documentation**: See `/docs` folder for detailed procedures

**Note**: This is an advanced paper trading environment with performance-optimized strategies. While no real capital is at risk, it operates with validated high-performance parameters and overnight position risk for realistic live trading simulation.