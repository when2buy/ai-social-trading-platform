"""
Run this script to start the PAW live trading engine
@author: Enrico

NOTE: THIS TRADES REAL $$$
"""

import sys
import logging
import signal
import time
import datetime as dt
import argparse
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
import pytz
import threading
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from paw.core.engine import PAWEngine
from paw.core.exceptions import BrokerConnectionError
from paw.utils.env_path import CONFIG_PATH, ENGINE_LOG_PATH, ERRORS_LOG_PATH, log_namer
from paw.utils.config_loader import load_config
from paw.supabase.supabase_log_handler import SupabaseLogHandler
from paw.supabase.session_manager import create_session_data, create_strategy_configs_data
from paw.supabase.client import SupabaseClient
import redis

def setup_logging():
    """Sets up logging with daily rotation for overnight trading"""
    # Only have httpx (which is invoked with supabase) log warnings and errors
    logging.getLogger('httpx').setLevel(logging.WARNING)
    # Create formatter
    formatter = logging.Formatter(
        '%(asctime)s | %(name)s | %(levelname)s | %(message)s'
    )
    # Daily rotating file handler for trading logs
    filename = ENGINE_LOG_PATH / "live" / "paw_engine.log"
    # Create file if it doesn't exist
    filename.parent.mkdir(parents=True, exist_ok=True)
    if not filename.exists():
        filename.touch(exist_ok=True)
    file_handler = TimedRotatingFileHandler(
        filename=filename,
        when='midnight',
        interval=1,
        backupCount=30,  # Keep 30 days of logs
        encoding='utf-8',
        atTime=dt.time(5, 15, 0)
    ) # rotate at 5:15 AM local time, after market closes (one hour buffer for daylight savings time)
    file_handler.namer = log_namer
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.INFO)
    # Daily rotating file handler for error logs
    filename = ERRORS_LOG_PATH / "live" / "paw_engine_errors.log"
    # Create file if it doesn't exist
    filename.parent.mkdir(parents=True, exist_ok=True)
    if not filename.exists():
        filename.touch(exist_ok=True)
    error_handler = TimedRotatingFileHandler(
        filename=filename,
        when='midnight',
        interval=1,
        backupCount=30,
        encoding='utf-8',
        atTime=dt.time(5, 15, 0)
    ) # rotate at 5:15 AM local time, after market closes (one hour buffer for daylight savings time)
    error_handler.namer = log_namer
    error_handler.setFormatter(formatter)
    error_handler.setLevel(logging.WARNING)
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    console_handler.setLevel(logging.INFO)
    # Setup root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(file_handler)
    root_logger.addHandler(error_handler)
    root_logger.addHandler(console_handler)
    # Add Supabase error logging handler to PAW parent logger
    # This will be initialized with session details after engine starts
    paw_logger = logging.getLogger('paw')
    supabase_handler = SupabaseLogHandler()
    paw_logger.addHandler(supabase_handler)
    return logging.getLogger(__name__)

logger = setup_logging()

def test_redis_connection(host='localhost', port=6379):
    """Test Redis connection"""
    try:
        r = redis.Redis(host=host, port=port, socket_connect_timeout=2)
        r.ping()
        return True
    except Exception:
        return False

# Global engine reference for signal handler
engine = None
shutdown_event = threading.Event()

def signal_handler(signum, frame):
    """Handle shutdown signals"""
    global engine, shutdown_event
    logger.info(f"Received signal {signum}")
    shutdown_event.set() # interrupts any waits
    if engine:
        engine.shutdown()

def confirm_session(args=None) -> dict:
    """Confirms session details. If confirmed, return engine config; if not, sysexit"""
    # Initialize warnings
    warnings = []
    # Load configs
    config = {}
    config['broker'] = load_config(CONFIG_PATH / "brokers.yaml")
    config['engine'] = load_config(CONFIG_PATH / "engine.yaml")
    config['supabase'] = load_config(CONFIG_PATH / "supabase.yaml")
    enabled_strategies = {name for name, info in config['engine']['strategies'].items() if info['enabled']}
    strategies_dir = CONFIG_PATH / 'strategies'
    config['strategies'] = {}
    for strategy_file in strategies_dir.glob('*.yaml'):
        strategy_name = strategy_file.stem
        if strategy_name in enabled_strategies:
            config['strategies'][strategy_name] = load_config(strategy_file)
    session_data = create_session_data(
        all_configs=config,
        project_root=CONFIG_PATH.parent,
        mode='live'
    )
    strategy_configs = create_strategy_configs_data(all_configs=config)
    # Query Supabase for additional data
    supabase_client = SupabaseClient(config_path=CONFIG_PATH)
    last_session = None
    if supabase_client.is_enabled() and supabase_client.is_connected():
        try:
            # Get last session for this instance
            instance_id = session_data['instance_identifier']
            last_session = supabase_client.get_latest_session(instance_id)
        except Exception as e:
            logger.warning(f"Failed to query Supabase data: {e}")
    # Start display
    print("\n" + "="*90)
    print("PAW ENGINE STARTUP CONFIRMATION")
    print("="*90 + "\n")
    # System configuration
    print("System configuration:")
    print(f"   Git branch: {session_data['branch_name']}")
    print(f"   Instance ID: {session_data['instance_identifier']}")
    print(f"   Deployment mode: {session_data['deployment_mode']}")
    print(f"   Server: {session_data['server_hostname']}")
    # Broker configurations
    print("Broker configuration:")
    execution_brokers = set()
    market_data_brokers = set()
    data_feeds = set()
    for strategy_config in strategy_configs:
        execution_brokers.add(strategy_config['execution_broker'])
        market_data_brokers.add(strategy_config['market_data_broker'])
        data_feeds.add(strategy_config['data_feed'])
    print(f"   Execution broker(s): {', '.join(execution_brokers)}")
    print(f"   Market data broker(s): {', '.join(market_data_brokers)}")
    print(f"   Data feed(s): {', '.join(data_feeds)}")
    print(f"   Broker account id: {session_data['broker_account_id']}")
    print(f"   Broker api key: {session_data['broker_api_key']}")
    # Redis configuration
    print("Redis configuration:")
    if 'alpaca' in execution_brokers or 'alpaca' in market_data_brokers:
        alpaca_config = config['broker']['alpaca']
        redis_host = alpaca_config['redis_host']
        redis_port = alpaca_config['redis_port']
        print(f"   Redis host: {redis_host}")
        print(f"   Redis port: {redis_port}")
        print(f"   Redis status: {'Connected' if test_redis_connection(redis_host, redis_port) else 'Disconnected'}")
    else:
        print("   Redis not configured (no Alpaca broker)")
    # Account details
    print("Account details:")
    print(f"   Portfolio value: {session_data['initial_portfolio_value']}")
    print(f"   Cash: {session_data['initial_cash']}")
    print(f"   Buying power: {session_data['initial_buying_power']}")
    print(f"   Account currency: {session_data['account_currency']}")
    print(f"   Account type: {session_data['account_type']}")
    print(f"   Pattern day trader: {session_data['pattern_day_trader']}")
    # Database configuration
    print("Database configuration")
    print(f"   Supabase: {config['supabase']['enabled']}")
    print(f"   Local csv: True ({'Fallback' if config['supabase']['enabled'] else "Main"})")
    if config['supabase']['enabled']:
        print(f"   Analytics batch size: {config['supabase']['analytics_batch_size']}")
        print(f"   Critical queue size: {config['supabase']['critical_queue_size']}")
        print(f"   Analytics queue size: {config['supabase']['analytics_queue_size']}")
        print(f"   Error alerts: {config['supabase']['alerts']['enabled']}")
        print(f"   Alert recipient: {os.getenv("SMTP_USER")}")
    # Active strategies
    print(f"Active strategies ({len(strategy_configs)} strategy instances):")
    for i, strategy_config in enumerate(strategy_configs, 1):
        symbols_str = "+".join(strategy_config['symbols'])
        size = strategy_config['position_size']
        strategy_type = strategy_config['strategy_type']
        strategy_id = strategy_config['strategy_id']
        execution_broker = strategy_config['execution_broker']
        market_data_broker = strategy_config['market_data_broker']
        data_feed = strategy_config['data_feed']
        market_data_mode = strategy_config['market_data_mode']
        market_data_timeframe = strategy_config['market_data_timeframe']
        initial_capital = strategy_config['initial_capital']
        print(f"   {i}. {strategy_type} ({symbols_str})")
        print(f"      Parameters: {strategy_config['parameters']}")
        print(f"      Position size: {size}")
        print(f"      Execution broker: {execution_broker}")
        print(f"      Market data broker: {market_data_broker}")
        print(f"      Data feed: {data_feed}")
        print(f"      Market data mode: {market_data_mode}")
        print(f"      Market data timeframe: {market_data_timeframe}")
        print(f"      Initial capital: ${initial_capital:,.2f}")
    # Position sizing is now percentage-based, no capital requirements calculation needed
    cash = float(session_data['initial_cash'])
    buying_power = float(session_data['initial_buying_power'])
    print(f"Account summary:")
    print(f"   Available cash: ${cash:,.0f}")
    print(f"   Available buying power: ${buying_power:,.0f}")
    # Capital adequacy assessment removed - using percentage-based position sizing    if total_capital_required > cash:
        if total_capital_required > buying_power:
            shortfall = total_capital_required - buying_power
            print(f"   INSUFFICIENT: Short ${shortfall:,.0f}")
            warnings.append(f"Insufficient capital. Short ${shortfall:,.0f}")
        else:
            shortfall = total_capital_required - cash
            print(f"   SUFFICIENT (BUT REQUIRES BORROWING): Must borrow ${shortfall:,.0f}")
            warnings.append(f"Sufficient capital, but requires borrowing ${shortfall:,.0f}")
    else:
        buffer = buying_power - total_capital_required
        print(f"   SUFFICIENT: ${buffer:,.0f} buffer")
    if skipped_strategies:
        print(f"   Note: {len(skipped_strategies)} {'strategies' if len(skipped_strategies) > 1 else 'strategy'} skipped - run engine once to generate state files")
    # Risk Management
    print("Risk Management:")
    eod_close = config['engine']['eod_close_positions']
    eod_buffer = config['engine']['eod_close_buffer_minutes']
    strategy_wrapper_config = config['strategies']['strategy_wrapper']
    avoid_market_open = strategy_wrapper_config['avoid_market_open']
    avoid_minutes = strategy_wrapper_config['avoid_market_open_minutes']
    print(f"   Market open delay: {'ENABLED' if avoid_market_open else 'DISABLED'} ({avoid_minutes} min buffer)")
    print(f"   EOD close: {'ENABLED' if eod_close else 'DISABLED'} ({eod_buffer} min buffer)")
    # Previous sessions
    print("Previous Sessions:")
    if last_session:
        session_start = last_session['session_start']
        session_end = last_session['session_end']
        duration = last_session['session_duration_seconds']
        trade_count = last_session['trade_count']
        status = last_session['status']
        if duration:
            duration_str = f"{duration//3600:.1f}h"
        else:
            duration_str = "Unknown"
        print(f"   Last run: {session_start} - {session_end}")
        print(f"   Duration: {duration_str}, Trades: {trade_count}, Status: {status}")
    else:
        print("   No previous sessions found (or Supabase unavailable)")
    #=== Warnings and validation
    # Check if we are trading a symbol in more than one strategy
    symbols_used = {}
    for strategy_config in strategy_configs:
        for symbol in strategy_config['symbols']:
            if symbol in symbols_used:
                warnings.append(f"Symbol {symbol} is traded by multiple strategies: {symbols_used[symbol]} and {strategy_config['strategy_id']}")
            else:
                symbols_used[symbol] = strategy_config['strategy_id']
    # Check if we are already using this broker account id in another instance
    if supabase_client.is_enabled() and supabase_client.is_connected():
        try:
            current_account_id = session_data['broker_account_id']
            current_instance = session_data['instance_identifier']
            active_sessions = supabase_client.query('trading_sessions', filters={'status': 'running', 'broker_account_id': current_account_id})
            conflicting_instances = [s for s in active_sessions if s['instance_identifier'] != current_instance]
            if conflicting_instances:
                instance_names = [s['instance_identifier'] for s in conflicting_instances]
                warnings.append(f"Other active instances using same broker account: {','.join(instance_names)}")
        except Exception as e:
            logger.warning(f"Could not check for account conflicts: {e}")
    # NOTE: Market data access can be tested separately using tests/test_market_data_access.py
    # Check account restrictions
    equity = session_data['initial_portfolio_value']
    if session_data['pattern_day_trader'] and equity < 25000:
        warnings.append("PDT account with insufficient equity - trading may be restricted")
    # Warn about dangerous branch names for live trading
    branch_name = session_data['branch_name']
    if 'test' in branch_name.lower() or 'dev' in branch_name.lower() or 'wip' in branch_name.lower():
        warnings.append(f"Running live trading on '{branch_name}' branch")
    # Python Compilation Test (only with --safe flag)
    if args and args.safe:
        print("\nPython code compilation test:")
        import py_compile
        import tempfile
        from pathlib import Path
        # Get all modules that would be imported by run_live_trading
        def get_all_connected_modules():
            """Get all Python files that are part of the PAW engine"""
            paw_root = CONFIG_PATH.parent / 'paw'
            connected_files = []
            # Add all .py files in the paw package
            if paw_root.exists():
                connected_files.extend(paw_root.rglob('*.py'))
            # Add this script itself
            connected_files.append(Path(__file__))
            return connected_files
        try:
            all_modules = get_all_connected_modules()
            compile_errors = []
            print(f"   Checking {len(all_modules)} Python files...")
            for py_file in all_modules:
                try:
                    with tempfile.NamedTemporaryFile(suffix='.pyc', delete=True) as tmp:
                        py_compile.compile(str(py_file), cfile=tmp.name, doraise=True)
                except py_compile.PyCompileError as e:
                    rel_path = py_file.relative_to(CONFIG_PATH.parent)
                    compile_errors.append(f"{rel_path}: {e}")
                    print(f"   [BAD] {rel_path}: SYNTAX ERROR")
            if not compile_errors:
                print(f"   [GOOD] All {len(all_modules)} files compile successfully")
            else:
                print(f"   [BAD] {len(compile_errors)} files have syntax errors:")
                for error in compile_errors:
                    print(f"     - {error}")
                warnings.append(f"{len(compile_errors)} Python files have syntax errors")
        except Exception as e:
            print(f"   [BAD] Compilation test failed: {e}")
            warnings.append(f"Python compilation test failed: {e}")
    if warnings:
        print("\nWARNINGS:")
        for warning in warnings:
            print(f"   - {warning}")
    # Final confirmation
    print("\n" + "="*90)
    if args and args.dry_run:
        print("DRY RUN - configuration displayed and verified, exiting without starting engine")
        sys.exit(0)
    if args and args.yes:
        if not warnings:
            print("Auto-confirming due to --yes flag")
            return config['engine']
    if warnings:
        if args and args.yes:
            response = input("Warnings detected, so --yes is overrided. Proceed anyway? [y/N]: ").strip().lower()
        else:
            response = input("Warnings detected. Proceed anyway? [y/N]: ").strip().lower()
    else:
        response = input("Proceed? [y/N]: ").strip().lower()
    if response not in ['y', 'yes']:
        print("Cancelled on start up")
        sys.exit(0)
    return config['engine']

def main(args=None):
    global engine, shutdown_event
    # Confirm session first
    engine_config = confirm_session(args)
    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    timezone = pytz.timezone(engine_config['reporting_timezone'])
    start_time = dt.datetime.now(timezone)
    # Start engine if session has been confirmed
    logger.info("Starting PAW Trading Engine...")
    logger.info("Broker: Alpaca (Live Trading)")
    try:
        # Create engine
        engine = PAWEngine(CONFIG_PATH, 'live')
        # Start engine
        engine.initialize()
        # Check initial market sate
        market_schedule = engine.portfolio.broker.get_market_schedule()
        next_open_time = market_schedule['next_open']
        next_close_time = market_schedule['next_close']
        # Check initial market state
        initial_market_state = engine.portfolio.broker.is_market_open()
        if not initial_market_state:
            logger.info(f"Market is currently closed at startup. Next open: {next_open_time}")
        else:
            logger.info("Market is currently open at startup")
            # Start strategies and subscribe
            for strategy in engine.strategies.values():
                strategy.start()
                logger.info(f"Started strategy: {strategy.strategy_id}")
            engine.subscribe_market_data()
        last_market_state = initial_market_state
        engine.running = True
        # Log initial account state and positions
        account = engine.portfolio.broker.get_account_summary()
        logger.info("Initial account state:")
        logger.info(f"  Portfolio Value: ${account['portfolio_value']:,.2f}")
        logger.info(f"  Cash: ${account['cash']:,.2f}")
        logger.info(f"  Buying Power: ${account['buying_power']:,.2f}")
        positions = engine.portfolio.broker.get_positions()
        logger.info(f"  Initial Positions: {len(positions)}")
        for symbol, pos in positions.items():
            logger.info(f"    {symbol}: {pos['qty']} shares")
        # Log instrutions
        logger.info("Engine initialization complete. Starting trading...")
        logger.info("Running in overnight mode - will trade during market hours")
        logger.info("Press Ctrl+C to stop and export results")
        logger.info("="*80)
        # Market close tracking
        market_close_start = None
        market_close_processed = False
        # Trading loop
        while not shutdown_event.is_set():
            try:
                is_market_open = engine.portfolio.broker.is_market_open()
                now = dt.datetime.now(dt.timezone.utc)
                # Handle market state transitions
                if is_market_open != last_market_state:
                    if is_market_open: # Market just opened
                        engine.on_market_open()
                        # Get fresh market schedule when market opens
                        market_schedule = engine.portfolio.broker.get_market_schedule()
                        next_close_time = market_schedule['next_close']
                        # Reset market close tracking
                        market_close_start = None
                        market_close_processed = False
                    else: # Market just closed at 4:00 PM - start tracking for 4:01 PM bar emission
                        logger.info("Market officially closed at 4:00 PM - waiting for final bar emission at 4:01 PM")
                        market_close_start = now
                        market_close_processed = False
                    last_market_state = is_market_open     
                # Handle delayed market close processing (wait 1 minute after market closes)
                if not is_market_open and market_close_start and not market_close_processed:
                    time_since_close = (now - market_close_start).total_seconds()
                    if time_since_close >= 60:  # Wait 60 seconds after market close
                        logger.info("Processing market close after 1-minute delay - final bars should now be emitted")
                        engine.on_market_close()
                        time.sleep(0.5)
                        log_eod_performance(engine)
                        # Get fresh market schedule when market closes
                        market_schedule = engine.portfolio.broker.get_market_schedule()
                        next_open_time = market_schedule['next_open']
                        logger.info("="*80)
                        logger.info(f"Market is now CLOSED")
                        logger.info(f"Next open: {next_open_time}")
                        logger.info("="*80)
                        market_close_processed = True
                    else:
                        # Continue processing events during the 1-minute delay to allow final bar emission
                        logger.debug(f"Market closed - waiting for final bar emission ({60-time_since_close:.1f}s remaining)")
                        engine.run_once()
                        shutdown_event.wait(0.1)
                        continue  # Skip the normal market closed logic below
                if is_market_open: # Market is open
                    # Check for approaching close and log EOD if needed
                    if next_close_time:
                        minutes_until_close = (next_close_time - now).total_seconds() / 60
                        engine.on_approaching_close(minutes_until_close)
                    # Process events
                    engine.run_once()
                    shutdown_event.wait(0.1)
                else: # Market is closed (and close processing is complete)
                    time_until_open = (next_open_time - now).total_seconds()
                    wake_up_buffer = 600 # 10 minutes buffer before market opens
                    if time_until_open > wake_up_buffer: # More than 10 minutes until market is open
                        sleep_duration = time_until_open - wake_up_buffer
                        logger.info(f"Sleeping for {sleep_duration/3600:.1f} hours...")
                        # Sleep in small chunks to allow heartbeat to run
                        sleep_end_time = time.time() + sleep_duration
                        while time.time() < sleep_end_time and not shutdown_event.is_set():
                            engine.heartbeat()
                            shutdown_event.wait(timeout=300) # Check every 5 minutes
                        if shutdown_event.is_set():
                            logger.info("Shutdown requested during sleep")
                            break
                    else: # Less than 10 minutes until open
                        logger.info(f"Market opens in {time_until_open/60:.1f} minutes - preparing...")
                        if not engine.portfolio.broker.is_connected():
                            logger.info("Reconnecting to broker before market open...")
                            engine.portfolio.broker.connect()
                        shutdown_event.wait(timeout=30)
            except BrokerConnectionError as e:
                logger.error(f"Broker connection error: {e}")
                logger.info("Waiting for connection to restore...")
                # Wait up to 10 minutes for connection to come back
                wait_until = time.time() + 30
                while time.time() < wait_until and not shutdown_event.is_set():
                    if engine.portfolio.broker.check_connection_health():
                        logger.info("Connection restored, attempting recovery...")
                        if engine.portfolio.broker.reconnect():
                            logger.info("Recovery successful!")
                            if engine.portfolio.broker.is_market_open():
                                engine.subscribe_market_data()
                            break
                    shutdown_event.wait(60)  # Check every minute
                else:
                    logger.error("Connection timeout - shutting down")
                    break
            except KeyboardInterrupt:
                shutdown_event.set()
                break
            except Exception as e:
                # Don't try to recover if we're shutting down
                if shutdown_event.is_set():
                    break
                logger.error(f"Engine error: {e}", exc_info=True)
                # Try to recover
                logger.info("Attempting to recover...")
                shutdown_event.wait(timeout=30)
                # Check broker connection
                if not engine.portfolio.broker.is_connected():
                    logger.info("Reconnecting to broker...")
                    if engine.portfolio.broker.connect():
                        logger.info("Broker reconnected successfully")
                        if engine.portfolio.broker.is_market_open():
                            engine.subscribe_market_data()
                    else:
                        logger.error("Failed to reconnect to broker")
                        break
                else:
                    logger.info("Connection with broker has been automatically reconnected")
                # Continue trading day after recovery attempt
                continue
    except Exception as e:
        logger.error(f"Engine failed: {e}", exc_info=True)
        return 1
    finally:
        end_time = dt.datetime.now(timezone)
        generate_final_report(start_time, end_time)
    return 0

def log_eod_performance(engine: PAWEngine):
    """Logs EOD summary"""
    try:
        if not engine.portfolio.broker.is_connected():
            logger.warning("Broker is not connected, skipping EOD performance")
            return
        logger.info("END OF DAY REPORT")
        logger.info("="*80)
        if engine.portfolio:
            # Log current positions
            positions = engine.portfolio.broker.get_positions()
            open_positions = {k: v for k,v in positions.items() if v['qty'] != 0}
            if open_positions:
                logger.warning("WARNING: Open positions remain at market close (should have been closed):")
                for symbol, pos in open_positions.items():
                     logger.warning(f"  {symbol}: {pos['qty']} shares, P&L: ${pos['unrealized_pnl']:,.2f}")
            else:
                logger.info("All positions successfully closed before market close")
        logger.info("="*80)
    except Exception as e:
        logger.error(f"Error in daily performance: {e}")

def generate_final_report(start_time: dt.datetime, end_time: dt.datetime):
    """Generates a final report"""
    duration = end_time - start_time
    logger.info("="*80)
    logger.info("TRADING SESSION REPORT")
    logger.info("="*80)
    logger.info(f"Session Duration: {duration}")
    logger.info(f"Start Time: {start_time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    logger.info(f"End Time: {end_time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    logger.info("PAW Engine shutdown complete")
    logger.info("="*80)

if __name__ == "__main__":
    parser = argparse.ArgumentParser("PAW live trading system")
    parser.add_argument("--yes", "-y", action="store_true", help="Skip confirmation prompt")
    parser.add_argument("--dry-run", action="store_true", help="Show configuration without starting engine")
    parser.add_argument("--safe", action="store_true", help="Run comprehensive safety checks including code compilation")
    args = parser.parse_args()
    sys.exit(main(args))