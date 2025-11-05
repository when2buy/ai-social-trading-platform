"""
Run this script to start the PAW paper trading engine
@author: Enrico
"""

import sys
import logging
import signal
import time
import datetime as dt
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
import pytz
import threading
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

def setup_logging():
    """Sets up logging with daily rotation for overnight trading"""
    # Only have httpx (which is invoked with supabase) log warnings and errors
    logging.getLogger('httpx').setLevel(logging.WARNING)
    # Create formatter
    formatter = logging.Formatter(
        '%(asctime)s | %(name)s | %(levelname)s | %(message)s'
    )
    # Daily rotating file handler for trading logs
    filename = ENGINE_LOG_PATH / "paper" / "paw_engine.log"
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
    filename = ERRORS_LOG_PATH / "paper" / "paw_engine_errors.log"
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
    print(f"Error handler rollover at: {error_handler.rolloverAt}")
    print(f"File handler rollover at: {file_handler.rolloverAt}")
    return logging.getLogger(__name__)

logger = setup_logging()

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

def main():
    global engine, shutdown_event
    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    engine_config = load_config(CONFIG_PATH / "engine.yaml")
    timezone = pytz.timezone(engine_config.get('reporting_timezone', 'UTC'))
    start_time = dt.datetime.now(timezone)
    logger.info("Starting PAW Trading Engine...")
    logger.info("Broker: Alpaca (Paper Trading)")
    try:
        # Create engine
        engine = PAWEngine(CONFIG_PATH, 'paper')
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
        logger.info(f"  Portfolio Value: ${account.get('portfolio_value', 0):,.2f}")
        logger.info(f"  Cash: ${account.get('cash', 0):,.2f}")
        logger.info(f"  Buying Power: ${account.get('buying_power', 0):,.2f}")
        positions = engine.portfolio.broker.get_positions()
        logger.info(f"  Initial Positions: {len(positions)}")
        for symbol, pos in positions.items():
            logger.info(f"    {symbol}: {pos.get('qty', 0)} shares")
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
            open_positions = {k: v for k,v in positions.items() if v.get('qty', 0) != 0}
            if open_positions:
                logger.warning("WARNING: Open positions remain at market close (should have been closed):")
                for symbol, pos in open_positions.items():
                     logger.warning(f"  {symbol}: {pos.get('qty', 0)} shares, P&L: ${pos.get('unrealized_pnl', 0):,.2f}")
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
    sys.exit(main())