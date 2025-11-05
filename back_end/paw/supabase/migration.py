"""
Migrates historical trading data from CSV files to Supabase
NOTE: THIS IS FOR TRADING DATA PRE-SUPABASE AND SO THE FORMATTING IS WRONG HERE FOR THE UPDATED ONES AFTER SUPABASE (E.G. LEGACY COLUMN NAMING)
@author: Enrico
"""

import os
import sys
from pathlib import Path
import pandas as pd
from datetime import datetime, timezone
import subprocess
import socket
from alpaca.trading.client import TradingClient
import json
from dotenv import load_dotenv
import time
import logging

# Configure logging to see what's happening
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Disable httpx logging (too verbose)
logging.getLogger('httpx').setLevel(logging.WARNING)
logging.getLogger('httpcore').setLevel(logging.WARNING)

PROJECT_ROOT = Path(__file__).parent.parent.parent

# Load environment variables from .env file in project root
load_dotenv(PROJECT_ROOT / '.env')
sys.path.append(str(PROJECT_ROOT))

from paw.supabase.client import SupabaseClient
from paw.utils.env_path import TRADES_LOG_PATH, INDICATORS_LOG_PATH, RESULTS_LOG_PATH, CONFIG_PATH
from paw.utils.config_loader import load_config

MODE = 'paper'
BROKER = 'alpaca'

def get_git_branch() -> str:
    try:
        result = subprocess.run(['git', 'branch', '--show-current'], capture_output=True, text=True, cwd=PROJECT_ROOT)
        return result.stdout.strip() or 'unknown'
    except:
        return 'unknown'

def get_alpaca_account_info():
    broker_config = load_config(CONFIG_PATH / 'brokers.yaml')
    trading_client = TradingClient(
        api_key=broker_config['alpaca']['api_key'],
        secret_key=broker_config['alpaca']['secret_key'],
        paper=broker_config['alpaca']['paper']
    )
    account = trading_client.get_account()
    return {
        'account_id': account.account_number,
        'account_name': getattr(account, 'account_name', None),
        'api_key': broker_config['alpaca']['api_key'],
        'buying_power': float(account.buying_power),
        'currency': account.currency,
        'pattern_day_trader': account.pattern_day_trader
    }

def load_all_configs():
    return {
        'broker': load_config(CONFIG_PATH / 'brokers.yaml'),
        'engine': load_config(CONFIG_PATH / 'engine.yaml'),
        'strategy_wrapper': load_config(CONFIG_PATH / 'strategies' / 'strategy_wrapper.yaml')
    }

def create_session(client: SupabaseClient, trade_date):
    all_configs = load_all_configs()
    BROKER = all_configs['engine'].get('broker', 'alpaca')
    MODE = 'paper' if all_configs['broker'].get(BROKER, {}).get('paper', True) else 'live'
    if BROKER == 'alpaca':
        account_info = get_alpaca_account_info()
    else:
        raise ValueError("We don't support non-alpaca brokers yet...")
    session_start = datetime.combine(trade_date, datetime.min.time()).replace(tzinfo=timezone.utc)
    session_end = datetime.combine(trade_date, datetime.max.time()).replace(tzinfo=timezone.utc)
    duration_seconds = int((session_end - session_start).total_seconds())
    # Create redacted config snapshot (remove sensitive keys)
    config_snapshot = all_configs.copy()
    if 'broker' in config_snapshot and 'alpaca' in config_snapshot['broker']:
        config_snapshot['broker']['alpaca'] = {
            **config_snapshot['broker']['alpaca'],
            'api_key': '***' + config_snapshot['broker']['alpaca']['api_key'][-4:],
            'secret_key': '***REDACTED***'
        }
    session_data = {
        'session_start': session_start.isoformat(),
        'session_end': session_end.isoformat(),
        # Identity
        'branch_name': get_git_branch(),
        'deployment_mode': MODE,
        'instance_identifier': f"{os.environ['PAW_INSTANCE_ID']}",
        # Broker account
        'broker_name': all_configs['engine'].get('broker', 'alpaca'),
        'broker_mode': MODE,
        'broker_account_id': account_info['account_id'],
        'broker_api_key': account_info['api_key'],
        # Account details
        'initial_buying_power': account_info['buying_power'],
        'account_currency': account_info.get('currency', 'USD'),
        'account_type': 'margin' if account_info.get('pattern_day_trader') else 'cash',
        # Session health
        'status': 'stopped',
        'session_duration_seconds': duration_seconds,
        'trade_count': 0,
        'last_heartbeat': session_end.isoformat(),
        'end_reason': 'eod_close',
        'error_message': None,
        # System context
        'server_hostname': socket.gethostname(),
        'config_snapshot': config_snapshot,
        'is_active': False
    }
    return client.log_session(session_data)

def create_strategy_configs(client: SupabaseClient, session_id):
    strategy_config = load_config(CONFIG_PATH / 'strategies' / 'strategy_wrapper.yaml')
    engine_config = load_config(CONFIG_PATH / 'engine.yaml')
    for instance in strategy_config.get('instances', []):
        module_name = instance.get('module_name', '')
        symbols_list = instance.get('symbols', [])
        parameters = instance.get('parameters', {})
        position_sizing = instance.get('position_sizing', {})
        for symbol_set in symbols_list:
            if isinstance(symbol_set, list):
                strategy_id = f"{module_name}^{''.join(symbol_set)}"
                symbols = symbol_set
            else:
                strategy_id = f"{module_name}^{symbol_set}"
                symbols = [symbol_set]
            config_data = {
                'strategy_id': strategy_id,
                'instance_identifier': f"{os.environ['PAW_INSTANCE_ID']}",
                'strategy_type': module_name,
                'symbols': symbols,
                'parameters': parameters,
                # Position sizing individual fields
                'position_size': position_sizing.get('size', 1.0),
                'initial_capital': position_sizing.get('initial_capital', 10000),
                # Data feed individual fields
                'market_data_broker': 'alpaca',
                'data_feed': 'iex',
                'market_data_mode': engine_config.get('market_data_mode', 'bars+quotes'),
                'market_data_timeframe': strategy_config.get('timeframe', '5min'),
                'execution_broker': 'alpaca'
            }
            client.log_strategy_config(session_id, config_data)

def migrate_trades(client: SupabaseClient, session_id, csv_file):
    df = pd.read_csv(csv_file)
    for _, row in df.iterrows():
        parts = row['strategy_id'].split('^')
        # Parse timestamp, handling both tz-aware and tz-naive formats
        timestamp_str = row['timestamp'].replace('_', ' ').replace(' EDT', '').replace(' EST', '')
        timestamp = pd.to_datetime(timestamp_str)
        if timestamp.tz is None:
            # Timezone-naive, localize to US/Eastern
            timestamp = timestamp.tz_localize('US/Eastern')
        # Convert to UTC
        timestamp = timestamp.tz_convert('UTC')
        # Parse metadata if exists
        metadata = {}
        if pd.notna(row.get('metadata')) and row['metadata']:
            try:
                metadata = json.loads(row['metadata'])
            except:
                metadata = {'raw': str(row['metadata'])}
        trade_data = {
            'timestamp': timestamp.isoformat(),
            'strategy_id': row['strategy_id'],
            'strategy_type': parts[0],
            'symbols': parts[1:],
            'side': row['type'],
            'symbol': row['symbol'],
            'quantity': row['quantity'] if pd.notna(row['quantity']) else None,
            'price': row['price'] if pd.notna(row['price']) else None,
            'old_position': row['old_position'] if pd.notna(row['old_position']) else None,
            'new_position': row['new_position'] if pd.notna(row['new_position']) else None,
            'pnl_gross': row['pnl_gross'] if pd.notna(row['pnl_gross']) else None,
            'pnl_net': row['pnl_net'] if pd.notna(row['pnl_net']) else None,
            'slippage': row['slippage'] if pd.notna(row['slippage']) else None,
            'signal_price': row['signal_price'] if pd.notna(row['signal_price']) else None,
            'order_id': row['order_id'] if pd.notna(row['order_id']) else None,
            'broker_order_id': row['broker_order_id'] if pd.notna(row['broker_order_id']) else None,
            'metadata': metadata
        }
        client.log_trade(session_id, trade_data)

def migrate_equity(client: SupabaseClient, session_id, csv_file):
    df = pd.read_csv(csv_file)
    for _, row in df.iterrows():
        # Parse timestamp, handling both tz-aware and tz-naive formats
        timestamp_str = row['timestamp'].replace('_', ' ').replace(' EDT', '').replace(' EST', '')
        timestamp = pd.to_datetime(timestamp_str)
        if timestamp.tz is None:
            timestamp = timestamp.tz_localize('US/Eastern')
        timestamp = timestamp.tz_convert('UTC')
        # Parse symbols from strategy_id (all symbols in strategy)
        parts = row['strategy_id'].split('^')
        symbols = parts[1:] if len(parts) > 1 else []
        # Get specific symbol from CSV (triggering symbol)
        symbol = str(row.get('symbol', '')).strip() if pd.notna(row.get('symbol')) else None
        equity_data = {
            'timestamp': timestamp.isoformat(),
            'strategy_id': row['strategy_id'],
            'symbols': symbols,
            'symbol': symbol,
            'total_pnl': row['total_pnl'] if pd.notna(row['total_pnl']) else None,
            'unrealized_pnl': row['unrealized_pnl'] if pd.notna(row['unrealized_pnl']) else None,
            'realized_pnl': row['realized_pnl'] if pd.notna(row['realized_pnl']) else None,
            'position': row['position'] if pd.notna(row['position']) else None
        }
        client.log_equity_update(session_id, equity_data)

def migrate_indicators(client: SupabaseClient, session_id, csv_file):
    df = pd.read_csv(csv_file)
    for _, row in df.iterrows():
        # Parse timestamp, handling both tz-aware and tz-naive formats
        timestamp_str = row['timestamp'].replace('_', ' ').replace(' EDT', '').replace(' EST', '')
        timestamp = pd.to_datetime(timestamp_str)
        if timestamp.tz is None:
            timestamp = timestamp.tz_localize('US/Eastern')
        timestamp = timestamp.tz_convert('UTC')
        # Parse symbols from strategy_id (all symbols in strategy)
        parts = row['strategy_id'].split('^')
        symbols = parts[1:] if len(parts) > 1 else []
        # Get specific symbol from CSV (triggering symbol)
        symbol = str(row.get('symbols', '')).strip() if pd.notna(row.get('symbol')) else None
        # Parse metadata
        metadata = {}
        if pd.notna(row.get('metadata')):
            try:
                metadata = json.loads(row['metadata'])
            except:
                metadata = {}
        indicator_data = {
            'timestamp': timestamp.isoformat(),
            'strategy_id': row['strategy_id'],            
            'symbols': symbols,
            'symbol': symbol,
            'indicator_name': row['indicator_name'],
            'value': row['value'] if pd.notna(row.get('value')) else None,
            'metadata': metadata
        }
        client.log_indicator(session_id, indicator_data)

def migrate_missed_signals(client: SupabaseClient, session_id, csv_file):
    df = pd.read_csv(csv_file)
    for _, row in df.iterrows():
        # Parse timestamp, handling both tz-aware and tz-naive formats
        timestamp_str = row['timestamp'].replace('_', ' ').replace(' EDT', '').replace(' EST', '')
        timestamp = pd.to_datetime(timestamp_str)
        if timestamp.tz is None:
            timestamp = timestamp.tz_localize('US/Eastern')
        timestamp = timestamp.tz_convert('UTC')
        # Parse symbols from strategy_id (all symbols in strategy)
        parts = row['strategy_id'].split('^')
        symbols = parts[1:] if len(parts) > 1 else []
        # Get specific symbol from CSV (triggering symbol)
        # NOTE: we use 'symbol' instead of 'symbols' now but this is for the data we've already proccessed thus far
        symbol = str(row.get('symbols', '')).strip() if pd.notna(row.get('symbols')) else None
        # Parse metadata
        metadata = {}
        if pd.notna(row.get('metadata')):
            try:
                metadata = json.loads(row['metadata'])
            except:
                metadata = {'raw': str(row['metadata'])}
        missed_data = {
            'timestamp': timestamp.isoformat(),
            'strategy_id': row['strategy_id'],
            'symbols': symbols,
            'symbol': symbol,
            'signal_type': row['signal_type'],
            'reason': row['reason'],
            'target_position': row['target_position'] if pd.notna(row.get('target_position')) else None,
            'current_position': row['current_position'] if pd.notna(row.get('current_position')) else None,
            'signal_price': row['signal_price'] if pd.notna(row.get('signal_price')) else None,
            'metadata': metadata
        }
        client.log_missed_signal(session_id, missed_data)

def main():
    # Use migration mode for faster batch processing
    client = SupabaseClient(migration_mode=True)
    if not client.is_connected():
        return
    logger.info(f"Running in migration mode with analytics batch size {client.config.get('analytics_batch_size', 50)}")
    # Get trade dates
    trade_dates = set()
    trades_path = TRADES_LOG_PATH / 'paper'
    for csv_file in trades_path.glob('*.csv'):
        try:
            trade_date = datetime.strptime(csv_file.stem, '%Y-%m-%d').date()
            trade_dates.add(trade_date)
        except ValueError:
            continue    
    print(f"Found {len(trade_dates)} trading days")
    # Migrate each day
    for trade_date in sorted(trade_dates):
        session_id = create_session(client, trade_date)
        if not session_id:
            continue
        print(f"Processing {trade_date}")
        # Strategy configs
        create_strategy_configs(client, session_id)
        # Trades
        trade_file = trades_path / f"{trade_date}.csv"
        if trade_file.exists():
            migrate_trades(client, session_id, trade_file)
        # Indicators  
        indicators_file = INDICATORS_LOG_PATH / MODE / f"indicators_{trade_date}.csv"
        if indicators_file.exists():
            migrate_indicators(client, session_id, indicators_file)
        # Equity
        equity_file = RESULTS_LOG_PATH / MODE / f"equity_{trade_date}.csv"
        if equity_file.exists():
            migrate_equity(client, session_id, equity_file)
        # Missed signals
        missed_file = INDICATORS_LOG_PATH / MODE / f"missed_{trade_date}.csv"
        if missed_file.exists():
            migrate_missed_signals(client, session_id, missed_file)
    print("Waiting for writes to complete...")
    # Give time for background writer to process all queued items
    time.sleep(5)  # Wait for batch processing
    # Check queue sizes
    while not client.critical_queue.empty() or not client.analytics_queue.empty():
        print(f"Queues not empty - Critical: {client.critical_queue.qsize()}, Analytics: {client.analytics_queue.qsize()}")
        time.sleep(2)
    print("All queues processed")
    client.shutdown()
    print("Migration complete")

if __name__ == "__main__":
    main()