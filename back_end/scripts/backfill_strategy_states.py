"""
Backfills strategy state files with appropriate historical data so that we don't need to build the initial lookback windows live
@author: Enrico
"""

import sys
import logging
import json
import math
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any
import datetime as dt
import pandas as pd

sys.path.append(str(Path(__file__).parent.parent))

from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

from paw.utils.config_loader import load_config
from paw.utils.env_path import CONFIG_PATH, STATE_PATH

logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(name)s | %(levelname)s | %(message)s')
logger = logging.getLogger(__name__)

def _parse_timeframe(timeframe: str) -> Tuple[int, TimeFrameUnit, int]:
    """Parses a timeframe string NOTE: _parse_timeframe from aggregation layer parses it into seconds"""
    try:
        import re
        match = re.match(r'^(\d+)(sec|s|min|m|hour|h|day|d)$', timeframe.lower())
        if not match:
            raise ValueError()
        value, unit = int(match.group(1)), match.group(2)
        if unit in ['sec', 's']:
            raise ValueError()
        elif unit in ['min', 'm']:
            return (value, TimeFrameUnit.Minute, math.ceil(value / 1440))
        elif unit in ['hour', 'h']:
            return (value, TimeFrameUnit.Hour, math.ceil(value / 24))
        elif unit in ['day', 'd']:
            return (value, TimeFrameUnit.Day, value)
        else:
            raise ValueError()
    except ValueError:
        logger.error(f"StockHistoricalDataStream accepts only integer multiples of minute/hour/day/week/month, but we got {timeframe}")
        raise
    
def fetch_historical_data(symbols: List[str], timeframe: str, num_bars: int, api_key: str, secret_key: str) -> Dict[str, pd.DataFrame]:
    """Fetches historical bars from Alpaca for multiple symbols"""
    client = StockHistoricalDataClient(api_key, secret_key)
    amount, unit, days_needed = _parse_timeframe(timeframe)
    timeframe = TimeFrame(amount, unit)
    now = dt.datetime.now(dt.timezone.utc) # Alpaca free plan only allows access to bars starting from 15 minutes ago 
    start = now - dt.timedelta(days=days_needed + 10) # additional 10 days buffer for holidays/weekend
    try:
        request = StockBarsRequest(
            symbol_or_symbols=symbols,
            timeframe=timeframe,
            start=start,
            end=now
        )
        bars_data = client.get_stock_bars(request)
        # Convert to dict of DataFrames
        result = {} # symbol -> df
        for symbol in symbols:
            if symbol in bars_data.data:
                bars = bars_data.data[symbol]
                df = pd.DataFrame([{
                    'source_ts': bar.timestamp, # this should be in US/Eastern time
                    'px_open': float(f"{bar.open:.3f}"),
                    'px_high': float(f"{bar.high:.3f}"),
                    'px_low': float(f"{bar.low:.3f}"),
                    'px_close': float(f"{bar.close:.3f}"),
                    'px_volume': float(f"{bar.volume:.0f}")
                } for bar in bars])
                if not df.empty:
                    df.set_index('source_ts', inplace=True)
                    df = df.between_time('09:30', '16:00')
                    df = df.tail(num_bars)
                    result[symbol] = df
                    logger.info(f"Fetched {len(df)} bars for {symbol}")
                else:
                    logger.warning(f"No data returned for {symbol}")
            else:
                logger.warning(f"Symbol {symbol} not found in response")
        return result
    except Exception as e:
        logger.error(f"Failed to fetch historical data: {e}")

def build_pct_changes_window(prices: List[float]) -> List[float]:
    """Builds percentage change series from price series"""
    if len(prices) < 2:
        return []
    pct_changes = []
    for i in range(1, len(prices)):
        pct_change = (prices[i] /  prices[i-1]) - 1
        pct_changes.append(pct_change)
    return pct_changes

def build_rsi_history(prices: List[float], rsi_period: int = 14) -> Tuple[List[float], List[float]]:
    """Builds RSI gains and losses history from price series"""
    if len(prices) < 2:
        return [], []
    gains = []
    losses = []
    for i in range(1, len(prices)):
        change = prices[i] - prices[i-1]
        if change > 0:
            gains.append(change)
            losses.append(0.0)
        else:
            gains.append(0.0)
            losses.append(abs(change))
    # Keep only the last rsi_period values
    return gains[-rsi_period:], losses[-rsi_period:]

def build_state(strategy_type: str, config: Dict[str, Any], historical_data: Dict[str, pd.DataFrame]) -> Optional[Dict[str, Any]]:
    """Builds state dict based on strategy type"""
    if strategy_type == 'zscore_single':
        symbol = config['symbols'][0]
        num_bars = config['parameters']['lookback_window']
        if symbol not in historical_data:
            logger.warning(f"No data for {symbol}")
            return None
        prices = historical_data[symbol]['px_close']
        return {
            'symbol': symbol,
            'lookback_window': num_bars,
            'z_entry_threshold': config['parameters']['z_entry_threshold'],
            'z_exit_threshold': config['parameters']['z_exit_threshold'],
            'position_size': config['position_sizing']['size'],
            'initial_capital': config['position_sizing']['initial_capital'],
            'price_history': prices.to_list(),
            'saved_at': str(dt.datetime.now(dt.timezone.utc))
        }
    elif strategy_type == 'bollinger_rsi':
        symbol = config['symbols'][0] 
        num_bars = config['parameters']['lookback_window']
        rsi_period = config['parameters']['rsi_period']
        if symbol not in historical_data:
            logger.warning(f"No data for {symbol}")
            return None
        prices = historical_data[symbol]['px_close'].to_list()
        rsi_gains, rsi_losses = build_rsi_history(prices, rsi_period)
        return {
            'symbol': symbol,
            'lookback_window': num_bars,
            'position_size': config['position_sizing']['size'],
            'initial_capital': config['position_sizing']['initial_capital'],
            'price_history': prices,
            'bollinger_k': config['parameters']['bollinger_k'],
            'rsi_period': rsi_period,
            'rsi_long_threshold': config['parameters']['rsi_long_threshold'],
            'rsi_short_threshold': config['parameters']['rsi_short_threshold'],
            'max_holding_period': config['parameters']['max_holding_period'],
            'rsi_gains': rsi_gains,
            'rsi_losses': rsi_losses,
            'entry_bar_count': 0,
            'saved_at': str(dt.datetime.now(dt.timezone.utc))
        }
    elif strategy_type == 'zscore_pair':
        symbols = config['symbols']
        if len(symbols) != 2:
            logger.error(f"best_pair requires exactly 2 symbols, got {symbols}")
            return None
        symbol1, symbol2 = symbols[0], symbols[1]
        if symbol1 not in historical_data or symbol2 not in historical_data:
            logger.warning(f"Missing data for {symbol1} or {symbol2}")
            return None
        num_bars = config['parameters']['lookback_window']
        prices1, prices2 = historical_data[symbol1]['px_close'], historical_data[symbol2]['px_close']
        return {
            'symbol1': symbol1,
            'symbol2': symbol2,
            'prices1': prices1.to_list(),
            'prices2': prices2.to_list(),
            'position_direction': 0,
            'lookback_window': num_bars,
            'position_size': config['position_sizing']['size'],
            'initial_capital': config['position_sizing']['initial_capital'],
            'z_entry_threshold': config['parameters']['z_entry_threshold'],
            'z_exit_threshold': config['parameters']['z_exit_threshold'],
            'saved_at': str(dt.datetime.now(dt.timezone.utc))
        }
    elif strategy_type == 'dynamic_hedge_pair':
        symbols = config['symbols']
        if len(symbols) != 2:
            logger.error(f"high_freq requires exactly 2 symbols, got {symbols}")
            return None
        symbol1, symbol2 = symbols[0], symbols[1]
        if symbol1 not in historical_data or symbol2 not in historical_data:
            logger.warning(f"Missing data for {symbol1} or {symbol2}")
            return None
        num_bars = config['parameters']['lookback_window']
        prices1, prices2 = historical_data[symbol1]['px_close'].to_list(), historical_data[symbol2]['px_close'].to_list()
        pct_changes1, pct_changes2 = build_pct_changes_window(prices1), build_pct_changes_window(prices2)
        last_price1, last_price2 = prices1[-1], prices2[-1]
        return {
            'symbol1': symbol1,
            'symbol2': symbol2,
            'pct_changes1': pct_changes1,
            'pct_changes2': pct_changes2,
            'prices1': prices1, 
            'prices2': prices2, 
            'position_direction': 0,
            'lookback_window': num_bars,
            'position_size': config['position_sizing']['size'],
            'initial_capital': config['position_sizing']['initial_capital'],
            'z_entry_threshold': config['parameters']['z_entry_threshold'],
            'z_exit_threshold': config['parameters']['z_exit_threshold'],
            'z_stop_loss': config['parameters']['stop_loss'],
            'max_holding': config['parameters']['max_holding_period'],
            'holding_periods': 0,
            'entry_z_score': None,
            'hedge_ratio': 1.0,
            'saved_at': str(dt.datetime.now(dt.timezone.utc))
        }
    else:
        logger.warning(f"Unknown strategy type: {strategy_type}")
        return None
    
def compare_states(old_state: Dict[str, Any], new_state: Dict[str, Any]) -> Dict[str, Any]:
    """Compares two state dicts and returns differences"""
    differences = {}
    old_keys = set(old_state.keys())
    new_keys = set(new_state.keys())
    if old_keys != new_keys:
        differences['key_mismatch'] = {
            'only_in_old': list(old_keys - new_keys),
            'only_in_new': list(new_keys - old_keys)
        }
    for key in old_keys & new_keys:
        if key in ['saved_at', 'current_day']:
            continue
        old_val = old_state[key]
        new_val = new_state[key]
        if isinstance(old_val, list) and isinstance(new_val, list):
            if len(old_val) != len(new_val):
                differences[key] = {
                    'old_length': len(old_val),
                    'new_length': len(new_val)
                }
            elif old_val and new_val:
                window_mismatches = []
                for idx, (o, n) in enumerate(zip(old_val, new_val)):
                    if abs(o) < 1e-9:  # denominator ~ 0
                        if abs(o-n) > 1e-9:  # use absolute diff
                            window_mismatches.append((idx, o, n))
                    else:
                        if abs(o-n) / abs(o) > 0.001:  # use relative diff
                            window_mismatches.append((idx, o, n))
                if window_mismatches:
                    differences[key] = {'window_mismatches': window_mismatches}
        else:
            if old_val != new_val:
                differences[key] = {
                    'old': old_val,
                    'new': new_val
                }
    return differences

def save_state(file_path: Path, new_state: Dict[str, Any]):
    """Saves state, comparing with existing if present"""
    if file_path.exists():
        with open(file_path, 'r') as f:
            old_state = json.load(f)
        differences = compare_states(old_state, new_state)
        if differences:
            logger.warning(f"State differences found for {file_path.name}:")
            differences_path = file_path.parent / file_path.name.replace('.json', '_differences.json')
            with open(differences_path, 'w') as f:
                json.dump(differences, f, indent=2)
            logger.info(f"Saved differences in state to {differences_path}")
            new_path = file_path.parent / file_path.name.replace('.json', '_new.json')
            with open(new_path, 'w') as f:
                json.dump(new_state, f, indent=2)
            logger.info(f"Saved new state to {new_path}")
        else:
            logger.info(f"Existing {file_path} is already correct. Making no changes")
    else:
        with open(file_path, 'w') as f:
            json.dump(new_state, f, indent=2)
        logger.info(f"Created new state file: {file_path}")

def main():
    engine_config = load_config(CONFIG_PATH / 'engine.yaml')
    broker_config = load_config(CONFIG_PATH / 'brokers.yaml')['alpaca']
    mode = 'paper'
    enabled_strategies = {}
    for strategy_name, strategy_info in engine_config.get('strategies', {}).items():
        if strategy_info.get('enabled', False):
            enabled_strategies[strategy_name] = strategy_info
            logger.info(f"Enabled strategy {strategy_name}")
    if not enabled_strategies:
        logger.warning("No enabled strategies found")
        return
    logger.info(f"Found {len(enabled_strategies)} enabled strategies")
    try:
        strategy_configs = {} # strategy_name -> strategy_config
        for strategy_name in enabled_strategies:
            strategy_config = load_config(CONFIG_PATH / 'strategies' / f'{strategy_name}.yaml')
            strategy_configs[strategy_name] = strategy_config
            strategy_type = strategy_config['type']
            if strategy_type == 'strategy_wrapper':
                for instance in strategy_config['instances']:
                    # Pull the historical data
                    child_symbols = []
                    for symbol_group in instance['symbols']:
                        child_symbols.extend(symbol_group)
                    child_timeframe = instance['market_data_timeframe']
                    module_name = instance['module_name']
                    child_num_bars = instance['parameters']['lookback_window'] # in the future, we might want different num_bars for different symbols, in which case we should just do max XXXX
                    if module_name == 'high_freq':
                        child_num_bars = instance['parameters']['lookback_window'] + 1
                    result = fetch_historical_data(child_symbols, child_timeframe, child_num_bars, 'PK7G9JU824A23F81J6HL', 'a87SkgLIaPGmA2fSrj771cMeNPyPYD26HJauisvd')
                    for symbol_group in instance['symbols']: # For each strategy instance
                        symbol_group_str = '^'.join(symbol_group)
                        child_id = f"{module_name}^{symbol_group_str}"
                        child_config = {
                            'symbols': symbol_group,
                            'parameters': instance['parameters'],
                            'position_sizing': instance['position_sizing']
                        } 
                        state = build_state(module_name, child_config, result)
                        if state:
                            state_file = STATE_PATH / mode / f"{child_id}.json"
                            state_file.parent.mkdir(parents=True, exist_ok=True)
                            save_state(state_file, state)
                        else:
                            logger.error(f"Failed to build state for {child_id}")
            else:
                symbols = strategy_config.get('symbols', [strategy_config['symbol']])
                timeframe = strategy_config['market_data_timeframe']
                num_bars = strategy_config['parameters']['lookback_window']
                result = fetch_historical_data(symbols, timeframe, num_bars, 'PK7G9JU824A23F81J6HL', 'a87SkgLIaPGmA2fSrj771cMeNPyPYD26HJauisvd')
                strategy_type = strategy_config['type']
                symbols_str = '^'.join(symbols) if len(symbols) > 1 else symbols[0]
                strategy_id = f"{strategy_type}^{symbols_str}"
                state = build_state(strategy_type, strategy_config, result)
                if state:
                    state_file = STATE_PATH / mode / f"{strategy_id}.json"
                    state_file.parent.mkdir(parents=True, exist_ok=True)
                    save_state(state_file, state)
    except Exception as e:
        logger.error(f"Could not pull historical data: {e}")
        return 1

if __name__ == '__main__':
    main()