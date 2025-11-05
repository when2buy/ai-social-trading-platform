"""
Handles supabase session management for the PAW system
@author: Enrico
"""

import os
import subprocess
import socket
import logging
from datetime import datetime, timezone
from typing import Dict, Any
from pathlib import Path

logger = logging.getLogger(__name__)

def get_git_branch(project_root: Path) -> str:
    """Gets current git branch name"""
    try:
        result = subprocess.run(
            ['git', 'branch', '--show-current'], 
            capture_output=True, 
            text=True, 
            cwd=project_root
        )
        return result.stdout.strip() or 'unknown'
    except Exception as e:
        logger.warning(f"Failed to get git branch: {e}")
        return 'unknown'

def get_alpaca_account_info(broker_config: Dict[str, Any], mode: str):
    """Gets Alpaca account information"""
    try:
        from alpaca.trading.client import TradingClient
        trading_client = TradingClient(
            api_key=broker_config['api_key'],
            secret_key=broker_config['secret_key'],
            paper=(mode != 'live')
        )
        account = trading_client.get_account()
        return {
            'account_id': account.account_number,
            'api_key': broker_config['api_key'],
            'portfolio_value': float(account.portfolio_value),
            'cash': float(account.cash),
            'buying_power': float(account.buying_power),
            'currency': account.currency,
            'pattern_day_trader': account.pattern_day_trader
        }
    except Exception as e:
        logger.error(f"Failed to get Alpaca account info: {e}")
        # Return minimal fallback data
        return {
            'account_id': 'unknown',
            'account_name': None,
            'api_key': broker_config.get('api_key', 'unknown'),
            'buying_power': 0.0,
            'currency': 'USD',
            'pattern_day_trader': False
        }

def create_session_data(all_configs: Dict[str, Dict[str, Any]], project_root: Path, mode: str = 'paper') -> Dict[str, Any]:
    """
    Creates session data dictionary for Supabase insertion
    Similar to create_session() in migrate_historical_data.py but for live sessions
    """
    try:
        # Get instance identifier from config or environment
        engine_config = all_configs.get('engine', {})
        instance_id = os.environ.get('PAW_INSTANCE_ID') or engine_config.get('instance_identifier', 'default')
        # Determine broker and mode
        broker_name = engine_config.get('broker', 'alpaca')
        broker_config = all_configs.get('broker', {}).get(broker_name, {})
        # Get account info
        if broker_name == 'alpaca':
            account_info = get_alpaca_account_info(broker_config, mode)
        else:
            raise ValueError(f"Unsupported broker: {broker_name}")
        # Create redacted config snapshot
        config_snapshot = {}
        for key, config in all_configs.items():
            config_snapshot[key] = config.copy()
        # Redact sensitive broker information
        if 'broker' in config_snapshot and broker_name in config_snapshot['broker']:
            config_snapshot['broker'][broker_name] = {
                **config_snapshot['broker'][broker_name],
                'api_key': '***' + config_snapshot['broker'][broker_name].get('api_key', '')[-4:],
                'secret_key': '***REDACTED***'
            }
        session_start = datetime.now(timezone.utc)
        session_data = {
            'session_start': session_start.isoformat(),
            'session_end': None,  # Will be set on shutdown
            # Identity
            'branch_name': get_git_branch(project_root),
            'deployment_mode': mode,
            'instance_identifier': instance_id,
            # Broker account
            'broker_name': broker_name,
            'broker_mode': mode,
            'broker_account_id': account_info['account_id'],
            'broker_api_key': account_info['api_key'],
            # Account details
            'initial_portfolio_value': account_info['portfolio_value'],
            'initial_cash': account_info['cash'],
            'initial_buying_power': account_info['buying_power'],
            'account_currency': account_info.get('currency', 'USD'),
            'account_type': 'margin' if account_info.get('pattern_day_trader') else 'cash',
            'pattern_day_trader': account_info.get('pattern_day_trader'),
            # Session health (initial values)
            'status': 'starting',
            'session_duration_seconds': 0,
            'trade_count': 0,
            'last_heartbeat': session_start.isoformat(),
            'end_reason': None,
            'error_message': None,
            # System context
            'server_hostname': socket.gethostname(),
            'config_snapshot': config_snapshot,
            'is_active': True
        }
        logger.info(f"Created session data for instance '{instance_id}' on branch '{session_data['branch_name']}'")
        return session_data
    except Exception as e:
        logger.error(f"Failed to create session data: {e}", exc_info=True)
        raise

def create_strategy_configs_data(all_configs: Dict[str, Dict[str, Any]]) -> list[Dict[str, Any]]:
    """
    Creates strategy configuration data for all enabled strategies
    Handles both strategy_wrapper instances and individual strategy configs
    """
    strategy_configs = []
    engine_config = all_configs.get('engine', {})
    strategies_config = all_configs.get('strategies', {})
    try:
        # Check which strategies are enabled in engine.yaml
        # Redundant since we've recently added this to the strategy loading already, but we'll keep it to be safe
        enabled_strategies = []
        for strategy_name, strategy_info in engine_config.get('strategies', {}).items():
            if strategy_info.get('enabled', True):
                enabled_strategies.append(strategy_name)
        # Process each enabled strategy
        for strategy_name in enabled_strategies:
            if strategy_name == 'strategy_wrapper':
                # Handle strategy wrapper - create configs for all wrapper instances
                wrapper_config = strategies_config.get('strategy_wrapper', {})
                for instance in wrapper_config.get('instances', []):
                    module_name = instance.get('module_name', '')
                    symbols_list = instance.get('symbols', [])
                    parameters = instance.get('parameters', {})
                    position_sizing = instance.get('position_sizing', {})
                    for symbol_set in symbols_list:
                        if isinstance(symbol_set, list):
                            strategy_id = f"{module_name}^{'^'.join(symbol_set)}"
                            symbols = symbol_set
                        else:
                            strategy_id = f"{module_name}^{symbol_set}"
                            symbols = [symbol_set]
                        config_data = {
                            'strategy_id': strategy_id,
                            'strategy_type': module_name,
                            'symbols': symbols,
                            'parameters': parameters,
                            # Position sizing individual fields
                            'position_size': position_sizing.get('size', 1.0),
                            'initial_capital': position_sizing.get('initial_capital', 10000),
                            # Data feed individual fields
                            'market_data_broker': instance.get('market_data_broker', wrapper_config.get('market_data_broker', 'alpaca')),
                            'data_feed': instance.get('data_feed', wrapper_config.get('data_feed', engine_config.get('data_feed', 'iex'))),
                            'market_data_mode': instance.get('market_data_mode', wrapper_config.get('market_data_mode', engine_config.get('market_data_mode', 'bars+quotes'))),
                            'market_data_timeframe': instance.get('market_data_timeframe', wrapper_config.get('market_data_timeframe', '5min')),
                            'execution_broker': instance.get('execution_broker', wrapper_config.get('execution_broker', 'alpaca'))
                        }
                        strategy_configs.append(config_data)
            else:
                # Handle individual strategies (zscore, best_pair, etc.)
                strategy_config = strategies_config.get(strategy_name, {})
                if strategy_config:
                    # Extract symbols from config
                    symbols = []
                    if 'symbol' in strategy_config:
                        symbols = [strategy_config['symbol']]
                    elif 'symbols' in strategy_config:
                        symbols_raw = strategy_config['symbols']
                        if isinstance(symbols_raw, list):
                            # Handle both flat lists and nested pairs
                            if symbols_raw and isinstance(symbols_raw[0], list):
                                symbols = [sym for pair in symbols_raw for sym in pair]
                            else:
                                symbols = symbols_raw
                    # Create strategy ID
                    if len(symbols) > 1:
                        strategy_id = f"{strategy_name}^{''.join(symbols)}"
                    elif len(symbols) == 1:
                        strategy_id = f"{strategy_name}^{symbols[0]}"
                    else:
                        strategy_id = strategy_name
                    # Extract position sizing and data feed info
                    position_sizing = strategy_config.get('position_sizing', {})
                    config_data = {
                        'strategy_id': strategy_id,
                        'strategy_type': strategy_name,
                        'symbols': symbols,
                        'parameters': strategy_config.get('parameters', {}),
                        # Position sizing individual fields
                        'position_size': position_sizing.get('size', 1.0),
                        'initial_capital': position_sizing.get('initial_capital', 10000),
                        # Data feed individual fields
                        'market_data_broker': strategy_config.get('market_data_broker', 'alpaca'),
                        'data_feed': strategy_config.get('data_feed', engine_config.get('data_feed', 'iex')),
                        'market_data_mode': strategy_config.get('market_data_mode', engine_config.get('market_data_mode', 'bars+quotes')),
                        'market_data_timeframe': strategy_config.get('market_data_timeframe', '5min'),
                        'execution_broker': strategy_config.get('execution_broker', 'alpaca')
                    }
                    strategy_configs.append(config_data)
        logger.info(f"Created {len(strategy_configs)} strategy configurations from {len(enabled_strategies)} enabled strategies")
        return strategy_configs
    except Exception as e:
        logger.error(f"Failed to create strategy configs: {e}", exc_info=True)
        return []