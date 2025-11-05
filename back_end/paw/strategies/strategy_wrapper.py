"""
Strategy wrapper that manages multiple strategy instances
@author: Enrico
"""

import logging
import importlib
from typing import Dict, Any, List
from copy import deepcopy
import datetime as dt

from ..core.events import MarketEvent
from ..core.event_bus import EventBus
from ..core.aggregation import AggregationLayer
from ..brokers.base import BrokerABC
from .base import StrategyABC

logger = logging.getLogger(__name__)

class StrategyWrapper(StrategyABC):

    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str = 'UTC'):
        # NOTE: We don't call super().__init__ yet because we need to process config first 
        # Extract instances configuration
        if 'instances' not in config:
            raise ValueError("StrategyWrapper requires 'instances' configuration")
        instances_config = config['instances']
        self.avoid_market_open = config.get('avoid_market_open', True)
        self.avoid_market_open_minutes = config.get('avoid_market_open_minutes', 15)
        # Flatten all symbols for parent class initialization
        all_symbols = []
        for instance in instances_config:
            symbols = instance['symbols']
            for symbol_group in symbols:
                all_symbols.extend(symbol_group)
        # Create parent config
        parent_config = deepcopy(config)
        parent_config['symbols'] = all_symbols
        # Now initialize parent
        super().__init__(strategy_id, parent_config, event_bus, timezone)
        # Create child strategies
        self.child_strategies = {} # child_id -> strategy instance
        self._create_strategy_instances(instances_config)
        self._children_resumed_after_delay = False
        self.child_requirements = {} # (symbol, timeframe) -> [child_ids]
        logger.info(f"StrategyWrapper initialized with {len(self.child_strategies)} child strategies")

    def _create_strategy_instances(self, instances_config: List[Dict[str, Any]]):
        """Creates all strategy instances based on configuration"""
        for instance_config in instances_config:
            strategy_class_name = instance_config.get('strategy_class_name')
            module_name = instance_config.get('module_name')
            if not strategy_class_name or not module_name:
                logger.error("Each instance configuration must specify 'strategy_class', skipping")
                continue
            symbols_list = instance_config.get('symbols', [])
            parameters = instance_config.get('parameters', {})
            position_sizing = instance_config.get('position_sizing', {})
            # Load strategy class dynamically
            try:
                module = importlib.import_module(f"paw.strategies.{module_name}")
                strategy_class = getattr(module, strategy_class_name)
                if not issubclass(strategy_class, StrategyABC):
                    raise ValueError(f"{strategy_class_name} is not a valid strategy class")
            except Exception as e:
                logger.error(f"Failed to load strategy class {strategy_class_name} from module {module_name}: {e}")
                continue
            # Create instance for each symbol group
            for symbols in symbols_list:
                try:
                    symbols_str = '^'.join(symbols)
                    instance_id = f"{module_name}^{symbols_str}"
                    child_config = {
                        'symbols': symbols,
                        'market_data_broker': instance_config.get('market_data_broker'),
                        'execution_broker': instance_config.get('execution_broker'),
                        'data_feed': instance_config.get('data_feed'),
                        'market_data_mode': instance_config.get('market_data_mode'),
                        'market_data_timeframe': instance_config.get('market_data_timeframe'),
                        'parameters': deepcopy(parameters),
                        'position_sizing': deepcopy(position_sizing)
                    }
                    child_strategy = strategy_class(instance_id, child_config, self.event_bus, self.timezone)
                    self.child_strategies[instance_id] = child_strategy
                    logger.info(f"Created child strategy {instance_id} for symbols {symbols}")
                except Exception as e:
                    logger.error(f"Failed to create child strategy for symbols {symbols}: {e}")
                    continue
    
    def set_portfolio_manager(self, portfolio_manager):
        """Sets portfolio manager for all child strategies"""
        super().set_portfolio_manager(portfolio_manager)
        for child in self.child_strategies.values():
            child.set_portfolio_manager(portfolio_manager)

    def set_broker(self, broker: Dict[str, BrokerABC]):
        """Gives each child strategy the appropriate broker"""
        super().set_broker(broker)
        for child_strategy in self.child_strategies.values():
            execution_broker_name = child_strategy.config.get('execution_broker')
            if execution_broker_name and execution_broker_name in broker:
                execution_broker = broker[execution_broker_name]
                child_strategy.set_broker(execution_broker)
            else:
                logger.warning(f"No execution broker {execution_broker_name} found for child {child_strategy.strategy_id}")
            
    def set_mode(self, mode: str):
        """Sets mode for all child strategies"""
        super().set_mode(mode)
        for child in self.child_strategies.values():
            child.set_mode(mode)    
            
    def set_supabase_client(self, supabase_client, session_id: str):
        """Sets the Supabase client and session ID for parent and all children"""
        super().set_supabase_client(supabase_client, session_id)
        for child_id, child_strategy in self.child_strategies.items():
            child_strategy.set_supabase_client(supabase_client, session_id)
            logger.info(f"StrategyWrapper: Set Supabase client for child {child_id}")

    def on_market_data(self, market_event: MarketEvent):
        """Forwards market data to relevant child strategies"""
        timeframe = market_event.metadata.get('timeframe')
        if not timeframe:
            logger.warning(f"Market event for {market_event.symbol} missing timeframe metadata - routing to all children subscribed to this symbol")
            for child_id, child_strategy in self.child_strategies.items():
                if child_strategy.is_subscribed(market_event.symbol):
                    child_strategy.on_market_data(market_event)
            return
        # Route to children that want this symbol/timeframe combo
        key = (market_event.symbol, timeframe)
        child_ids = self.child_requirements.get(key, [])
        for child_id in child_ids:
            child = self.child_strategies[child_id]
            if self.avoid_market_open and not self._children_resumed_after_delay:
                event_time_market = market_event.timestamp.astimezone(self.timezone)
                market_open = dt.time(9, 30) # THIS ASSUMES SELF.TIMEZONE IS US/EASTERN XXXX
                current_time = event_time_market.time()
                current_date = event_time_market.date()
                delay_end = (dt.datetime.combine(current_date, market_open) + dt.timedelta(minutes=self.avoid_market_open_minutes)).time()
                if current_time >= delay_end:
                    # We're past delay window - time to resume children
                    logger.info(f"Market open delay period ended, resuming {len(self.child_strategies)} child strategies")
                    for child in self.child_strategies.values():
                        child.resume()
                    self._children_resumed_after_delay = True
            if child.is_subscribed(market_event.symbol):
                logger.info(f"Forwarding market data to child strategy {child.strategy_id} for symbol {market_event.symbol}")
                child.on_market_data(market_event)
    
    def start(self):
        """Starts all child strategies"""
        super().start()
        if self.avoid_market_open:
            now_market = dt.datetime.now(dt.timezone.utc).astimezone(self.timezone)
            market_open = dt.time(9, 30)
            current_time = now_market.time()
            current_date = now_market.date()
            delay_end = (dt.datetime.combine(current_date, market_open) + dt.timedelta(minutes=self.avoid_market_open_minutes)).time()
            if market_open <= current_time < delay_end:
                # We're in delay window, so don't start children yet
                logger.info(f"Delaying child strategy start until {delay_end} to avoid trading on market open")
                self._children_resumed_after_delay = False
                return
        for child in self.child_strategies.values():
            child.start()
        self._children_resumed_after_delay = True
        logger.info(f"Started {len(self.child_strategies)} child strategies")

    def shutdown(self):
        """Shuts down all child strategies"""
        for child in self.child_strategies.values():
            child.shutdown()
        super().shutdown()
        logger.info(f"Shut down {len(self.child_strategies)} child strategies")
    
    def pause(self): 
        """Pauses all child strategies"""
        self._children_resumed_after_delay = False
        for child in self.child_strategies.values():
            child.pause()
        super().pause()
        logger.info(f"Paused {len(self.child_strategies)} child strategies")

    def resume(self):
        """Resumes all child strategies"""
        super().resume()
        if self.avoid_market_open:
            logger.info(f"StrategyWrapper resumed, but keeping {len(self.child_strategies)} child strategies paused for {self.avoid_market_open_minutes} minutes")
            self._children_resumed_after_delay = False
        else:
            for child in self.child_strategies.values():
                child.resume()
            self._children_resumed_after_delay = True
            logger.info(f"Resumed {len(self.child_strategies)} child strategies")
        
    def save_state(self) -> bool:
        """Saves state for all child strategies"""
        success = True
        for child in self.child_strategies.values():
            if not child.save_state():
                success = False
        return success

    def load_state(self) -> bool:
        """Loads state for all child strategies"""
        success = True
        for child in self.child_strategies.values():
            if not child.load_state():
                success = False
        return success
    
    def force_eod_close(self):
        """Forces EOD close for all child strategies"""
        for child in self.child_strategies.values():
            child.force_eod_close()
        logger.info(f"Sent EOD close signals to {len(self.child_strategies)} child strategies")

    def register_with_aggregation_layer(self, aggregation_layer: AggregationLayer, parent_timeframe: str):
        """Registers all child strategies with the aggregation layer"""
        all_registrations = {}
        for instance_id, child_strategy in self.child_strategies.items():
            timeframe = child_strategy.config.get('market_data_timeframe', parent_timeframe)
            for symbol in child_strategy.symbols:
                key = (symbol, timeframe)
                all_registrations[key] = True
                if key not in self.child_requirements:
                    self.child_requirements[key] = []
                self.child_requirements[key].append(instance_id)
        for (symbol, timeframe) in all_registrations.keys():
            aggregation_layer.register_strategy(
                strategy_id=self.strategy_id, 
                strategy=self, 
                symbols=[symbol], 
                timeframe=timeframe
            )