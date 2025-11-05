"""
Trading engine for the PAW system
@author: Enrico
"""

import psutil
import logging
import time
import datetime as dt
from pathlib import Path
from typing import Dict, Optional
from decimal import Decimal

from .event_bus import EventBus
from .events import MarketEvent, SignalEvent, OrderEvent, OrderSide, OrderType, FillEvent, TerminalOrderEvent
from .aggregation import AggregationLayer
from ..brokers.base import BrokerABC
from ..portfolio.manager import PortfolioManager
from ..strategies.base import StrategyABC
from ..utils.config_loader import load_config
from ..utils.env_path import CONFIG_PATH
from .exceptions import CriticalError
from ..supabase.client import SupabaseClient
from ..supabase.session_manager import create_session_data, create_strategy_configs_data
from ..data.data_hub_client import DataHubClient

logger = logging.getLogger(__name__)

class PAWEngine:

    def __init__(self, config_path : Path, mode: str = 'paper'):
        # Set mode
        self.mode = mode
        # Create config
        self.config_path = config_path
        self.config = {}
        # Core components
        self.event_bus = EventBus()
        self.brokers: Dict[str, BrokerABC] = {}  # Pooled brokers by type
        self.data_hub_client: Optional[DataHubClient] = None
        self.portfolio: Optional[PortfolioManager] = None
        self.strategies: Dict[str, StrategyABC] = {}
        self.aggregation_layer: Optional[AggregationLayer] = None
        # Session and Supabase integration
        self.supabase_client: Optional[SupabaseClient] = None
        self.session_id: Optional[str] = None
        self.session_start_time: Optional[dt.datetime] = None
        # State
        self.running = False
        self._last_heartbeat = time.time()
        self._is_shutting_down = False
        self.eod_close_triggered = False
        logger.info(f"Trading engine initialized with config: {config_path}")

    def initialize(self):
        """Loads configurations and initializes all components"""
        try:
            self._load_configs()
            # Initialize components in order
            self._init_session()  # We pass session_id to the initializations after
            self._init_aggregation_layer() # Strategies have to register with aggregation layer
            self._init_portfolio()  # Initialize before strategies (strategies need portfolio manager)
            self._init_strategies()  # This will initialize brokers on-demand
            self._init_data_hub_client()  # Initialize after strategies to know what brokers we need
            if self.aggregation_layer:
                self.aggregation_layer.load_state() # This uses the strategy classes
            # Wire up event handlers
            self._setup_event_handlers()
            # Start event bus
            self.event_bus.start()
            logger.info("All components initialized successfully")
        except Exception as e:
            logger.error(f"Initialization failed: {e}", exc_info=True)
            raise CriticalError(f"Failed to initialize engine: {e}")
        
    #======== INIT HELPERS

    def _load_configs(self):
        """Loads configuration files"""
        self.config['broker'] = load_config(self.config_path / 'brokers.yaml')
        self.config['engine'] = load_config(self.config_path / 'engine.yaml')
        # Load strategy configs
        enabled_strategies = {name for name, info in self.config['engine'].get('strategies', {}).items() if info.get('enabled', False)}
        strategies_dir = self.config_path / 'strategies'
        self.config['strategies'] = {}
        for strategy_file in strategies_dir.glob('*.yaml'):
            strategy_name = strategy_file.stem
            if strategy_name in enabled_strategies:
                self.config['strategies'][strategy_name] = load_config(strategy_file)
        logger.info(f"Loaded configs for {len(self.config['strategies'])} strategies")
    
    def _init_session(self):
        """Initializes Supabase client and creates trading session"""
        try:
            # Initialize Supabase client
            self.supabase_client = SupabaseClient(config_path=self.config_path)
            if not self.supabase_client.is_enabled():
                logger.info("Supabase client disabled - session tracking unavailable")
                return
            if not self.supabase_client.is_connected():
                raise CriticalError("Failed to connect to Supabase - session tracking required")
            # Create session data
            self.session_start_time = dt.datetime.now(dt.timezone.utc)
            session_data = create_session_data(
                all_configs=self.config,
                project_root=self.config_path.parent,
                mode=self.mode
            )
            # Create session in database
            self.session_id = self.supabase_client.log_session(session_data)
            if not self.session_id:
                raise CriticalError("Failed to create session - cannot proceed without session tracking")
            # Create strategy configurations
            strategy_configs = create_strategy_configs_data(self.config)
            for strategy_config in strategy_configs:
                self.supabase_client.log_strategy_config(self.session_id, strategy_config)
            # Initialize Supabase error logging handler
            self._init_supabase_error_handler()
            logger.info(f"Session {self.session_id} created successfully")
        except Exception as e:
            logger.error(f"Failed to initialize session: {e}", exc_info=True)
            raise CriticalError(f"Session initialization failed - Supabase required: {e}")
    
    def _init_supabase_error_handler(self):
        """Initialize the Supabase error logging handler with session details"""
        try:
            if not self.supabase_client or not self.session_id:
                logger.info("Skipping Supabase error handler - client or session not available")
                return
            # Find the SupabaseLogHandler in the 'paw' logger
            paw_logger = logging.getLogger('paw')
            supabase_handler = None
            for handler in paw_logger.handlers:
                if hasattr(handler, 'set_session'):
                    supabase_handler = handler
                    break
            if supabase_handler:
                supabase_handler.set_session(self.supabase_client, self.session_id)
                logger.info("Supabase error logging handler initialized")
            else:
                logger.warning("SupabaseLogHandler not found in 'paw' logger")
        except Exception as e:
            logger.error(f"Failed to initialize Supabase error handler: {e}", exc_info=True)

    def _init_aggregation_layer(self):
        """Initializes aggregation layer for market data"""
        # Determine source timeframe from market data mode
        market_data_mode = self.config['engine'].get('market_data_mode', 'bars+quotes')
        if 'bars' in market_data_mode:
            source_timeframe = '1min'
        elif 'trades' in market_data_mode:
            source_timeframe = '1sec'
        else:
            logger.warning(f"Unknown market data mode: {market_data_mode}, defaulting to 1min")
            source_timeframe = '1min'
        self.aggregation_layer = AggregationLayer(
            event_bus=self.event_bus,
            source_timeframe=source_timeframe,
            mode=self.mode
        )
        logger.info(f"Aggregation layer initialized with source timeframe: {source_timeframe}")

    def _init_portfolio(self):
        """Initializes portfolio manager"""
        # Use default broker for portfolio manager (can be changed later if needed)
        default_broker_name = self.config['engine'].get('default_broker', 'alpaca')
        default_broker = self._get_or_create_broker(default_broker_name)
        self.portfolio = PortfolioManager(
            broker=default_broker,
            event_bus=self.event_bus,
            timezone=self.config['engine'].get('reporting_timezone', 'US/Eastern'),
            mode=self.mode,
            supabase_client=self.supabase_client,
            session_id=self.session_id
        )
        logger.info("Portfolio manager initialized")
    
    def _init_strategies(self):
        """Initializes trading strategies"""
        import importlib
        # Get strategies config from engine.yaml
        strategies_config = self.config['engine'].get('strategies', {})
        if not strategies_config:
            raise CriticalError("No strategies configured in engine.yaml")
        strategy_classes = {}
        for strategy_name, strategy_info in strategies_config.items():
            # Skip if not enabled -- redundant but we'll keep it just to be safe
            if not strategy_info.get('enabled', False):
                logger.info(f"Skipping disabled strategy: {strategy_name}")
                continue
            # Dynamically import strategy module if enabled
            try:
                module_name = f"paw.strategies.{strategy_name}"
                class_name = strategy_info.get('class', "")
                if not class_name:
                    raise CriticalError(f"No class specified for strategy {strategy_name}")
                module = importlib.import_module(module_name)
                strategy_class = getattr(module, class_name)
                if not issubclass(strategy_class, StrategyABC):
                    raise ValueError(f"{class_name} is not a valid strategy class")
                strategy_classes[strategy_name] = strategy_class
                logger.info(f"Loaded strategy: {strategy_name} ({class_name})")
            except ImportError as e:
                raise CriticalError(f"Failed to import strategy module '{strategy_name}': {e}")
            except AttributeError as e:
                raise CriticalError(f"Strategy class '{class_name}' not found in module '{module_name}': {e}")
            except Exception as e:
                raise CriticalError(f"Failed to load strategy '{strategy_name}': {e}")
        if not strategy_classes:
            raise CriticalError("No strategies were successfully loaded")
        # Initialize each strategy
        strategy_info = {}
        for strategy_name, strategy_config in self.config['strategies'].items():
            try:
                strategy_type = strategy_config.get('type')
                if strategy_type != strategy_name:
                    logger.warning(f"Strategy type mismatch: {strategy_type} != {strategy_name}")
                if strategy_type not in strategy_classes and strategy_name not in strategy_classes:
                    logger.warning(f"Instructed to not run: {strategy_type}, {strategy_name}")
                    continue
                # Handle strategy wrapper differently - it needs to manage multiple execution brokers
                if strategy_name == 'strategy_wrapper':
                    # Create broker pool for wrapper to use
                    wrapper_brokers = {}
                    for instance in strategy_config.get('instances', []):
                        execution_broker_name = instance.get('execution_broker')
                        if not execution_broker_name:
                            raise CriticalError(f"Strategy wrapper instance missing execution_broker: {instance}")
                        if execution_broker_name not in wrapper_brokers:
                            wrapper_brokers[execution_broker_name] = self._get_or_create_broker(execution_broker_name)
                    # Create strategy wrapper with broker pool
                    strategy : StrategyABC = strategy_classes[strategy_type](
                        strategy_id=strategy_name,
                        config=strategy_config,
                        event_bus=self.event_bus,
                        timezone=self.config['engine'].get('reporting_timezone', 'US/Eastern')
                    )
                    strategy.set_portfolio_manager(self.portfolio)
                    strategy.set_broker(wrapper_brokers)  # Pass broker pool instead of single broker
                    strategy.set_mode(self.mode)
                else:
                    # Regular strategies get single execution broker
                    execution_broker_name = strategy_config.get('execution_broker')
                    if not execution_broker_name:
                        raise CriticalError(f"Strategy {strategy_name} missing execution_broker configuration")
                    execution_broker = self._get_or_create_broker(execution_broker_name)
                    # Create strategy instance
                    strategy : StrategyABC = strategy_classes[strategy_type](
                        strategy_id=strategy_name,
                        config=strategy_config,
                        event_bus=self.event_bus,
                        timezone=self.config['engine'].get('reporting_timezone', 'US/Eastern')
                    )
                    strategy.set_portfolio_manager(self.portfolio)
                    strategy.set_broker(execution_broker)  # Pass specific execution broker
                    strategy.set_mode(self.mode)
                # Pass Supabase client and session ID to strategy
                if self.supabase_client and self.session_id:
                    strategy.set_supabase_client(self.supabase_client, self.session_id)
                # Try to load saved state
                if strategy.load_state():
                    logger.info(f"Restored saved state for strategy {strategy_name}")
                else:
                    logger.info(f"Starting fresh for strategy {strategy_name}")
                self.strategies[strategy_name] = strategy
                logger.info(f"Initialized strategy: {strategy_name} ({strategy_type}) with {execution_broker_name} broker")
                # Store strategy info
                if hasattr(strategy, 'child_strategies'):
                    for child_id, child_strategy in strategy.child_strategies.items():
                        strategy_info[child_id] = {
                            'symbols': getattr(child_strategy, 'symbols', []),
                            'strategy_type': type(child_strategy).__name__
                        }
                else:
                    strategy_info[strategy_name] = {
                        'symbols': getattr(strategy, 'symbols', []),
                        'strategy_type': type(strategy).__name__
                    }
                # Register with aggregation layer
                timeframe = strategy_config.get('market_data_timeframe', '1min')
                from ..strategies.strategy_wrapper import StrategyWrapper
                if isinstance(strategy, StrategyWrapper):
                    strategy.register_with_aggregation_layer(self.aggregation_layer, timeframe)
                else:
                    self.aggregation_layer.register_strategy(
                        strategy_id=strategy_name,
                        strategy=strategy,
                        symbols=strategy.symbols,
                        timeframe=timeframe
                    )
            except Exception as e:
                logger.error(f"Failed to initialize strategy {strategy_name}: {e}", exc_info=True)
                raise
        self.portfolio.set_strategy_info(strategy_info)
        logger.info(f"Successfully loaded {len(strategy_classes)} strategies")
    
    def _get_or_create_broker(self, broker_name: str) -> BrokerABC:
        """Gets existing broker or creates new one on-demand"""
        if broker_name in self.brokers:
            logger.info(f"Found an existing {broker_name.title()} broker to use")
            return self.brokers[broker_name]
        # Create new broker if broker_name is new to self.brokers
        if broker_name == 'alpaca':
            from ..brokers.alpaca import AlpacaBroker
            broker_config = self.config['broker']['alpaca'].copy()
            # In multiheaded system, execution brokers should be in listener mode to receive data from Redis
            broker_config['market_mode'] = 'listener'
            broker = AlpacaBroker(
                config=broker_config,
                event_bus=self.event_bus,
                mode=self.mode
            )
        else:
            raise CriticalError(f"Unsupported broker type: {broker_name}")
        # Connect to broker
        if not broker.connect():
            raise CriticalError(f"Failed to connect to {broker_name} broker")
        # Pool the broker
        self.brokers[broker_name] = broker
        logger.info(f"{broker_name.title()} broker connection established")
        return broker

    def _init_data_hub_client(self):
        """Initializes data hub client and adds required market data brokers"""
        try:
            # Initialize data hub client
            self.data_hub_client = DataHubClient()
            # Collect unique (broker_name, data_feed) combinations from strategies
            broker_feed_combos = set()
            for strategy_name, strategy_config in self.config['strategies'].items():
                if strategy_name == 'strategy_wrapper':
                    # Handle strategy wrapper instances
                    for instance in strategy_config.get('instances', []):
                        market_data_broker = instance.get('market_data_broker')
                        data_feed = instance.get('data_feed')
                        if market_data_broker and data_feed:
                            broker_feed_combos.add((market_data_broker, data_feed))
                        else:
                            raise CriticalError(f"Strategy wrapper instance missing market_data_broker or data_feed: {instance}")
                else:
                    # Handle individual strategies
                    market_data_broker = strategy_config.get('market_data_broker')
                    data_feed = strategy_config.get('data_feed')
                    if market_data_broker and data_feed:
                        broker_feed_combos.add((market_data_broker, data_feed))
                    else:
                        raise CriticalError(f"Strategy {strategy_name} missing market_data_broker or data_feed")
            # Add each unique broker/feed combination to the hub
            # DataHub uses its own broker configuration - no need to pass credentials
            for broker_name, data_feed in broker_feed_combos:
                add_result = self.data_hub_client.add_broker(
                    broker_name=broker_name,
                    data_feed=data_feed
                )  # #UPDATED: Removed API key parameters - DataHub uses its own config
                logger.info(f"ADD_RESULT: {add_result}")
                if add_result is None or add_result.get('status') not in ['added', 'already_exists']:
                    raise CriticalError(f"Failed to add {broker_name}/{data_feed} broker to data hub: {add_result}")
                logger.info(f"Added {broker_name}:{data_feed} broker to data hub")
            logger.info(f"Data hub client initialized with {len(broker_feed_combos)} broker/feed combinations")
        except Exception as e:
            logger.error(f"Failed to initialize data hub client: {e}", exc_info=True)
            raise CriticalError(f"Data hub client initialization failed: {e}")
    
    def _setup_event_handlers(self):
        """Wires up event handlers"""
        self.event_bus.subscribe(MarketEvent, self._on_market_event)
        self.event_bus.subscribe(SignalEvent, self._on_signal_event)
        self.event_bus.subscribe(OrderEvent, self._on_order_event)
        self.event_bus.subscribe(FillEvent, self._on_fill_event)
        self.event_bus.subscribe(TerminalOrderEvent, self._on_terminal_order_event)

    def _on_market_event(self, event: MarketEvent):
        """Routes market data to strategies"""
        try:
            # NOTE: Market events come from data hub, no need to check broker connections anymore
            # Update portfolio equity (unrealized PnL)
            if self.portfolio:
                self.portfolio.update_market_equity(event)
        except Exception as e:
            logger.error(f"Error processing market event: {e}", exc_info=True)
    
    def _on_signal_event(self, event: SignalEvent):
        """Processes trading signals"""
        try:
            self.portfolio.process_signal(event)
        except Exception as e:
            logger.error(f"Failed to process signal: {e}", exc_info=True)
            self.portfolio._log_missed_signal_to_strategy(event, f"Processing exception: {str(e)}")
    
    def _on_order_event(self, event: OrderEvent):
        """Sends orders to broker"""
        try:
            self.portfolio.broker.place_order(event)
        except Exception as e:
            logger.error(f"Failed to place order: {e}", exc_info=True)
    
    def _on_fill_event(self, event: FillEvent):
        """Updates portfolio with fills"""
        try:
            self.portfolio.process_fill(event)
        except Exception as e:
            logger.error(f"Failed to process fill: {e}", exc_info=True)

    def _on_terminal_order_event(self, event: TerminalOrderEvent):
        """Processes terminal order events (cancellations, rejections, expirations)"""
        try:
            self.portfolio.process_terminal_order(event)
        except Exception as e:
            logger.error(f"Failed to process terminal order event: {e}", exc_info=True)

    def subscribe_market_data(self):
        """Subscribes to market data grouped by broker/feed/mode combinations"""
        # Group symbols by (market_data_broker, data_feed, market_data_mode) combinations
        subscription_groups = {}
        for strategy_name, strategy_config in self.config['strategies'].items():
            if strategy_name == 'strategy_wrapper':
                # Handle strategy wrapper instances
                for instance in strategy_config.get('instances', []):
                    market_data_broker = instance.get('market_data_broker', 'alpaca')
                    data_feed = instance.get('data_feed', 'iex')
                    market_data_mode = instance.get('market_data_mode', 'bars')
                    key = (market_data_broker, data_feed, market_data_mode)
                    if key not in subscription_groups:
                        subscription_groups[key] = set()
                    # Add symbols from this instance
                    for symbol_group in instance.get('symbols', []):
                        if isinstance(symbol_group, list):
                            subscription_groups[key].update(symbol_group)
                        else:
                            subscription_groups[key].add(symbol_group)
            else:
                # Handle individual strategies
                market_data_broker = strategy_config.get('market_data_broker', 'alpaca')
                data_feed = strategy_config.get('data_feed', 'iex')
                market_data_mode = strategy_config.get('market_data_mode', 'bars')
                key = (market_data_broker, data_feed, market_data_mode)
                if key not in subscription_groups:
                    subscription_groups[key] = set()
                # Add symbols from this strategy
                if 'symbols' in strategy_config:
                    subscription_groups[key].update(strategy_config['symbols'])
                elif 'symbol' in strategy_config:
                    subscription_groups[key].add(strategy_config['symbol'])
        logger.info(f"Market data subscription groups: {subscription_groups}")
        # Subscribe for each group via data hub client
        if self.data_hub_client:
            for (broker_name, data_feed, market_data_mode), symbols in subscription_groups.items():
                if not symbols:
                    continue
                # Have hub subscribe to the symbols we want (deduplication is handled there)
                subscribe_result = self.data_hub_client.subscribe_symbols(
                    symbols=list(symbols),
                    broker_name=broker_name,
                    data_feed=data_feed,
                    market_data_mode=market_data_mode
                )
                if subscribe_result.get('status') == "subscribed":
                    logger.info(f"Subscribed to market:[symbol]:{broker_name}:{data_feed}:{market_data_mode} channels for {len(symbols)} symbols")
                    # Subscribe to Redis channels on the engine's listener-mode brokers
                    if broker_name in self.brokers:
                        broker = self.brokers[broker_name]
                        try:
                            broker.subscribe_market_data(data_feed, market_data_mode, *symbols)
                        except Exception as e:
                            raise CriticalError(f"Redis channel collection failed for {symbols}")
                        # Start Redis listener thread after all channels are collected for this broker
                        # NOTE: We start the listener only after we gather the subscriptions because .listen() is blocking
                        try:
                            broker.start_redis_listener()
                            logger.info(f"Started Redis listener thread for {broker_name} broker")
                        except Exception as e:
                            logger.error(f"Failed to start Redis listener thread for {broker_name}: {e}")
                            raise CriticalError(f"Redis listener thread startup failed for {broker_name}")
                    else:
                        logger.error(f"{broker_name} is not listed as one of our brokers")
                else:
                    logger.error(f"Failed to subscribe via data hub: {subscribe_result}")
                    raise CriticalError(f"Market data subscription failed for {broker_name}:{data_feed}:{market_data_mode}")
        else:
            logger.warning("Data hub client not available - market data subscription skipped")

    def unsubscribe_market_data(self):
        """Unsubscribes from market data grouped by broker/feed/mode combinations"""
        # Group symbols by (market_data_broker, data_feed, market_data_mode) combinations
        subscription_groups = {}
        for strategy_name, strategy_config in self.config['strategies'].items():
            if strategy_name == 'strategy_wrapper':
                # Handle strategy wrapper instances
                for instance in strategy_config.get('instances', []):
                    market_data_broker = instance.get('market_data_broker', 'alpaca')
                    data_feed = instance.get('data_feed', 'iex')
                    market_data_mode = instance.get('market_data_mode', 'bars')
                    key = (market_data_broker, data_feed, market_data_mode)
                    if key not in subscription_groups:
                        subscription_groups[key] = set()
                    # Add symbols from this instance
                    for symbol_group in instance.get('symbols', []):
                        if isinstance(symbol_group, list):
                            subscription_groups[key].update(symbol_group)
                        else:
                            subscription_groups[key].add(symbol_group)
            else:
                # Handle individual strategies
                market_data_broker = strategy_config.get('market_data_broker', 'alpaca')
                data_feed = strategy_config.get('data_feed', 'iex')
                market_data_mode = strategy_config.get('market_data_mode', 'bars')
                key = (market_data_broker, data_feed, market_data_mode)
                if key not in subscription_groups:
                    subscription_groups[key] = set()
                # Add symbols from this strategy
                if 'symbols' in strategy_config:
                    subscription_groups[key].update(strategy_config['symbols'])
                elif 'symbol' in strategy_config:
                    subscription_groups[key].add(strategy_config['symbol'])
        # Unsubscribe engine brokers from Redis channels only (leave DataHub subscriptions active)
        for (broker_name, data_feed, market_data_mode), symbols in subscription_groups.items():
            if not symbols:
                continue
            if broker_name in self.brokers:
                broker = self.brokers[broker_name]
                try:
                    broker.unsubscribe_market_data(data_feed, market_data_mode, *symbols)
                    logger.info(f"Engine broker {broker_name} unsubscribed from Redis channels for {len(symbols)} symbols")
                except Exception as e:
                    logger.error(f"Error unsubscribing engine broker from Redis channels: {e}")
            else:
                logger.warning(f"Broker {broker_name} not found in engine brokers")
        logger.info("Note: DataHub subscriptions remain active (possibly) for other engine instances")
        logger.info("Unsubscribed from all market data feeds")

    def on_market_open(self):
        """Called when market opens"""
        logger.info(f"Market opened - {dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        self.eod_close_triggered = False
        for strategy in self.strategies.values():
            strategy.resume()
            logger.info(f"Resume strategy: {strategy.strategy_id}")
        self.subscribe_market_data()

    def on_market_close(self):
        """Called when market closes"""
        logger.info(f"Market closed - {dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        # Clear any pending incomplete bars to avoid stale emission next day
        if self.aggregation_layer:
            logger.info("Clearing pending incomplete bars at market close...")
            self.aggregation_layer.clear_pending_bars()
        # Save strategy states at market close
        logger.info("Saving strategy states at market close...")
        for strategy in self.strategies.values():
            strategy.save_state()
        # Save performance state at market close
        if self.portfolio:
            logger.info("Saving per-strategy performance state at market close...")
            self.portfolio.performance.save_state()
        # Pause all strategies
        for strategy in self.strategies.values():
            strategy.pause()
        # Unsubscribe from market data
        self.unsubscribe_market_data()

    def on_approaching_close(self, minutes_until_close: float):
        """Called when approaching market close"""
        eod_buffer_minutes = self.config['engine'].get('eod_close_buffer_minutes', 15)
        if minutes_until_close <= eod_buffer_minutes and not self.eod_close_triggered:
            logger.info(f"Triggering EOD position close - market closes in {minutes_until_close:.1f} minutes")
            self._handle_eod_close()
            self.eod_close_triggered = True
            
    def _handle_eod_close(self):
        """Handles EOD position closing"""
        try:
            # Skip if EOD closing is disabled in config
            if not self.config['engine'].get('eod_close_positions', True):
                logger.info("EOD position closing is disabled in config")
                return
            # Get current positions and filter to only engine-managed symbols
            tracked_symbols = self._get_tracked_symbols()
            positions = self.portfolio.broker.get_positions()
            # Filter to only tracked symbols with non-zero positions
            open_positions = {
                k: v for k, v in positions.items() 
                if v.get('qty', 0) != 0 and k in tracked_symbols
            }
            # Log what we're ignoring
            untracked_positions = {
                k: v for k, v in positions.items() 
                if v.get('qty', 0) != 0 and k not in tracked_symbols
            }
            if untracked_positions:
                logger.info(f"Ignoring untracked positions at EOD (manual trades?): {untracked_positions}")
            if not open_positions:
                logger.info("No engine-managed positions to close at EOD")
                return
            logger.info(f"Closing engine-managed positions at EOD: {open_positions}")
            # Let each strategy close its own positions
            for strategy in self.strategies.values():
                strategy.force_eod_close()
            # Wait a bit for strategies to process
            time.sleep(30)
            # Fallback cleanup for any remaining tracked positions only
            remaining_positions = self.portfolio.broker.get_positions()
            remaining_tracked_open = {
                k: v for k, v in remaining_positions.items() 
                if v.get('qty', 0) != 0 and k in tracked_symbols
            }
            if remaining_tracked_open:
                logger.warning(f"Fallback: Force closing remaining tracked positions: {remaining_tracked_open}")
                self._force_close_remaining_positions(remaining_tracked_open)
            else:
                logger.info("All tracked positions closed successfully at EOD")
        except Exception as e:
            logger.error(f"Error handling EOD close: {e}", exc_info=True)

    def _get_tracked_symbols(self) -> set:
        """Gets all symbols tracked by engine strategies"""
        tracked_symbols = set()
        for strategy_name, strategy_config in self.config['strategies'].items():
            if strategy_name == 'strategy_wrapper':
                # Handle strategy wrapper instances
                for instance in strategy_config.get('instances', []):
                    for symbol_group in instance.get('symbols', []):
                        if isinstance(symbol_group, list):
                            tracked_symbols.update(symbol_group)
                        else:
                            tracked_symbols.add(symbol_group)
            else:
                # Handle individual strategies
                if 'symbols' in strategy_config:
                    tracked_symbols.update(strategy_config['symbols'])
                elif 'symbol' in strategy_config:
                    tracked_symbols.add(strategy_config['symbol'])
        return tracked_symbols

    def _force_close_remaining_positions(self, open_positions: dict[str, Decimal]):
        """Force closes any remaining open positions at EOD"""
        for symbol, position in open_positions.items():
            try:
                qty = position.get('qty', 0)
                if qty != 0:
                    order_id = self.portfolio.order_id_generator.generate()
                    client_order_id = f"{order_id}~eod_fallback~0.0"
                    side = OrderSide.SELL if qty > 0 else OrderSide.BUY_TO_COVER
                    order_event = OrderEvent(
                        order_id=order_id,
                        client_order_id=client_order_id,
                        strategy_id='eod_fallback',
                        symbol=symbol,
                        side=side,
                        qty=abs(qty),
                        order_type=OrderType.MARKET,
                        metadata={'reason': 'EOD fallback close'}
                    )
                    self.event_bus.publish(order_event)
                    logger.info(f"Force closing position for {symbol} with order ID {order_id}")
            except Exception as e:
                logger.error(f"Failed to force close position for {symbol}: {e}", exc_info=True)
    
    def run_once(self) -> bool:
        """Process events once with out blocking - returns True if we should continue"""
        if not self.running:
            return False
        try:
            current_time = time.time()
            # Heartbeat every 30 seconds
            if current_time - self._last_heartbeat > 30:
                self.heartbeat()
                self._last_heartbeat = current_time
            # Check event queue health
            queue_size = self.event_bus.get_queue_size()
            if queue_size > 5000:
                logger.warning(f"Event queue building up: {queue_size} events")
            elif queue_size > 10000:
                logger.error(f"Event queue critical: {queue_size} events - may need restart")
            return True
        except Exception as e:
            logger.error(f"Error in run_once: {e}", exc_info=True)
            raise

    def heartbeat(self):
        """Checks system health"""
        try:
            # Check all broker connections
            any_market_open = False
            for broker_name, broker in self.brokers.items():
                connection_status = broker.ensure_connection()
                if connection_status == 1:
                    logger.info(f"{broker_name} broker reconnected - resubscribing to market data")
                    self.subscribe_market_data()
                elif connection_status == -1:
                    logger.error(f"Failed to maintain {broker_name} broker connection - shutting down engine")
                    self.shutdown()
                    return
                # Check if this broker's market is open
                if broker.is_market_open():
                    any_market_open = True
            if any_market_open:
                # Basic system health checks
                positions = self.portfolio.get_positions() # NOTE: THIS IS PORTFOLIO'S GET POSITIONS NOT BROKERS
                positions = {k: v for k, v in positions.items() if v != Decimal('0')} # Filter out zero-quantity positions
                queue_size = self.event_bus.get_queue_size()
                # Log basic status
                logger.info(f"Heartbeat - Positions: {len(positions)} @ {','.join(positions.keys())}, "
                            f"Event queue size: {queue_size}")
                # Check for any strategies that have stopped unexpectedly
                for strategy_id, strategy in self.strategies.items():
                    if not strategy._running:
                        logger.warning(f"Strategy {strategy_id} is not running")
                # Basic memory/performance check
                memory_pct = psutil.virtual_memory().percent
                cpu_pct = psutil.cpu_percent()
                if memory_pct > 85:
                    logger.warning(f"High memory usage: {memory_pct}%")
                # Log heartbeat to Supabase
                if self.supabase_client and self.session_id:
                    heartbeat_data = {
                        'timestamp': dt.datetime.now(dt.timezone.utc).isoformat(),
                        'cpu_usage_percent': cpu_pct,
                        'memory_usage_mb': int(psutil.virtual_memory().used / (1024 * 1024)),
                        'disk_usage_percent': psutil.disk_usage('/').percent,
                        'queue_size': queue_size,
                        'active_strategies_count': len([s for s in self.strategies.values() if s._running]),
                        'pending_orders_count': len(getattr(self.portfolio, 'pending_orders', {})),
                        'positions_count': len(positions),
                        'broker_connection_status': 'connected' if all(b.is_connected() for b in self.brokers.values()) else 'partial',
                        'market_data_lag_seconds': 0  # TODO: implement market data lag calculation
                    }
                    self.supabase_client.log_heartbeat(self.session_id, heartbeat_data)
            else:
                logger.info("Shhhhh... Still supposed to be asleep")
        except Exception as e:
            logger.error(f"Error during heartbeat: {e}", exc_info=True)
            # If critical error occurs, shutdown the engine
            if isinstance(e, CriticalError):
                logger.critical("Critical error occurred - shutting down engine")
                self.shutdown()
                return
            
    def shutdown(self):
        """Shuts down system"""
        if self._is_shutting_down:
            logger.warning("Shutdown already in progress")
            return
        self._is_shutting_down = True
        logger.info("Shutting down trading engine...")
        self.running = False
        try:
            # Cancel all pending orders on all brokers
            for broker_name, broker in self.brokers.items():
                if broker.is_connected():
                    logger.info(f"Cancelling all pending orders on {broker_name}...")
                    broker.cancel_all_orders()
            # Stop strategies
            logger.info("Stopping strategies...")
            for strategy in self.strategies.values():
                strategy.shutdown()
            # Save aggregation layer
            if self.aggregation_layer:
                logger.info("Saving aggregation layer state...")
                self.aggregation_layer.save_state()
            # Shutdown portfolio
            logger.info("Shutting down portfolio manager...")
            if self.portfolio:
                self.portfolio.shutdown()
            # Stop event bus 
            logger.info("Stopping event bus...")
            self.event_bus.stop()
            # Disconnect all brokers
            for broker_name, broker in self.brokers.items():
                logger.info(f"Disconnecting {broker_name} broker...")
                broker.disconnect()
            # Close session and shutdown Supabase client
            if self.supabase_client and self.session_id:
                logger.info("Closing trading session...")
                # Update session end time and status
                session_end_time = dt.datetime.now(dt.timezone.utc)
                duration_seconds = int((session_end_time - self.session_start_time).total_seconds()) if self.session_start_time else 0
                self.supabase_client.update_session_status(
                    self.session_id, 
                    status='stopped',
                    session_end=session_end_time.isoformat(),
                    session_duration_seconds=duration_seconds,
                    trade_count=self.portfolio.performance.trade_count,
                    end_reason='user_stop'
                )
                # Shutdown the client 
                self.supabase_client.shutdown() # This flushes pending writes so we do it after everything else has already disconnected
            logger.info("Trading engine shutdown complete")
        except Exception as e:
            logger.error(f"Error during shutdown: {e}", exc_info=True)

def main():
    engine = PAWEngine(CONFIG_PATH)
    try:
        engine.initialize()
        engine.run()
    except Exception as e:
        logger.error(f"Engine failed: {e}", exc_info=True)
        return 1
    return 0

if __name__ == '__main__':
    exit(main())