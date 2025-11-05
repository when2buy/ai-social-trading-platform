"""
Centralized Redis-based market data distribution service
@author: Enrico

To send commands to this hub from a remote engine instance, send a JSON message to the 'hub:commands' channel that looks like this:
    {
        "request_id": "uuid",
        "action": "add_broker|subscribe|unsubscribe|status|list_brokers|list_subscriptions",
        "broker_name": "alpaca",
        "data_feed": "sip|iex|crypto",
        "symbols": ["SPY", "AAPL"],
        "mode": "bars|trades|quotes|bars+quotes|trades+quotes"
    }
    
Note: DataHub uses its own broker configurations from config/brokers.yaml - engines don't need to provide API credentials.

This hub will then send JSON responses back to the "hub:responses" channel in the following format:
    {
        "request_id": "matching-request-id",
        "status": "success|error",
        "result": {...} | null,
        "error": "error message if status=error"
    }

After, engine instances can access their desired market data straem via the channel format: 
    market:{symbol}:{broker}:{feed}:{mode}

Examples of possible channels:
- market:SPY:alpaca:sip:trades
- market:QQQ:alpaca:sip:bars+quotes
- market:BTC/USD:alpaca:crypto:bars
- market:NQ:ibkr:pro:quotes

TODO: Add Redis authentication/security for production use
"""

import json
import logging
import signal
import threading
import time
import uuid
import pickle
import datetime as dt
from pathlib import Path
from typing import Dict, List, Tuple, NamedTuple
from decimal import Decimal

import redis

from ..brokers.base import BrokerABC
from ..brokers.enums import BrokerType, DataFeed, MarketDataMode
from ..brokers.alpaca.broker import AlpacaBroker
from ..core.events import MarketEvent
from ..utils.config_loader import load_config  # #UPDATED: Add config loader

class Subscription(NamedTuple):
    broker: BrokerType
    feed: DataFeed
    symbol: str
    mode: MarketDataMode

class DataHub:
    def __init__(self, redis_host: str = 'localhost', redis_port: int = 6379, config_path: Path = None):
        self.logger = logging.getLogger(__name__)
        self.redis_host = redis_host
        self.redis_port = redis_port
        # Load broker configurations from config path
        self.config_path = config_path or Path('config')  # #UPDATED: Add config path
        self.broker_configs = self._load_broker_configs()  # #UPDATED: Load broker configs
        # Redis connection - used to listen to and respond in the command channel
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        self.command_subscriber = None
        self.command_thread = None
        # Broker instances 
        self.brokers: Dict[Tuple[BrokerType, DataFeed], BrokerABC] = {}
        # Subscription tracking (allows multiple brokers per symbol)
        self.subscriptions: List[Subscription] = []
        self.running = False
        self.shutdown_event = threading.Event()
        # Forward filling
        self.forward_fill_enabled = True
        self.forward_fill_grace_seconds = 10
        self.forward_fill_timer = None
        # Logging
        self.logger.info("Market data hub initialized")
        self.logger.info(f"Redis: {redis_host}:{redis_port}")
        self.logger.info(f"Config path: {self.config_path}")  # #UPDATED: Log config path
    
    def _load_broker_configs(self) -> Dict:
        """Loads broker configurations from config file"""
        try:
            broker_config_path = self.config_path / 'brokers.yaml'
            if not broker_config_path.exists():
                self.logger.warning(f"Broker config not found at {broker_config_path}")
                return {}
            configs = load_config(broker_config_path)
            self.logger.info(f"Loaded broker configs for: {list(configs.keys())}")
            return configs
        except Exception as e:
            self.logger.error(f"Failed to load broker configs: {e}")
            return {}
    
    def start(self):
        """Starts the market data hub and command listener"""
        self.logger.info("Starting Market Data Hub...")
        self.running = True
        # Set up signal handlers for graceful shutdown (only in main thread)
        try:
            if threading.current_thread() is threading.main_thread():
                signal.signal(signal.SIGINT, self._signal_handler)
                signal.signal(signal.SIGTERM, self._signal_handler)
            else:
                self.logger.info("Running in background thread - skipping signal handlers")
        except ValueError as e:
            self.logger.warning(f"Could not set up signal handlers: {e}")
        # Start forward fill timer
        if self.forward_fill_enabled:
            self._schedule_forward_fill_check()
            self.logger.info("Start forward fill timer")
        # Start command listener
        try:
            self._start_command_listener()
            self.logger.info("Market Data Hub started successfully")
            self.logger.info(f"Ready to accept commands on 'hub:commands' channel")            
            # Keep the main thread alive; NOTE: this is blocking
            while self.running and not self.shutdown_event.is_set():
                time.sleep(1)
        except Exception as e:
            self.logger.error(f"Fatal error in Market Data Hub: {e}")
            raise
        finally:
            self._cleanup()

    def _start_command_listener(self):
        """Starts listening for commands on Redis channel"""
        try:
            self.command_subscriber = self.redis_client.pubsub()
            self.command_subscriber.subscribe('hub:commands')
            # Start command processing thread
            self.command_thread = threading.Thread(target=self._process_commands, daemon=True)
            self.command_thread.start()
            self.logger.info("Command listener started on 'hub:commands' channel")
        except Exception as e:
            self.logger.error(f"Failed to start command listener: {e}")
            raise
    
    def _process_commands(self):
        """Processes incoming commands from Redis"""
        self.logger.info("Command processor started")
        try:
            for message in self.command_subscriber.listen():
                if message['type'] == 'message':
                    try:
                        command = json.loads(message['data'])
                        self.logger.info(f"Received command: {command}")
                        self._handle_command(command)
                    except json.JSONDecodeError as e:
                        self.logger.error(f"Invalid JSON in command: {message['data']} - {e}")
                    except Exception as e:
                        self.logger.error(f"Error processing command: {e}")
        except Exception as e:
            self.logger.error(f"Command processor error: {e}")
    
    def _handle_command(self, command: Dict):
        """Routes commands to appropriate handlers"""
        request_id = command.get('request_id', str(uuid.uuid4()))
        action = command.get('action')
        try:
            if action == 'add_broker':
                result = self._cmd_add_broker(command)
            elif action == 'subscribe':
                result = self._cmd_subscribe(command)
            elif action == 'unsubscribe':
                result = self._cmd_unsubscribe(command)
            elif action == 'status':
                result = self._cmd_status(command)
            elif action == 'list_brokers':
                result = self._cmd_list_brokers(command)
            elif action == 'list_subscriptions':
                result = self._cmd_list_subscriptions(command)
            elif action == 'dev_inject_latest_bar':
                result = self._cmd_dev_inject_latest_bar(command)
            else:
                raise ValueError(f"Unknown action: {action}")
            # Send success response
            response = {
                'request_id': request_id,
                'status': 'success',
                'result': result
            }
        except Exception as e:
            # Send error response
            self.logger.error(f"Command '{action}' failed: {e}")
            response = {
                'request_id': request_id,
                'status': 'error',
                'error': str(e)
            }
        # Publish response
        try:
            self.redis_client.publish('hub:responses', json.dumps(response))
            self.logger.info(f"Sent response: {response}")
        except Exception as e:
            self.logger.error(f"Failed to publish response: {e}")
    
    def _cmd_add_broker(self, command: Dict) -> Dict:
        """Handles add_broker command using DataHub's own broker configs"""
        broker_name = BrokerType(command['broker_name'])
        data_feed = DataFeed(command['data_feed'])
        broker_key = (broker_name, data_feed)
        # Check if broker already exists (deduplication)
        if broker_key in self.brokers:
            self.logger.info(f"Broker {broker_name.value}:{data_feed.value} already exists, skipping")
            return {
                'status': 'already_exists',
                'broker_name': broker_name.value,
                'data_feed': data_feed.value
            }
        # Only support Alpaca for now
        if broker_name != BrokerType.ALPACA:
            raise ValueError(f"Unsupported broker name: {broker_name.value}")
        # Get broker config from DataHub's own configuration
        if 'alpaca' not in self.broker_configs:
            raise ValueError(f"No Alpaca broker configuration found in DataHub config")
        alpaca_config = self.broker_configs['alpaca']
        try:
            # Use DataHub's broker config with client mode for Redis publishing
            config = {
                'api_key': alpaca_config['api_key'],
                'secret_key': alpaca_config['secret_key'],
                'broker_name': 'alpaca',
                'market_mode': 'client',
                'data_feed': data_feed.value,
                'redis_host': self.redis_host,
                'redis_port': self.redis_port,
                'paper': alpaca_config.get('paper', True),  # #UPDATED: Use config's paper mode setting
                'commission_rate': alpaca_config.get('commission_rate', 0.0)
            }
            # Create broker in client mode (no EventBus needed since it publishes to Redis)
            broker = AlpacaBroker(config=config, event_bus=None, mode='paper')
            # Connect broker immediately
            broker.connect()
            self.brokers[broker_key] = broker
            self.logger.info(f"Added and connected Alpaca broker with {data_feed.value} feed using DataHub config")
            return {
                'status': 'added',
                'broker_name': broker_name.value,
                'data_feed': data_feed.value
            }
        except Exception as e:
            self.logger.error(f"Failed to add Alpaca broker with {data_feed.value} feed: {e}")
            raise
    
    def _cmd_subscribe(self, command: Dict) -> Dict:
        """Handles subscribe command with deduplication"""
        broker_name = BrokerType(command['broker_name'])
        data_feed = DataFeed(command['data_feed'])
        symbols = command['symbols']
        market_data_mode = MarketDataMode(command['market_data_mode'])
        broker_key = (broker_name, data_feed)
        if broker_key not in self.brokers:
            raise ValueError(f"The combination ({broker_name.value}, {data_feed.value}) is not one of our brokers. Available: {list(self.brokers.keys())}")
        broker = self.brokers[broker_key]
        new_symbols = [s for s in symbols if Subscription(broker_name, data_feed, s, market_data_mode) not in self.subscriptions]
        redundant_symbols = list(set(symbols) - set(new_symbols))
        if redundant_symbols:
            self.logger.info(f"Already subscribed to the following symbols: {redundant_symbols}")
        if new_symbols:
            try:
                broker.subscribe_market_data(data_feed.value, market_data_mode.value, *new_symbols)
                # Add Subscription objects to tracking list
                for symbol in new_symbols:
                    subscription = Subscription(broker_name, data_feed, symbol, market_data_mode)
                    self.subscriptions.append(subscription)
                self.logger.info(f"Successfully subscribed to the following symbols: {new_symbols}")
            except Exception as e:
                self.logger.error(f"Error subscribing to market data for {new_symbols}: {e}")
        return {
            'status': 'subscribed',
            'added': new_symbols,
            'skipped': redundant_symbols,
            'broker_name': broker_name.value,
            'data_feed': data_feed.value,
            'market_data_mode': market_data_mode.value
        }
    
    def _cmd_unsubscribe(self, command: Dict) -> Dict:
        """Handles unsubscribe command"""
        broker_name = BrokerType(command['broker_name'])
        data_feed = DataFeed(command['data_feed'])
        symbols = command['symbols']
        market_data_mode = MarketDataMode(command['market_data_mode'])
        broker_key = (broker_name, data_feed)
        removed = []
        not_found = []
        # Find symbols to unsubscribe from our tracking
        for symbol in symbols:
            subscription = Subscription(broker_name, data_feed, symbol, market_data_mode)
            if subscription in self.subscriptions:
                self.subscriptions.remove(subscription)
                removed.append(symbol)
            else:
                not_found.append(symbol)
                self.logger.info(f"Subscription not found: {symbol} via {broker_name.value}:{data_feed.value}:{market_data_mode.value}")
        # Actually unsubscribe from broker's stream if we have removed symbols
        if removed and broker_key in self.brokers:
            broker = self.brokers[broker_key]
            if hasattr(broker.connection, 'stream_client') and broker.connection.stream_client:
                try:
                    # Use alpaca-py's unsubscribe methods based on mode
                    if 'bars' in market_data_mode.value:
                        broker.connection.stream_client.unsubscribe_bars(*removed)
                        self.logger.info(f"Unsubscribed from bars for {removed}")
                    if 'trades' in market_data_mode.value:
                        broker.connection.stream_client.unsubscribe_trades(*removed)
                        self.logger.info(f"Unsubscribed from trades for {removed}")
                    if 'quotes' in market_data_mode.value:
                        broker.connection.stream_client.unsubscribe_quotes(*removed)
                        self.logger.info(f"Unsubscribed from quotes for {removed}")
                except Exception as e:
                    self.logger.error(f"Error unsubscribing from broker stream for {removed}: {e}")
                    # Don't fail the entire unsubscribe operation
            else:
                self.logger.warning(f"No stream_client available for {broker_name.value}:{data_feed.value}")
        return {
            'status': 'unsubscribed',
            'removed': removed,
            'not_found': not_found,
            'broker_name': broker_name.value,
            'data_feed': data_feed.value,
            'market_data_mode': market_data_mode.value
        }
    
    def _cmd_status(self, command: Dict) -> Dict:
        """Handles status command"""
        symbols = list(set(sub.symbol for sub in self.subscriptions))
        brokers = [[b.value, f.value] for b, f in self.brokers.keys()]  # #UPDATED: Use lists instead of tuples for JSON compatibility
        return {
            'running': self.running,
            'brokers': brokers,
            'subscriptions': len(self.subscriptions),
            'unique_symbols': len(symbols),
            'symbols': symbols
        }
    
    def _cmd_list_brokers(self, command: Dict) -> Dict:
        """Handles list_brokers command"""
        brokers = []
        for (broker_name, data_feed), broker_instance in self.brokers.items():
            brokers.append({
                'broker_name': broker_name.value,
                'data_feed': data_feed.value,
                'connected': broker_instance.is_connected() if hasattr(broker_instance, 'is_connected') else 'unknown'
            })
        return {
            'brokers': brokers,
            'count': len(brokers)
        }
    
    def _cmd_list_subscriptions(self, command: Dict) -> Dict:
        """Handles list_subscriptions command"""
        subscriptions = []
        for sub in self.subscriptions:
            subscriptions.append({
                'symbol': sub.symbol,
                'broker_name': sub.broker.value,
                'data_feed': sub.feed.value,
                'mode': sub.mode.value
            })
        return {
            'subscriptions': subscriptions,
            'count': len(subscriptions)
        }
    
    def _cmd_dev_inject_latest_bar(self, command: Dict) -> Dict:
        """TESTING ONLY: Inject test bar data into latest_bars for forward fill testing"""
        broker_name = BrokerType(command['broker_name'])
        data_feed = DataFeed(command['data_feed'])
        symbol = command['symbol']
        bar_data = command['bar_data']
        broker_key = (broker_name, data_feed)
        if broker_key not in self.brokers:
            raise ValueError(f"Broker {broker_name.value}:{data_feed.value} not found")
        broker = self.brokers[broker_key]
        timestamp_str = bar_data['timestamp']
        if isinstance(timestamp_str, str):
            timestamp = dt.datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
        else:
            timestamp = timestamp_str
        broker.latest_bars[symbol] = {
            'px_last': Decimal(str(bar_data['px_last'])),
            'px_volume': Decimal(str(bar_data['px_volume'])),
            'timestamp': timestamp
        }
        self.logger.info(f"TESTING: Injected latest_bar for {symbol} @ ${bar_data['px_last']} at {timestamp}")
        return {
            'status': 'injected',
            'symbol': symbol,
            'broker_name': broker_name.value,
            'data_feed': data_feed.value,
            'bar_data': {
                'px_last': str(bar_data['px_last']),
                'px_volume': str(bar_data['px_volume']),
                'timestamp': timestamp.isoformat()
            }
        }
    
    def _signal_handler(self, signum, _):
        """Handles shutdown signals"""
        self.logger.info(f"Received signal {signum}, shutting down...")
        self.running = False
        self.shutdown_event.set()
    
    def _cleanup(self):
        """Clean shutdown"""
        self.logger.info("Cleaning up Market Data Hub...")
        # Cancel forward fill timer
        if self.forward_fill_timer:
            self.forward_fill_timer.cancel()
            self.forward_fill_timer = None
            self.logger.info("Cancelled forward fill timer")
        # Disconnect all brokers
        for broker_name, broker in self.brokers.items():
            try:
                broker.disconnect()
                self.logger.info(f"Disconnected from {broker_name}")
            except Exception as e:
                self.logger.error(f"Error disconnecting from {broker_name}: {e}")
        self.logger.info("Market Data Hub shutdown complete")

    #==== FORWARD FILLING
    
    def _schedule_forward_fill_check(self):
        """Global scheduler that checks every minute which (if any) bar channels are lagging from self.subscriptions"""
        if not self.forward_fill_enabled or not self.running:
            return
        # Cancel any existing timer
        if self.forward_fill_timer:
            self.forward_fill_timer.cancel()
        # Calculate next minute + grace seconds
        now = dt.datetime.now(dt.timezone.utc)
        next_minute = now.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
        target_time = next_minute + dt.timedelta(seconds=self.forward_fill_grace_seconds)
        delay_seconds = (target_time - now).total_seconds()
        if delay_seconds > 0:
            self.forward_fill_timer = threading.Timer(
                delay_seconds,
                self._check_and_reschedule
            )
            self.forward_fill_timer.daemon = True
            self.forward_fill_timer.start()
            self.logger.info(f"Scheduled forward fill check in {delay_seconds:.1f} seconds")
    
    def _check_and_reschedule(self):
        """Checks for missing bars and schedule next check"""
        try:
            self._forward_fill_missing_bars()
        except Exception as e:
            self.logger.error(f"Error in forward fill check: {e}")
        finally:
            # Always reschedule the next check
            self._schedule_forward_fill_check()

    def _forward_fill_missing_bars(self):
        """Forward fills missing bars for all active bar subscriptions"""
        if not self.forward_fill_enabled or not self.subscriptions:
            return
        bar_subscriptions = [sub for sub in self.subscriptions if 'bars' in sub.mode.value]
        if not bar_subscriptions:
            return
        current_time = dt.datetime.now(dt.timezone.utc)
        current_minute = current_time.replace(second=0, microsecond=0)
        expected_latest_source_ts = current_minute - dt.timedelta(minutes=1)  # What the latest bar should represent
        # NOTE: we subtract by one minute because the bar that comes at 9:31AM has source_ts 9:30:00AM since it represents 9:30:00-9:30:59AM bar
        for subscription in bar_subscriptions:
            try:
                broker_key = (subscription.broker, subscription.feed)
                broker = self.brokers.get(broker_key)
                if not broker:
                    self.logger.warning(f"No broker found for {broker_key} - skipping forward fill")
                    continue
                # Get latest bar data for this symbol
                latest_bar = broker.latest_bars.get(subscription.symbol, {})
                if not latest_bar:
                    self.logger.warning(f"Cannot check if we need a synthetic bar for {subscription.symbol} as it has no previous bar data")
                    continue  # No previous bar data, can't forward fill
                last_bar_time = latest_bar['timestamp']
                # Check if we're missing the expected latest bar
                if last_bar_time < expected_latest_source_ts:
                    self._create_foward_fill_synthetic_bar(broker, subscription, expected_latest_source_ts)
            except Exception as e:
                self.logger.error(f"Error forward filling for {subscription}: {e}")
                continue

    def _create_foward_fill_synthetic_bar(self, broker: AlpacaBroker, subscription: Subscription, synthetic_timestamp: dt.datetime):
        """Creates synthetic bar by forward filling previous bar"""
        symbol, broker_name, data_feed, market_data_mode = subscription.symbol, subscription.broker, subscription.feed, subscription.mode
        channel = f"market:{symbol.lower()}:{broker_name.value}:{data_feed.value}:{market_data_mode.value}"
        if market_data_mode not in [MarketDataMode.BARS, MarketDataMode.BARS_QUOTES]:
            self.logger.warning(f"Received a request to forward fill non-bar market data for channel {channel}. Ignoring...")
            return
        latest_bar = broker.latest_bars.get(symbol, {})
        if not latest_bar:
            self.logger.warning(f"Cannot create synthetic bar for {symbol} as it has no previous bar data")
            return
        last_price = latest_bar['px_last']
        if market_data_mode == MarketDataMode.BARS:
            market_event = MarketEvent(
                symbol=symbol,
                source_ts=synthetic_timestamp,
                px_last=last_price,
                px_volume=Decimal('0'),
                px_open=last_price,
                px_close=last_price,
                px_high=last_price,
                px_low=last_price,
                metadata={'synthetic': True, 'reason': f'no valid trades on {synthetic_timestamp}'}
            )
        elif market_data_mode == MarketDataMode.BARS_QUOTES:
            latest_quote = broker.latest_quotes.get(symbol, {})
            if latest_quote and (synthetic_timestamp - latest_quote['timestamp']).total_seconds() < 60:
                bid_price = latest_quote['bid']
                ask_price = latest_quote['ask']
                bid_size = latest_quote['bid_size']
                ask_size = latest_quote['ask_size']
            else: # Estimate 1bps
                spread = last_price * Decimal('0.0001')
                bid_price = last_price - spread / 2
                ask_price = last_price + spread / 2
                bid_size = Decimal('0')
                ask_size = Decimal('0')
            market_event = MarketEvent(
                symbol=symbol,
                source_ts=synthetic_timestamp,
                px_last=last_price,
                px_volume=Decimal('0'),
                px_open=last_price,
                px_close=last_price,
                px_high=last_price,
                px_low=last_price,
                bid_price=bid_price,
                ask_price=ask_price,
                bid_size=bid_size,
                ask_size=ask_size,
                metadata={'synthetic': True, 'reason': f'no valid trades on {synthetic_timestamp}'}
            )
        # Publish to Redis channel
        try:
            serialized_event = pickle.dumps(market_event)
            self.redis_client.publish(channel, serialized_event)
            self.logger.info(f"Published synthetic bar for {symbol} @ ${last_price} to {channel}")
        except Exception as e:
            self.logger.error(f"Failed to publish synthetic bar for {symbol}: {e}")
