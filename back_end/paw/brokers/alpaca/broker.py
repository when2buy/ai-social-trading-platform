"""
Alpaca broker implementation for PAW system
@author: Enrico

NOTE: qty for positions are signed, while qty for orders, fills, etc. are left unsigned
NOTE: https://docs.alpaca.markets/docs/market-data-faq contains market data quirks
"""

import logging
from logging.handlers import TimedRotatingFileHandler
from typing import Dict, Any, Optional, Set
from decimal import Decimal
import threading
import datetime as dt
import time
import pickle
import socket

import redis

from ..base import BrokerABC
from .connection import AlpacaConnector
from .execution import AlpacaExecutor
from ...core.events import MarketEvent, OrderEvent, FillEvent, OrderSide, OrderStatus, TerminalOrderEvent
from ...core.event_bus import EventBus
from ...utils.env_path import ORDERS_LOG_PATH, log_namer

from alpaca.trading.models import TradeUpdate, Order
from alpaca.data.models import Trade, Bar, Quote
from alpaca.trading.enums import OrderSide as AlpacaOrderSide

class AlpacaBroker(BrokerABC):

    def __init__(self, config: Dict[str, Any], event_bus: EventBus, mode: str = 'paper'):
        super().__init__(event_bus)
        self.mode = mode
        self.config = config
        self.logger = logging.getLogger(__name__)
        # Market data configuration
        # Modes: 'direct' (Alpaca→EventBus), 'client' (Alpaca→Redis), 'listener' (Redis→EventBus)
        self.market_mode = config.get('market_mode', 'listener')
        # Set up connection
        self.connection = AlpacaConnector(
            api_key=config.get('api_key', ''),
            secret_key=config.get('secret_key', ''),
            paper=(self.mode != 'live'),
            data_feed=config.get('data_feed', 'iex'),
            market_mode=self.market_mode
        )
        self.commission_rate = Decimal(config.get('commission_rate', '0.0'))
        self.executor = AlpacaExecutor(self.connection)
        if self.market_mode != 'client':
            # Initialize account stream for order updates 
            from alpaca.trading.stream import TradingStream
            self.trading_stream = TradingStream(
                api_key=config.get('api_key'),
                secret_key=config.get('secret_key'),
                paper=(self.mode != 'live')
            )
            # Initialize logger 
            self.trade_update_logger = logging.getLogger('tradeupdates')
            filename = ORDERS_LOG_PATH / self.mode / "tradeupdates.log"
            filename.parent.mkdir(parents=True, exist_ok=True)
            if not filename.exists():
                filename.touch(exist_ok=True)
            update_handler = TimedRotatingFileHandler(
                filename=filename,
                when='midnight',
                interval=1,
                backupCount=30,
                encoding='utf-8',
                atTime=dt.time(5, 15, 0)
            ) # rotate at 5:15 AM local time, after market closes (one hour buffer for daylight savings time)
            update_handler.namer = log_namer
            update_handler.setFormatter(logging.Formatter('%(asctime)s | %(levelname)s | %(message)s'))
            update_handler.setLevel(logging.INFO)
            self.trade_update_logger.addHandler(update_handler)
            self.trade_update_logger.propagate = False
            # Order tracking (so we can keep track of data from OrderEvent)
            self._order_tracker = {} # alpaca_order_id -> OrderEvent
        # Streaming variables
        self._streaming_started = False # tracks if streaming has started
        self._stream_lock = threading.Lock()  # lock to control streaming thread access
        # Redis client for client mode (publishes to Redis) and listener mode (subscribes from Redis)
        self.redis_client: Optional[redis.Redis] = None
        self.redis_subscriber: Optional[redis.client.PubSub] = None
        self.redis_thread: Optional[threading.Thread] = None
        self.subscribed_channels: Set[str] = set()
        self.tracked_symbols: Set[str] = set()
        # Latest bar and latest quotes tracking (used by data hub)
        self.latest_bars = {}           # symbol -> {'px_last' -> Decimal, 'px_volume' -> Decimal, 'timestamp' -> dt.datetime}
        self.latest_quotes = {}         # symbol -> {'bid' -> Decimal, 'ask' -> Decimal, 'bid_size': Decimal, 'ask_size': Decimal, 'timestamp': dt.datetime}
        # Initialize Redis connection for client and listener modes
        if self.market_mode in ['client', 'listener']:
            self._initialize_redis_client()

    def connect(self) -> bool:
        """Establishes broker connection and subscribes to order updates"""
        # First check if we have internet before trying to connect
        if not self.check_connection_health():
            self.logger.warning("No internet connection detected, waiting...")
            # Try a few times with backoff
            for attempt in range(5):
                time.sleep(5 * (attempt + 1))  # 5, 10, 15, 20, 25 seconds
                if self.check_connection_health():
                    self.logger.info("Internet connection detected, proceeding...")
                    break
            else:
                self.logger.error("No internet connection after 5 attempts")
                return False
        # Connect
        if not self.connection.connect():
            return False
        # Subscribe to order updates (only in non-client modes)
        if self.market_mode != 'client':
            self._subscribe_order_updates()
        else:
            self.logger.info("Client mode - skipping order update subscription")
        return True

    def check_connection_health(self) -> bool:
        """Checks connection health"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(3)
            result = sock.connect_ex(('api.alpaca.markets', 443))
            sock.close()
            return result == 0
        except Exception as e:
            self.logger.error(f"Health check failed: {e}")
            return False
        
    def ensure_connection(self) -> int:
        """Ensures broker connection is healthy, reconnects if needed"""
        if not self.check_connection_health():
            self.logger.warning("Connection unhealthy, attempting reconnect...")
            if self.reconnect():
                return 1
            else:
                return -1
        return 0
    
    def reconnect(self) -> bool: 
        """Reconnects to broker"""
        try:
            # First wait for internet connection
            wait_count = 0
            while not self.check_connection_health():
                self.logger.info(f"No internet connection - waiting... (attempt {wait_count + 1})")
                time.sleep(5)
                wait_count += 1
                if wait_count > 60:  # Don't wait forever (5 mins max) 
                    self.logger.error("No internet after 5 minutes, giving up")
                    return False
            self.logger.info("Internet connection detected, attempting to reconnect...")
            # Now that we have internet, clean up old connections
            with self._stream_lock:
                # Mark streams as not started
                self._streaming_started = False
                # Try to stop streams (they might fail, that's OK)
                if self.connection.stream_client:
                    try:
                        self.connection.stream_client.stop()
                        self.logger.info("Stopped old data stream")
                    except Exception as e:
                        self.logger.error(f"Error stopping data stream (expected): {e}")
                # For trading stream, just mark it for cleanup
                # The alpaca library should handle reconnection internally
            # Create fresh connection objects
            # This is important - we need new instances after network failure
            self.connection = AlpacaConnector(
                api_key=self.config.get('api_key'),
                secret_key=self.config.get('secret_key'),
                paper=(self.mode != 'live'),
                data_feed=self.config.get('data_feed'),
                market_mode=self.market_mode
            )
            # Reconnect
            if self.connection.connect():
                if self.market_mode != 'client':
                    # Create new trading stream instance
                    from alpaca.trading.stream import TradingStream
                    self.trading_stream = TradingStream(
                        api_key=self.config.get('api_key'),
                        secret_key=self.config.get('secret_key'),
                        paper=(self.mode != 'live')
                    )
                    # Subscribe to order updates
                    self._subscribe_order_updates()
                else:
                    self.logger.info("Client mode - skipping order update subscription during reconnection")
                self.logger.info("Reconnection successful with fresh instances")
                return True
            else:
                self.logger.error("Failed to reconnect to Alpaca")
                return False
        except Exception as e:
            self.logger.error(f"Reconnection failed: {e}", exc_info=True)
            return False
    
    def _subscribe_order_updates(self):
        """Subscribes to order updates"""
        if self.market_mode == 'client':
            self.logger.warning("Client should not be requesting to subscribe to order updates. Exiting early")
            return 
        try:
            async def on_trade_update(trade_update):
                self._handle_trade_update(trade_update)
            # Subscribe to trade updates
            self.trading_stream.subscribe_trade_updates(on_trade_update)
            # Start trading stream in background
            stream_thread = threading.Thread(target=self._start_trading_stream)
            stream_thread.daemon = True
            stream_thread.start()
            self.logger.info("Subscribed to trade updates")
        except Exception as e:
            self.logger.error(f"Failed to subscribe to account updates: {e}")

    def _start_trading_stream(self):
        """Starts the trading data stream on a separate thread"""
        try:
            import asyncio
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(self.trading_stream.run())
        except Exception as e:
            self.logger.error(f"Trading stream error: {e}")

    def _parse_client_order_id(self, client_order_id: str) -> tuple:
        """Parses client_order_id to extract order_id, strategy_id, and signal_price"""
        try:
            if not client_order_id or '~' not in client_order_id:
                return None, None, None
            parts = client_order_id.split('~')
            if len(parts) != 3:
                return None, None, None
            order_id = parts[0]
            strategy_id = parts[1]
            signal_price = Decimal(parts[2]) if parts[2] != "None" else None
            return order_id, strategy_id, signal_price
        except Exception as e:
            self.logger.error(f"Error parsing client_order_id '{client_order_id}': {e}")
            return None, None, None
        
    def _handle_trade_update(self, trade_update: TradeUpdate):
        """Handles trade updates from Alpaca (fills, partial fills, cancellations, etc.)"""
        try:
            if trade_update.order.symbol not in self.tracked_symbols:
                self.logger.info(f"Ignoring trade update for untracked symbol {trade_update.order.symbol}")
                return
            order_id, strategy_id, signal_price = self._parse_client_order_id(trade_update.order.client_order_id)
            if not order_id and not strategy_id and not signal_price:
                self.logger.warning(f"Invalid client_order_id format: {trade_update.order.client_order_id}. Assuming it came from a foreign system.")
                return 
            original_order = self._order_tracker.get(trade_update.order.id, None)
            signal_metadata = {}
            if original_order and hasattr(original_order, 'metadata'):
                signal_metadata = original_order.metadata.get('signal_metadata', {})
            # Log trade update
            self.trade_update_logger.info(
                f"event={trade_update.event}, "
                f"order_id={order_id}, "
                f"broker_order_id={trade_update.order.id}, "
                f"strategy_id={strategy_id}, "
                f"symbol={trade_update.order.symbol}, "
                f"side={trade_update.order.side}, "
                f"event_qty={trade_update.qty}, "  # order size from the latest event
                f"order_qty={trade_update.order.qty}, " # order size from the original order
                f"filled_qty={trade_update.order.filled_qty}, " # filled size from the original order
                f"last_fill_price={trade_update.price}, " # fill price from the latest event
                f"avg_fill_price={trade_update.order.filled_avg_price}, " # average fill price from the original order
                f"signal_price={signal_price}, "
                f"status={trade_update.order.status}, "
                f"timestamp={trade_update.timestamp}"
            )            
            self.logger.info(f"[TRADE UPDATE] symbol={trade_update.order.symbol}, event={trade_update.event}, event_qty={trade_update.qty}, price={trade_update.price}, order_id={trade_update.order.id}, client_order_id={trade_update.order.client_order_id}") 
            # Handles partial fills
            if trade_update.event == 'partial_fill':
                fill_event = FillEvent(
                    order_id=order_id,
                    broker_order_id=trade_update.order.id,
                    strategy_id=strategy_id,
                    symbol=trade_update.order.symbol,
                    side=OrderSide.BUY if trade_update.order.side == AlpacaOrderSide.BUY else OrderSide.SELL,
                    total_order_qty=Decimal(trade_update.order.qty),
                    filled_qty=Decimal(trade_update.qty),  
                    cumulative_filled_qty=Decimal(trade_update.order.filled_qty),
                    fill_price=Decimal(trade_update.price),  
                    avg_fill_price=Decimal(trade_update.order.filled_avg_price), 
                    signal_price=signal_price,
                    commission=self.commission_rate * Decimal(trade_update.qty),
                    remaining_qty=Decimal(trade_update.order.qty) - Decimal(trade_update.order.filled_qty),
                    fill_ts=trade_update.timestamp,
                    is_partial=True,
                    metadata={
                        'execution_id': trade_update.execution_id,
                        'signal_metadata': signal_metadata
                    }
                )
                self.event_bus.publish(fill_event)
                self.logger.info(f"[PUBLISHED PARTIAL FILL] {fill_event.order_id} - {fill_event.symbol} {fill_event.side} {fill_event.filled_qty} @ {fill_event.avg_fill_price}")
            elif trade_update.event == 'fill':
                fill_event = FillEvent(
                    order_id=order_id,
                    broker_order_id=trade_update.order.id,
                    strategy_id = strategy_id,
                    symbol=trade_update.order.symbol,
                    side=OrderSide.BUY if trade_update.order.side == AlpacaOrderSide.BUY else OrderSide.SELL,
                    total_order_qty=Decimal(trade_update.order.qty),
                    filled_qty=Decimal(trade_update.qty),  
                    cumulative_filled_qty=Decimal(trade_update.order.filled_qty),
                    fill_price=Decimal(trade_update.price),  
                    avg_fill_price=Decimal(trade_update.order.filled_avg_price), 
                    signal_price=signal_price,
                    commission=self.commission_rate * Decimal(trade_update.qty),
                    remaining_qty=Decimal('0.0'),  # should be 0 for fills
                    fill_ts=trade_update.timestamp,
                    is_partial=False,
                    metadata={
                        'execution_id': trade_update.execution_id,
                        'signal_metadata': signal_metadata
                    }
                )
                # Untrack the order since it's complete
                if trade_update.order.id in self._order_tracker:
                    del self._order_tracker[trade_update.order.id]
                self.event_bus.publish(fill_event)
                self.logger.info(f"[PUBLISHED FILL] {fill_event.order_id} - {fill_event.symbol} {fill_event.side} {fill_event.filled_qty} @ {fill_event.avg_fill_price}")
            elif trade_update.event in ['canceled', 'expired', 'rejected']:
                status_map = {
                    'canceled': OrderStatus.CANCELLED,
                    'expired': OrderStatus.EXPIRED,
                    'rejected': OrderStatus.REJECTED
                }
                terminal_event = TerminalOrderEvent(
                    order_id=trade_update.order.id,
                    symbol=trade_update.order.symbol,
                    status=status_map[trade_update.event],
                    filled_qty=Decimal(trade_update.order.filled_qty),
                    remaining_qty=Decimal(trade_update.order.qty) - Decimal(trade_update.order.filled_qty),
                    reason=trade_update.event,
                    metadata={
                        'original_qty': str(trade_update.order.qty),
                        'status': str(trade_update.order.status)
                    }
                )
                self.event_bus.publish(terminal_event)
                self.logger.info(f"[PUBLISHED TERMINAL EVENT] {terminal_event.order_id} - {terminal_event.symbol} {terminal_event.status} - filled: {terminal_event.filled_qty}, remaining: {terminal_event.remaining_qty}")
                # Clean up terminated orders
                if trade_update.order.id in self._order_tracker:
                    del self._order_tracker[trade_update.order.id]
        except Exception as e:
            self.logger.error(f"Error processing trade update: {e}", exc_info=True)
    
    def is_connected(self) -> bool:
        """Checks if broker is connected."""
        return self.connection.is_connected()
    
    def place_order(self, order: OrderEvent) -> str:
        """Places order with broker and returns order ID"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot place order")
        alpaca_order_id = self.executor.place_order(order)
        self._order_tracker[alpaca_order_id] = order
        return alpaca_order_id

    def cancel_order(self, order_id: str) -> bool:
        """Cancels a given order"""
        if not self.is_connected():
            raise ConnectionError(f"Broker not connected - cannot cancel order {order_id}")
        return self.executor.cancel_order(order_id)

    def cancel_all_orders(self) -> bool:
        """Cancels all pending orders"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot cancel all orders")
        return self.executor.cancel_all_orders()

    def get_position(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Gets position for a given symbol. NOTE: qty here is signed"""
        if not self.is_connected():
            raise ConnectionError(f"Broker not connected - cannot get open position for {symbol}")
        return self.executor.get_open_position(symbol)

    def get_positions(self) -> Dict[str, Any]:
        """Gets all current open positions. NOTE: qty here is signed"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot get all open positions")
        return self.connection.get_positions()
    
    def close_position(self, symbol: str, percentage: str) -> Optional[Order]:
        """Liquidates a given percentage of open position for a given symbol"""
        if not self.is_connected():
            raise ConnectionError(f"Broker not connected - cannot close {percentage}% of position for {symbol}")
        return self.executor.close_position(symbol, percentage)

    def get_account_summary(self) -> Dict[str, Any]:
        """Gets account information"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot get account summary")
        return self.connection.get_account()
    
    # ======== REDIS HUB METHODS
    
    def _initialize_redis_client(self):
        """Initializes Redis client"""
        try:
            redis_host = self.config.get('redis_host', 'localhost')
            redis_port = self.config.get('redis_port', 6379)
            self.redis_client = redis.Redis(
                host=redis_host,
                port=redis_port,
                decode_responses=False  # Handle pickle serialization ourselves
            )
            # Test connection
            self.redis_client.ping()
            self.logger.info(f"Connected to Redis at {redis_host}:{redis_port}")
        except Exception as e:
            self.logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    def _subscribe_to_redis_channel(self, broker_name: str, data_feed: str, market_data_mode: str, *symbols: str):
        """Collects symbols for subscription to Redis channel (doesn't start thread)"""
        if not self.redis_client:
            raise RuntimeError("Redis client not initialized")
        for symbol in symbols:
            try:
                channel = f"market:{symbol.lower()}:{broker_name}:{data_feed}:{market_data_mode}"
                self.subscribed_channels.add(channel)
                self.logger.info(f"Collected Redis channel: {channel}")
            except Exception as e:
                self.logger.error(f"Failed to add Redis channel {channel} to collection: {e}")
                raise
        if not self.redis_subscriber:
            self.redis_subscriber = self.redis_client.pubsub()
       
    def start_redis_listener(self):
        """Starts Redis listener thread with all collected channels"""
        if not self.subscribed_channels:
            self.logger.warning("No Redis channels collected - skipping listener start")
            return
        if self.redis_thread and self.redis_thread.is_alive():
            self.logger.info("Redis listener thread already running")
            return
        try:
            # Subscribe to all collected channels at once
            for channel in self.subscribed_channels:
                self.redis_subscriber.subscribe(channel)
                self.logger.info(f"Subscribed to Redis channel: {channel}")
            # Start listener thread with all subscriptions
            self.redis_thread = threading.Thread(target=self._redis_listener, daemon=True)
            self.redis_thread.start()
            self.logger.info(f"Started Redis listener thread for {len(self.subscribed_channels)} channels")
        except Exception as e:
            self.logger.error(f"Failed to start Redis listener: {e}")
            raise
    
    def _redis_listener(self):
        """Listens for messages from Redis channels"""
        try:
            self.logger.info(f"[REDIS LISTENER] Started - subscribed to channels: {list(self.subscribed_channels)}")
            for message in self.redis_subscriber.listen():
                self.logger.info(f"[REDIS LISTENER] Received message: type={message.get('type')}, channel={message.get('channel')}")
                if message['type'] == 'message':
                    try:
                        # Deserialize MarketEvent
                        market_event = pickle.loads(message['data'])
                        # Publish to internal event bus
                        if self.event_bus:
                            self.event_bus.publish(market_event)
                            self.logger.info(f"[REDIS LISTENER] Published market event to EventBus for {market_event.symbol}")
                        else:
                            self.logger.error(f"[REDIS LISTENER] No EventBus available!")
                    except Exception as e:
                        self.logger.error(f"[REDIS LISTENER] Error processing Redis message: {e}", exc_info=True)
        except Exception as e:
            self.logger.error(f"Redis listener error: {e}")
            # Attempt to reconnect
            self._reconnect_redis()
    
    def _reconnect_redis(self):
        """Attempt to reconnect to Redis"""
        self.logger.info("Attempting to reconnect to Redis...")
        max_retries = 5
        for attempt in range(max_retries):
            try:
                time.sleep(2 ** attempt)  # Exponential backoff
                # Reinitialize client
                self._initialize_redis_client()
                # Resubscribe to channels
                if self.subscribed_channels:
                    self.redis_subscriber = self.redis_client.pubsub()
                    for channel in self.subscribed_channels:
                        self.redis_subscriber.subscribe(channel)
                    # Restart listener thread
                    self.redis_thread = threading.Thread(target=self._redis_listener, daemon=True)
                    self.redis_thread.start()
                self.logger.info("Successfully reconnected to Redis")
                return
            except Exception as e:
                self.logger.warning(f"Redis reconnect attempt {attempt + 1} failed: {e}")
        self.logger.error("Failed to reconnect to Redis after all attempts")
    
    def _publish_market_event(self, market_event: MarketEvent, symbol: str, market_data_mode: str):
        """Publishes MarketEvent based on market_mode: client -> Redis, direct -> EventBus, listener -> EventBus"""
        if self.market_mode == 'client':
            # Client mode: publish to Redis for distribution to listeners
            try:
                broker_name, data_feed = self.config.get('broker_name'), self.config.get('data_feed')
                channel = f"market:{symbol.lower()}:{broker_name}:{data_feed}:{market_data_mode}"
                if not broker_name or not data_feed:
                    self.logger.error(f"Cannot subscribe to channel {channel}")
                    return
                # Serialize the MarketEvent
                serialized_event = pickle.dumps(market_event)
                # Publish to Redis
                self.redis_client.publish(channel, serialized_event)
                self.logger.info(f"Published market event for {symbol} to Redis channel {channel}")
            except Exception as e:
                self.logger.error(f"Error publishing market event for {symbol} to Redis: {e}")
        elif self.market_mode in ['direct', 'listener']:
            # Direct mode: publish directly to event bus
            # Listener mode: publish to event bus (events come from Redis subscription)
            self.event_bus.publish(market_event)
    
    # ======== MARKET DATA METHODS
    
    def subscribe_market_data(self, data_feed: str, market_data_mode: str, *symbols: str):
        """Subscribes to real-time bar/trade/quote market data"""
        self.tracked_symbols.update(symbols)
        self.logger.info(f"Now tracking {len(self.tracked_symbols)} symbols for trade updates: {sorted(self.tracked_symbols)}")
        # Listener mode: subscribe to Redis channels instead of Alpaca
        if self.market_mode == 'listener':
            try:
                self._subscribe_to_redis_channel('alpaca', data_feed, market_data_mode, *symbols)
                self.logger.info(f"Listener mode: subscribed to {symbols} via Redis channel")
                return
            except Exception as e:
                self.logger.error(f"Failed to subscribe to Redis channel for {symbols}: {e}")
                raise
        self.logger.info(f"Entering client or direct mode for subscribe_market_data")
        # Client or direct mode
        success = False
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot subscribe to market data")
        if market_data_mode == 'trades+quotes': #combines tick/trade data with quote data
            # First subscribe to quotes
            async def on_quote_update(quote: Quote):
                self.latest_quotes[quote.symbol] = {
                    'bid': Decimal(str(quote.bid_price)),
                    'ask': Decimal(str(quote.ask_price)),
                    'bid_size': Decimal(str(quote.bid_size)),
                    'ask_size': Decimal(str(quote.ask_size)),
                    'timestamp': quote.timestamp
                }
            # Subscribe to trades
            async def on_trade_update(trade: Trade):
                trade_price = Decimal(str(trade.price)) 
                size = Decimal(str(trade.size))
                # Get latest quote data
                quote_data = self.latest_quotes.get(trade.symbol, {})
                # Check if quote is recent (within 1 second)
                if quote_data and (trade.timestamp - quote_data['timestamp']).total_seconds() < 60:
                    bid_price = quote_data['bid']
                    ask_price = quote_data['ask']
                    bid_size = quote_data['bid_size']
                    ask_size = quote_data['ask_size'] 
                    self.logger.info(f"Using real quote: bid=${bid_price}, ask=${ask_price}")
                else:
                    # Fallback to estimated spread if no recent quotes
                    spread = trade_price * Decimal('0.0001')  # 1bp estimated spread
                    bid_price = trade_price - spread / 2
                    ask_price = trade_price + spread / 2
                    bid_size = size / 2
                    ask_size = size / 2
                    self.logger.info(f"Using estimated spread - no recent quote data")
                market_event = MarketEvent(
                    symbol=trade.symbol,
                    source_ts=trade.timestamp,
                    px_last=trade_price,
                    px_volume=size,
                    px_open=trade_price,
                    px_close=trade_price,
                    px_high=trade_price,
                    px_low=trade_price,
                    bid_price=bid_price,
                    ask_price=ask_price,
                    bid_size=bid_size,
                    ask_size=ask_size)
                self._publish_market_event(market_event, trade.symbol, market_data_mode)
                self.logger.info(f"[PUBLISHED MARKET EVENT] Trade: {trade.symbol} @ ${trade_price}"
                                 f"(bid=${bid_price}, ask=${ask_price})")
            quotes_success = self.connection.subscribe_to_trades(on_trade_update, *symbols)
            trades_success = self.connection.subscribe_to_quotes(on_quote_update, *symbols)
            success = quotes_success and trades_success
        elif market_data_mode == 'bars+quotes': # combines minute bar data with quote data
            # First subscribe to quotes for bid/ask tracking
            async def on_quote_update(quote: Quote):
                self.latest_quotes[quote.symbol] = {
                    'bid': Decimal(str(quote.bid_price)),
                    'ask': Decimal(str(quote.ask_price)), 
                    'bid_size': Decimal(str(quote.bid_size)),
                    'ask_size': Decimal(str(quote.ask_size)),
                    'timestamp': quote.timestamp
                }
            # Subscribe to bars for stable zscore calculations
            async def on_bar_update(bar: Bar):
                # Update latest bars tracking
                self.latest_bars[bar.symbol] = {
                    'px_last': Decimal(str(bar.close)),
                    'px_volume': Decimal(str(bar.volume)),
                    'timestamp': bar.timestamp
                }
                # Get latest quote data
                quote_data = self.latest_quotes.get(bar.symbol, {})
                # Check if quote is recent (within 5 seconds of bar close)
                if quote_data and (bar.timestamp - quote_data['timestamp']).total_seconds() < 60:
                    bid_price = quote_data['bid']
                    ask_price = quote_data['ask']
                    bid_size = quote_data['bid_size']
                    ask_size = quote_data['ask_size']
                    self.logger.info(f"Using real quote with bar: bid=${bid_price}, ask=${ask_price}")
                else:
                    # Fallback to estimated spread based on bar close
                    close_price = Decimal(str(bar.close))
                    spread = close_price * Decimal('0.0001')  # 1bp estimated spread
                    bid_price = close_price - spread / 2
                    ask_price = close_price + spread / 2
                    bid_size = Decimal(str(bar.volume)) / 2
                    ask_size = Decimal(str(bar.volume)) / 2
                    self.logger.info(f"Using estimated spread with bar - no recent quote data")
                market_event = MarketEvent(
                    symbol=bar.symbol,
                    source_ts=bar.timestamp,
                    px_last=Decimal(str(bar.close)),
                    px_volume=Decimal(str(bar.volume)),
                    px_open=Decimal(str(bar.open)),
                    px_close=Decimal(str(bar.close)),
                    px_high=Decimal(str(bar.high)),
                    px_low=Decimal(str(bar.low)),
                    bid_price=bid_price,
                    ask_price=ask_price,
                    bid_size=bid_size,
                    ask_size=ask_size
                )
                self._publish_market_event(market_event, bar.symbol, market_data_mode)
                self.logger.info(f"[PUBLISHED MARKET EVENT] Bar: {bar.symbol} @ ${bar.close} "
                                f"(bid=${bid_price}, ask=${ask_price})")
            quotes_success = self.connection.subscribe_to_quotes(on_quote_update, *symbols)
            bars_success = self.connection.subscribe_to_bars(on_bar_update, *symbols)
            success = quotes_success and bars_success
        elif market_data_mode == 'bars':
            async def on_bar_update(bar: Bar):
                # Update latest bars tracking
                self.latest_bars[bar.symbol] = {
                    'px_last': Decimal(str(bar.close)),
                    'px_volume': Decimal(str(bar.volume)),
                    'timestamp': bar.timestamp
                }
                # Create and publish market event
                market_event = MarketEvent(
                    symbol=bar.symbol,
                    source_ts=bar.timestamp,
                    px_last=Decimal(str(bar.close)),
                    px_volume=Decimal(str(bar.volume)),
                    px_open=Decimal(str(bar.open)),
                    px_close=Decimal(str(bar.close)),
                    px_high=Decimal(str(bar.high)),
                    px_low=Decimal(str(bar.low)))
                self._publish_market_event(market_event, bar.symbol, market_data_mode)
                self.logger.info(f"[PUBLISHED MARKET-EVENT] Bar: {bar.symbol} @ ${bar.close}")
            success = self.connection.subscribe_to_bars(on_bar_update, *symbols)
        elif market_data_mode == 'trades':
            async def on_trade_update(trade: Trade):
                trade_price = Decimal(str(trade.price)) 
                spread = trade_price * Decimal('0.0001')  # assume a 1 bps spread
                size = Decimal(str(trade.size))
                market_event = MarketEvent(
                    symbol=trade.symbol,
                    source_ts=trade.timestamp,
                    px_last=trade_price,
                    px_volume=size,
                    px_open=trade_price,
                    px_close=trade_price,
                    px_high=trade_price,
                    px_low=trade_price,
                    bid_price=trade_price - spread / 2,
                    ask_price=trade_price + spread / 2,
                    bid_size=size/2,
                    ask_size=size/2)
                self._publish_market_event(market_event, trade.symbol, market_data_mode)
                self.logger.info(f"[PUBLISHED MARKET-EVENT] Trade: {trade.symbol} @ ${trade_price}")
            success = self.connection.subscribe_to_trades(on_trade_update, *symbols)
        elif market_data_mode == 'quotes':
            async def on_quote_update(quote: Quote):
                market_event = MarketEvent(
                    symbol=quote.symbol,
                    source_ts=quote.timestamp,
                    px_last=(Decimal(str(quote.bid_price)) + Decimal(str(quote.ask_price))) / 2, # using midprice here
                    bid_price=Decimal(str(quote.bid_price)),
                    ask_price=Decimal(str(quote.ask_price)),
                    bid_size=Decimal(str(quote.bid_size)),
                    ask_size=Decimal(str(quote.ask_size))
                )
                self._publish_market_event(market_event, quote.symbol, market_data_mode)
                self.logger.info(f"[PUBLISHED MARKET-EVENT] Quote: {quote.symbol} @ bid=${quote.bid_price}, ask=${quote.ask_price}")
            success = self.connection.subscribe_to_quotes(on_quote_update, *symbols)
        else:
            self.logger.error(f"Invalid market data mode '{market_data_mode}' provided for subscribe_market_data")
            return
        if success:
            self.logger.info(f"Successfully subscribed to market data for {symbols} in {market_data_mode} mode")
            with self._stream_lock:
                if not self._streaming_started:
                    stream_thread = threading.Thread(target=self.connection.start_streaming)
                    stream_thread.daemon = True
                    stream_thread.start()
                    self._streaming_started = True
                    self.logger.info("Started market data streaming")
        else:
            self.logger.error(f"Failed to subscribe to market data for {symbols} in {market_data_mode} mode")

    def unsubscribe_market_data(self, data_feed: str, market_data_mode: str, *symbols: str):
        """Unsubscribes from market data for symbols that share the same market data mode"""
        for symbol in symbols:
            self.tracked_symbols.discard(symbol)
        self.logger.info(f"Removed {len(symbols)} symbols from tracking, {len(self.tracked_symbols)} remain: {sorted(self.tracked_symbols)}")
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot unsubscribe from market data")
        try:
            if self.market_mode == 'listener':
                # In listener mode, unsubscribe from specific Redis channels
                self._unsubscribe_redis_channels(data_feed, market_data_mode, *symbols)
            elif self.market_mode == 'direct':
                # In direct mode, unsubscribe from Alpaca websocket (legacy behavior)
                with self._stream_lock:
                    if self._streaming_started and self.connection.stream_client:
                        # NOTE: originally we stopped the entire stream, but we should actually be just using the unsubscribe methods
                        if 'bars' in market_data_mode:
                            self.connection.stream_client.unsubscribe_bars(*symbols)
                        if 'trades' in market_data_mode:
                            self.connection.stream_client.unsubscribe_trades(*symbols)
                        if 'quotes' in market_data_mode:
                            self.connection.stream_client.unsubscribe_quotes(*symbols)
                        self.logger.info(f"Unsubscribed from {market_data_mode} data for {symbols}")
            elif self.market_mode == 'client':
                # In client mode (DataHub), this method shouldn't be called directly
                self.logger.warning("The method unsubscribe_market_data should not be called while in client mode - use DataHub commands instead")
        except Exception as e:
            # Don't let unsubscribe failures crash the engine
            self.logger.error(f"Error unsubscribing from {symbols}: {e}")
    
    def _unsubscribe_redis_channels(self, data_feed: str, market_data_mode: str, *symbols: str):
        """Unsubscribes from specific Redis channels for a symbol"""
        try:
            channels_to_remove = []
            # Build channel names based on mode
            for symbol in symbols:
                channels_to_remove.append(f"market:{symbol.lower()}:alpaca:{data_feed}:{market_data_mode}")
            # Remove from our tracking
            for channel in channels_to_remove:
                if channel in self.subscribed_channels:
                    self.subscribed_channels.remove(channel)
                    self.logger.info(f"Removed Redis channel from tracking: {channel}")
                else:
                    self.logger.warning(f"Could not find Redis channel {channel} in our list of active channels")
            # Unsubscribe from Redis pubsub (if subscriber exists)
            if self.redis_subscriber and channels_to_remove:
                for channel in channels_to_remove:
                    try:
                        self.redis_subscriber.unsubscribe(channel)
                        self.logger.info(f"Unsubscribed from Redis channel: {channel}")
                    except Exception as e:
                        self.logger.error(f"Error unsubscribing from Redis channel {channel}: {e}")
        except Exception as e:
            self.logger.error(f"Error in _unsubscribe_redis_channels for {symbols}: {e}")
            
    def get_market_schedule(self) -> Dict[str, Optional[dt.datetime]]:
        """Gets market schedule (open/close times)"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot get market schedule")
        try:
            import pytz
            clock = self.connection.trading_client.get_clock()
            et_tz = pytz.timezone('US/Eastern') # Alpaca returns timestamps in ET
            def et_to_utc(dt_et : dt.datetime):
                if dt_et is None:
                    return None
                if dt_et.tzinfo is None:
                    dt_et = et_tz.localize(dt_et)
                return dt_et.astimezone(pytz.UTC)
            return {
                'is_open': clock.is_open,
                'next_open': et_to_utc(clock.next_open),
                'next_close': et_to_utc(clock.next_close),
                'timestamp': et_to_utc(clock.timestamp)
            }
        except Exception as e:
            self.logger.error(f"Error getting market schedule: {e}")
            raise
    
    def is_market_open(self):
        """Checks if the market is currently open"""
        if not self.is_connected():
            raise ConnectionError("Broker not connected - cannot check market status")
        return self.connection.is_market_open()
    
    def disconnect(self) -> bool:
        """Disconnects from the broker"""
        try: 
            # Stop trading stream if running
            with self._stream_lock:
                self._streaming_started = False
            # Clean up Redis connections  
            if self.market_mode in ['client', 'listener']:
                if self.redis_subscriber:
                    self.redis_subscriber.close()
                if self.redis_client:
                    self.redis_client.close()
                self.subscribed_channels.clear()
                self.logger.info(f"Disconnected from Redis ({self.market_mode} mode)")
            # Disconnect from connection
            if self.connection:
                result = self.connection.disconnect()
                self.logger.info("Disconnected from Alpaca broker")
                return result
            return True
        except Exception as e:
            self.logger.error(f"Error disconnecting from broker: {e}")
            return False