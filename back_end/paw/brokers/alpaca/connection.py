"""
Alpaca connection manager
@author: Enrico
"""

import logging
from typing import Optional, Dict, Any
from decimal import Decimal
import socket

import asyncio

from alpaca.trading.client import TradingClient
from alpaca.trading.enums import PositionSide
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.live import StockDataStream
from alpaca.data.enums import DataFeed
from alpaca.common.exceptions import APIError

from ...core.exceptions import BrokerConnectionError

class AlpacaConnector:

    def __init__(self, api_key: str, secret_key: str, paper: bool, data_feed: str = 'iex', market_mode: str = 'listener'):
        self.api_key = api_key
        self.secret_key = secret_key
        self.paper = paper
        self.data_feed = data_feed.upper()
        self.market_mode = market_mode
        # Clients
        self.trading_client: Optional[TradingClient] = None
        self.data_client: Optional[StockHistoricalDataClient] = None
        self.stream_client: Optional[StockDataStream] = None
        # Connection status
        self._is_connected = False
        # Logger
        self.logger = logging.getLogger(__name__)
    
    def connect(self) -> bool:
        """Initializes Alpaca API clients"""
        try:
            # Initialize trading client
            self.trading_client = TradingClient(
                api_key=self.api_key,
                secret_key=self.secret_key,
                paper=self.paper
            )
            # Only create stream_client if not in listener mode (listener gets data from Redis)
            if self.market_mode != 'listener':
                self.stream_client = StockDataStream(
                    api_key=self.api_key,
                    secret_key=self.secret_key,
                    feed=DataFeed.SIP if self.data_feed == 'SIP' else DataFeed.IEX
                )
            else:
                self.stream_client = None
                self.logger.info("Listener mode: skipping stream_client creation")
            # Test conection
            account = self.trading_client.get_account()
            self.logger.info(f"Connected to Alpaca - Account: {account.id}")
            self._is_connected = True
            return True
        except APIError as e:
            # Check for authorization error (API key mode mismatch)
            if hasattr(e, 'code') and e.code == 40110000:
                mode = "paper" if self.paper else "live"
                opposite_mode = "live" if self.paper else "paper"
                self.logger.error(f"Alpaca API authorization error: API key mode mismatch - using {mode} mode with {opposite_mode} API key")
                raise BrokerConnectionError(f"API key mode mismatch: trying to use {mode} mode but API key is for {opposite_mode} trading")
            else:
                self.logger.error(f"Alpaca API error during connection: {e}")
                raise BrokerConnectionError(f"Failed to connect to Alpaca: {e}")
        except Exception as e:
            self.logger.error(f"Unexpected error during Alpaca connection: {e}")
            raise BrokerConnectionError(f"Unexpected Alpaca connection error: {e}")
        
    def disconnect(self) -> bool:
        """Disconnects from Alpaca API clients"""
        try:
            self.trading_client = None
            self.data_client = None
            self.stream_client = None
            self._is_connected = False
            self.logger.info("Disconnected from Alpaca")
            return True
        except Exception as e:
            self.logger.error(f"Error during Alpaca disconnection: {e}")
            return False

    def is_connected(self) -> bool:
        """Checks if the connection to Alpaca is established"""
        return self._is_connected
    
    def get_account(self) -> Dict[str, Any]:
        """Gets account information"""
        try:
            account = self.trading_client.get_account()
            return {
                'id': account.id,
                'cash': Decimal(account.cash),
                'portfolio_value': Decimal(account.portfolio_value),
                'buying_power': Decimal(account.buying_power),
                'trading_blocked': account.trading_blocked,
                'transfers_blocked': account.transfers_blocked
            } #account also has multiplier, initial_margin, maintenance_margin, equity features which we probably want to incorporate down the line XXXX
        except APIError as e:
            self.logger.error(f"Alpaca API error while fetching account details: {e}")
            raise BrokerConnectionError(f"Failed to fetch Alpaca account: {e}")
    
    def get_positions(self) -> Dict[str, Any]:
        """Gets current positions"""
        try:
            positions = self.trading_client.get_all_positions()
            return { p.symbol: {
                    'qty': abs(Decimal(p.qty)) if p.side == PositionSide.LONG else -abs(Decimal(p.qty)), # p.qty is already signed but just to make sure we explicitly sign it
                    'avg_entry_price': Decimal(p.avg_entry_price),
                    'side': p.side,
                    'market_value': Decimal(p.market_value),
                    'unrealized_pnl': Decimal(p.unrealized_pl)                
                } for p in positions } # positions also has cost_basis, lastday_price features which we probably want to incorporate down the line XXXX
        except APIError as e:
            self.logger.error(f"Alpaca API error while fetching positions: {e}")
            raise BrokerConnectionError(f"Failed to fetch Alpaca positions: {e}")
        
    def is_market_open(self) -> bool:
        """Checks if the market is currently open"""
        try:
            clock = self.trading_client.get_clock()
            if clock.is_open:
                return True
            else:
                return False
        except APIError as e:
            self.logger.error(f"Alpaca API error while checking market status: {e}")
            return False
        
    def subscribe_to_trades(self, handler_func, *symbols: str) -> bool:
        """Subscribes to real-time trade updates for a given list of symbols"""
        if not self.stream_client:
            raise BrokerConnectionError("Stream client not initialized")
        try:
            self.stream_client.subscribe_trades(handler_func, *symbols)
            self.logger.info(f"Subscribed to trade data for {symbols}")
            return True
        except Exception as e:
            self.logger.error(f"Error subscribing to trades: {e}")
            return False
    
    def subscribe_to_bars(self, handler_func, *symbols: str) -> bool:
        """Subscribes to real-time bar updates for a given list of symbols"""
        if not self.stream_client:
            raise BrokerConnectionError("Stream client not initialized")
        try:
            self.stream_client.subscribe_bars(handler_func, *symbols)
            self.logger.info(f"Subscribed to minute bar data for {symbols}")
            return True
        except Exception as e:
            self.logger.error(f"Error subscribing to minute bars: {e}")
            return False
        
    def subscribe_to_quotes(self, handler_func, *symbols: str) -> bool:
        """Subscribes to real-time quote updates for a given list of symbols"""
        if not self.stream_client:
            raise BrokerConnectionError("Stream client not initialized")
        try:
            self.stream_client.subscribe_quotes(handler_func, *symbols)
            self.logger.info(f"Subscribed to quote data for {symbols}")
            return True
        except Exception as e:
            self.logger.error(f"Error subscribing to quotes: {e}")
            return False
    
    def start_streaming(self):
        """Starts the data stream for real-time updates"""
        if self.stream_client:
            try:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                try:
                    loop.run_until_complete(self.stream_client.run())
                except asyncio.CancelledError:
                    self.logger.info("Stream cancelled")
                finally:
                    pending = asyncio.all_tasks(loop)
                    for task in pending:
                        task.cancel()
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                    loop.close()
            except TypeError as e: # This happens when stop() is called and run() returns None
                if "An asyncio.Future, a coroutine or an awaitable is required" in str(e):
                    self.logger.info("Stream stopped normally (expected TypeError)")
                else:
                    self.logger.error(f"Unexpected TypeError: {e}")
                    raise BrokerConnectionError(f"Unexpected error starting Alpaca data stream: {e}")
            except (socket.gaierror, OSError) as e:
                self.logger.warning(f"Network error in stream: {e}")
                raise BrokerConnectionError(f"Network connection lost: {e}")
            except Exception as e:
                self.logger.error(f"Error starting Alpaca data stream: {e}")
                raise BrokerConnectionError(f"Failed to start Alpaca data stream: {e}")
        