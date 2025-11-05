"""
IBKR wrapper-based broker implementation for PAW system
@author: Enrico

NOTE: THIS IS OUTDATED/A LEGACY FILE
TODO: UPDATE THIS PROPERLY
"""

import logging
import math
from decimal import Decimal
from typing import Dict, Any, Set
from datetime import datetime

from ib_async import IB, Stock, MarketOrder, Contract, Trade, Fill

from ..base import BrokerABC
from ...core.event_bus import EventBus
from ...core.events import (MarketEvent, FillEvent, OrderEvent, OrderSide, OrderType, EventPriority)
from ...core.exceptions import IBKRError

logger = logging.getLogger(__name__)

class IBKRBroker(BrokerABC):
    """    
    METHODS:
    - connect(): 
        Establishes connection to IBKR
    - disconnect(): 
        Closes connection
    - place_order(): 
        Places orders with IBKR
    - cancel_order(): 
        Cancels specific order
    - cancel_all_orders():  
        Cancels all orders
    - subscribe_market_data(): 
        Subscribes to real-time data
    - get_positions(): 
        Gets current positions
    - get_account_summary(): 
        Gets account information
    """

    def __init__(self, host: str, port: int, client_id: int, event_bus: EventBus):
        super().__init__(event_bus)
        self.host = host
        self.port = port
        self.client_id = client_id
        # IBKR connection
        self.ib = IB()
        # State tracking
        self._subscribed_symbols : Set[str] = set()
        self._pending_orders : Dict[str, Any] = {}
        # Setup callbacks
        self._setup_callbacks()

    #======== HELPERS

    def _setup_callbacks(self):
        """Sets up IBKR event callabacks"""
        self.ib.connectedEvent += self._on_connected
        self.ib.disconnectedEvent += self._on_disconnected
        self.ib.errorEvent += self._on_error
        self.ib.orderStatusEvent += self._on_order_status
        self.ib.execDetailsEvent += self._on_exec_details
    
    def _on_connected(self):
        """Handles connection"""
        logger.info("IBKR connected")
        self._connected = True

    def _on_disconnected(self):
        """Handles disconnection"""
        logger.warning("IBKR disconnected")
        self._connected = False
    
    def _on_error(self, reqId: int, errorCode: int, errorString: str):
        """Handles IBKR errors"""
        if errorCode in [2104, 2106, 2158]:  # info message codes
            logger.info(f"IBKR info: {errorString}")
        else:
            logger.error(f"IBKR error {errorCode}: {errorString}")
    
    def _on_order_status(self, trade: Trade):
        """Handles order status updates"""
        logger.info(f"Order {trade.order.orderId} status: {trade.orderStatus.status}")
    
    def _on_exec_details(self, trade: Trade, fill: Fill):
        """Handles execution details"""
        # Create and publish fill event
        fill_event = FillEvent(
            priority=EventPriority.MEDIUM,
            order_id=str(trade.order.orderId),
            symbol=trade.contract.symbol,
            side=OrderSide.BUY if trade.order.action == 'BUY' else OrderSide.SELL,
            filled_quantity=int(fill.execution.shares),
            fill_price=Decimal(str(fill.execution.price)),
            commission=Decimal(str(fill.commissionReport.commission if fill.commissionReport else 0))
        )        
        self.event_bus.publish(fill_event)
    
    #======== METHODS

    def connect(self) -> bool:
        """Establishes broker connection"""
        try: 
            logger.info(f"Connecting to IBKR at {self.host}:{self.port}")
            self.ib.connect(
                host=self.host, 
                port=self.port, 
                clientId=self.client_id,
            )
            if self.ib.isConnected():
                self._connected = True
                return True
            else:
                raise IBKRError("Connection failed")
        except Exception as e:
            logger.error(f"Failed to connect to IBKR: {e}")
            self._connected = False
            return False
    
    def disconnect(self):
        """Closes broker connection"""
        try:
            if self.ib.isConnected():
                self.ib.disconnect()
            self._connected = False
            logger.info("Disconnected from IBKR")
        except Exception as e:
            logger.error(f"Error during disconnect: {e}")
    
    def is_connected(self):
        """Checks if broker is connected"""
        return self._connected and self.ib.isConnected()
    
    def place_order(self, order: OrderEvent) -> str:
        """Places order with IBKR"""
        try:
            # Create contract XXXXX for now its only Stock, we want it to be Contract later to support Futures etc.
            contract = Stock(order.symbol, 'SMART', 'USD') # 'SMART' lets IBKR route us to best available exchange
            # Create order
            if order.order_type == OrderType.MARKET:
                ib_order = MarketOrder(
                    action='BUY' if order.side == OrderSide.BUY else 'SELL',
                    totalQuantity=order.quantity
                )
            else:
                raise NotImplementedError(f"Order type {order.order_type} not yet supported.")
            # Place order
            trade = self.ib.placeOrder(contract, ib_order)
            # Track order
            self._pending_orders[str(trade.order.orderId)] = {
                'event': order,
                'trade': trade,
                'placed_time': datetime.utcnow()
            }
            logger.info(f"Placed order {trade.order.orderId} for {order.symbol}")
            return str(trade.order.orderId)
        except Exception as e:
            logger.error(f"Failed to place order: {e}")
            raise IBKRError(f"Order placement failed: {e}")
    
    def cancel_order(self, order_id: str):
        """Cancels a given market order"""
        try:
            order_info = self._pending_orders.get(int(order_id))
            if order_info:
                self.ib.cancelOrder(order_info['trade'].order)
                logger.info(f"Cancelled order {order_id}")
                self._pending_orders.pop(order_id, None)
            else:
                logger.warning(f"Order {order_id} not found")
        except Exception as e:
            logger.error(f"Failed to cancel order {order_id}: {e}")
        
    def cancel_all_orders(self):
        """Cancels all market orders"""
        try:
            self.ib.reqGlobalCancel()
            logger.info("Cancelled all orders")
            self._pending_orders.clear()
        except Exception as e:
            logger.error(f"Failed to cancel all orders: {e}")
    
    def subscribe_market_data(self, symbol: str):
        """Subscribes to real-time market data"""
        try:
            if symbol in self._subscribed_symbols:
                logger.debug(f"Already subscribed to {symbol}")
                return
            # Create contract
            contract = Stock(symbol, 'SMART', 'USD')
            # Qualify contract to populate conId
            qualified_contracts = self.ib.qualifyContracts(contract)
            if not qualified_contracts:
                raise IBKRError(f"Could not qualify contract for {symbol}")
            qualified_contract = qualified_contracts[0]
            logger.info(f"Qualified contract for {symbol}: conId={qualified_contract.conId}")
            # Try to request market data but handle failures gracefully
            try:
                self.ib.reqMktData(qualified_contract, '', False, False)  # streaming
                # Get ticker
                ticker = self.ib.ticker(qualified_contract)
                if ticker is not None:
                    # Create callback function
                    def handle_ticker_update(ticker_obj):
                        logger.info(f"Callback triggered for {symbol}")
                        self._on_ticker_update(symbol, ticker_obj)
                    ticker.updateEvent += handle_ticker_update
                    logger.info(f"Successfully set up ticker callback for {symbol}")
                else:
                    logger.warning(f"Ticker is None for {symbol} - market data subscription may have failed")
            except Exception as e:
                logger.warning(f"Market data subscription failed for {symbol}: {e}")
            self._subscribed_symbols.add(symbol)
            logger.info(f"Processed market data subscription for {symbol} (conId: {qualified_contract.conId})")            
        except Exception as e:
            logger.error(f"Failed to subscribe to {symbol}: {e}")
            raise IBKRError(f"Market data subscription failed: {e}")
     
    def _on_ticker_update(self, symbol: str, ticker):
        """Publishes ticker updates as market events"""
        actual_source_ts = ticker.source_ts if ticker.source_ts else datetime.utcnow()
        # Always log ticker updates
        logger.info(f"Ticker update for {symbol}: [{actual_source_ts}] bid={ticker.bid}, ask={ticker.ask}, last={ticker.last}, close={ticker.close}")
        # Check if we have ANY valid price data
        has_last = ticker.last is not None and not math.isnan(ticker.last) and ticker.last != -1
        has_close = ticker.close is not None and not math.isnan(ticker.close) and ticker.close != -1
        has_bid = ticker.bid is not None and not math.isnan(ticker.bid) and ticker.bid != -1
        has_ask = ticker.ask is not None and not math.isnan(ticker.ask) and ticker.ask != -1
        if has_last or has_close:
            # Use last price if available, otherwise use close
            last_price = ticker.last if has_last else ticker.close
            # Handle NaN values properly for all fields
            bid_price = ticker.bid if has_bid else 0
            ask_price = ticker.ask if has_ask else 0
            open_price = ticker.open if (ticker.open is not None and not math.isnan(ticker.open) and ticker.open != -1) else last_price
            volume = 0
            if ticker.volume is not None and not math.isnan(ticker.volume):
                volume = int(ticker.volume)            
            bid_size = 0
            ask_size = 0
            if ticker.bidSize is not None and not math.isnan(ticker.bidSize):
                bid_size = int(ticker.bidSize)
            if ticker.askSize is not None and not math.isnan(ticker.askSize):
                ask_size = int(ticker.askSize)
            # Create market event            
            market_event = MarketEvent(
                symbol=symbol,
                bid=Decimal(str(bid_price)),
                ask=Decimal(str(ask_price)),
                bid_size=bid_size,
                ask_size=ask_size,
                px_open=Decimal(str(open_price)),
                px_last=Decimal(str(last_price)),
                px_volume=volume,
                source_ts=actual_source_ts
            )
            # Publish the event
            logger.info(f"Publishing MarketEvent for {symbol}: [{market_event.source_ts}] bid={market_event.bid}, ask={market_event.ask}, last={market_event.px_last} \n"
                        f"Created at {market_event.timestamp} with delay {market_event.processing_delay:.3f}s")
            self.event_bus.publish(market_event)
        else:
            logger.warning(f"No valid price data for {symbol} - all prices are NaN or invalid")
    
    def get_positions(self) -> Dict[str, Any]:
        """Gets live positions"""
        try:
            positions = {}
            for position in self.ib.positions():
                symbol = position.contract.symbol
                positions[symbol] = {
                    'quantity': position.position,
                    'avg_cost': position.avgCost
                }
            return positions
        except Exception as e:
            logger.error(f"Failed to get positions: {e}")
            return {}
    
    def get_account_summary(self) -> Dict[str, Any]:
        """Gets account information"""
        try:
            account_values = self.ib.accountValues()
            summary = {}
            for av in account_values:
                if av.tag in ['NetLiquidation', 'TotalCashValue', 'BuyingPower']:
                    summary[av.tag] = float(av.value)
            return summary
        except Exception as e:
            logger.error(f"Failed to get account summary: {e}")
            return {}