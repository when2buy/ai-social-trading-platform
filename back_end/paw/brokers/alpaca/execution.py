"""
Alpaca order execution handler for PAW system
@author: Enrico
"""

import logging
from typing import Dict, Any, Optional, List
from decimal import Decimal

from alpaca.trading.requests import MarketOrderRequest, LimitOrderRequest
from alpaca.trading.enums import OrderSide as AlpacaOrderSide, TimeInForce as AlpacaTimeInForce, OrderStatus as AlpacaOrderStatus
from alpaca.trading.enums import PositionSide
from alpaca.trading.models import Order
from alpaca.common.exceptions import APIError

from ...core.events import OrderEvent, OrderSide, OrderType
from ...core.exceptions import BrokerExecutionError
from .connection import AlpacaConnector

class AlpacaExecutor:
    
    def __init__(self, connection: AlpacaConnector):
        self.connection = connection
        self.logger = logging.getLogger(__name__)
    
    def place_order(self, order: OrderEvent) -> str:
        """Places an order and returns the Alpaca order ID"""
        try:
            # Create order
            if order.order_type == OrderType.MARKET:
                request = MarketOrderRequest(
                    symbol=order.symbol,
                    qty=float(order.qty),
                    side=AlpacaOrderSide.BUY if order.side in [OrderSide.BUY, OrderSide.BUY_TO_COVER] else AlpacaOrderSide.SELL,
                    time_in_force=AlpacaTimeInForce.DAY,
                    client_order_id=order.client_order_id 
                )
            elif order.order_type == OrderType.LIMIT:
                if order.limit_price is None:
                    raise BrokerExecutionError("Limit price must be specified for limit orders")
                request = LimitOrderRequest(
                    symbol=order.symbol,
                    qty=float(order.qty),
                    side=AlpacaOrderSide.BUY if order.side in [OrderSide.BUY, OrderSide.BUY_TO_COVER] else AlpacaOrderSide.SELL,
                    limit_price=order.limit_price,
                    time_in_force=AlpacaTimeInForce.DAY,
                    client_order_id=order.client_order_id 
                )
            else:
                raise BrokerExecutionError(f"Unsupported order type: {order.order_type}")
            # Place order
            alpaca_order = self.connection.trading_client.submit_order(request)
            self.logger.info(f"[ORDER PLACED] ID={alpaca_order.id} for {order.symbol} - {order.side} {order.qty}")
            return alpaca_order.id
        except APIError as e:
            self.logger.error(f"API error placing order: {e}")
            raise BrokerExecutionError(f"Failed to place order: {e}") from e
        
    def cancel_order(self, order_id: str) -> bool:
        """Cancels a given order"""
        try:
            self.connection.trading_client.cancel_order_by_id(order_id)
            self.logger.info(f"[ORDER CANCELLED] ID={order_id}")
            return True
        except APIError as e:
            self.logger.error(f"Failed to cancel {order_id}: {e}")
            return False
        
    def cancel_all_orders(self) -> bool:
        """Cancels all pending orders"""
        try:
            self.connection.trading_client.cancel_orders()
            self.logger.info("[ALL ORDERS CANCELLED]")
            return True
        except APIError as e:
            self.logger.error(f"Failed to cancel all orders: {e}")
            return False
    
    def get_order_status(self, order_id: str) -> Optional[AlpacaOrderStatus]:
        """Gets order status"""
        try:
            order = self.connection.trading_client.get_order_by_id(order_id)
            return order.status
        except APIError as e:
            self.logger.error(f"Failed to get order status for {order_id}: {e}")
            return None
    
    def get_open_orders(self) -> List[Dict[str, Any]]:
        """Gets all open orders"""
        try:
            open_orders = self.connection.trading_client.get_orders() # can filter this down using GetOrdersRequest from alpaca.trading.requests XXXX
            return [{
                    'id': order.id,
                    'symbol': order.symbol,
                    'side': order.side,
                    'qty': Decimal(str(order.qty)),
                    'status': order.status,
                    'order_type': order.order_type,
                    'limit_price': Decimal(str(order.limit_price)) if order.limit_price else None,
                    'submitted_at': order.submitted_at
                } for order in open_orders]
        except APIError as e:
            self.logger.error(f"Failed to get open orders: {e}")
            return []
    
    def get_open_position(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Gets open position for a given symbol"""
        try:
            p = self.connection.trading_client.get_open_position(symbol)
            return {
                'qty': abs(Decimal(p.qty)) if p.side == PositionSide.LONG else -abs(Decimal(p.qty)), # p.qty is already signed but just to make sure we explicitly sign it
                'avg_entry_price': Decimal(p.avg_entry_price),
                'side': p.side,
                'market_value': Decimal(p.market_value),
                'unrealized_pnl': Decimal(p.unrealized_pl),
                'unrealized_pnl_pct': Decimal(p.unrealized_plpc),
                'unrealized_pnl_intraday': Decimal(p.unrealized_intraday_pl),
                'unrealized_pnl_intraday_pct': Decimal(p.unrealized_intraday_plpc)
            }
        except APIError as e:
            self.logger.error(f"Failed to get position for {symbol}: {e}")
            return None
        
    def close_position(self, symbol: str, percentage: str) -> Optional[Order]:
        """Places and returns the order needed to liquidate a given percentage of our position in a given symbol"""
        try:
            from alpaca.trading.requests import ClosePositionRequest
            request = ClosePositionRequest(percentage=percentage)
            return self.connection.trading_client.close_position(symbol, request)
        except APIError as e:
            self.logger.error(f"Failed to close position for {symbol}: {e}")
            return None