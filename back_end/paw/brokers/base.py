"""
Broker ABC interface for PAW system
@author: Enrico
"""

import datetime as dt
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
from ..core.events import OrderEvent
from ..core.event_bus import EventBus

class BrokerABC(ABC):
    def __init__(self, event_bus: EventBus):
        self.event_bus = event_bus
        self._connected = False
        self.commission_rate = 0.0  # Default commission rate, can be overridden by subclasses
    
    @abstractmethod
    def connect(self) -> bool:
        """Establishes broker connection"""
        pass

    @abstractmethod
    def disconnect(self):
        """Closes broker connection"""
        pass

    @abstractmethod
    def ensure_connection(self) -> bool:
        """Ensures broker connection is healthy, and attempts reconnect if needed"""
        pass

    @abstractmethod
    def check_connection_health(self):
        """Checks connection health"""
        pass
    
    @abstractmethod
    def reconnect(self):
        """Reconnects"""
        pass

    @abstractmethod
    def is_connected(self) -> bool:
        """Checks if broker is connected"""
        pass

    @abstractmethod
    def place_order(self, order: OrderEvent) -> str:
        """Places order with broker, and returns order ID"""
        pass
    
    @abstractmethod
    def cancel_order(self, order_id: str):
        """Cancels a given order"""
        pass
    
    @abstractmethod
    def cancel_all_orders(self):
        """Cancels all pending orders"""
        pass

    @abstractmethod
    def get_position(self, symbol: str) -> Dict[str, Any]:
        """Gets position for a given symbol"""
        pass
    
    @abstractmethod
    def get_positions(self) -> Dict[str, Any]:
        """Gets all current open positions"""
        pass
    
    @abstractmethod
    def close_position(self, symbol: str, percentage: str = '100%') -> Optional[Any]:
        """Closes position for a given symbol"""
        pass
    
    @abstractmethod
    def get_account_summary(self) -> Dict[str, Any]:
        """Gets account information"""
        pass

    @abstractmethod
    def subscribe_market_data(self, data_feed: str, market_data_mode: str, *symbols: str):
        """Subscribes to real-time bar/trade/quote market data"""
        pass

    @abstractmethod
    def unsubscribe_market_data(self, data_feed: str, market_data_mode: str, *symbols: str):
        """Unsubscribes to real-time bar/trade/quote market data"""
        pass
    
    @abstractmethod
    def get_market_schedule(self) -> Dict[str, Optional[dt.datetime]]:
        """Gets market schedule (open/close times)"""
        pass

    @abstractmethod
    def is_market_open(self) -> bool:
        """Checks if the market is currently open"""
        pass

    