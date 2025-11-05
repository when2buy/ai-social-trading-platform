"""
Core exceptions for the PAW system
@author: Enrico

TODO: this is not being used consistently; update in a dev branch sometime (not a priority though)
"""

from typing import Optional

class PawEngineError(Exception):
    """Base exception for all PAW Engine errors"""
    pass

class ConfigurationError(PawEngineError):
    """Configuration-related errors"""
    pass

class ValidationError(PawEngineError):
    """Data validation errors"""
    def __init__(self, msg: str, field_name: Optional[str] = None):
        super().__init__(msg)
        self.field_name = field_name

class DataError(PawEngineError):
    """Market data related errors"""
    def __init__(self, msg: str, symbol: Optional[str] = None):
        super().__init__(msg)
        self.symbol = symbol

class OrderError(PawEngineError):
    """Order-related errors"""
    def __init__(self, msg: str, order_id: Optional[str] = None):
        super().__init__(msg)
        self.order_id = order_id

class PortfolioError(PawEngineError):
    """Portfolio management errors"""
    pass

class StrategyError(PawEngineError):
    """Strategy execution errors"""
    def __init__(self, msg: str, strategy_id: Optional[str] = None):
        super().__init__(msg)
        self.strategy_id = strategy_id

class BrokerConnectionError(PawEngineError):
    """Broker connection errors"""
    pass

class BrokerExecutionError(PawEngineError):
    """Broker execution errors"""
    pass

class CriticalError(PawEngineError):
    """Critical system errors requiring immediate shutdown"""
    pass