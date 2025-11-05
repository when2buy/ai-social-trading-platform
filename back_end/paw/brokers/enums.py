"""
Enums of different brokers, data feeds, and market data modes we have available in PAW system
@author: Enrico

TODO: Update brokers scripts to use these when possible/logical; perhaps do this when working on IBKR integration
"""

from enum import Enum, auto

class BrokerType(Enum):
    ALPACA = "alpaca"
    IBKR = "ibkr"

class DataFeed(Enum):
    # Alpaca feeds
    SIP = "sip"
    IEX = "iex"
    CRYPTO = "crypto"

class MarketDataMode(Enum):
    BARS = "bars"
    TRADES = "trades"
    QUOTES = "quotes"
    BARS_QUOTES = "bars+quotes"
    TRADES_QUOTES = "trades+quotes"