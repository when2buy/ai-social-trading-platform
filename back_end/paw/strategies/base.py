"""
Strategy ABC for PAW system
@author: Enrico
"""

from abc import ABC, abstractmethod
from typing import Dict, Any
from pathlib import Path
from decimal import Decimal

from ..core.events import MarketEvent
from ..core.event_bus import EventBus
from ..utils.env_path import INDICATORS_LOG_PATH
from ..supabase.client import SupabaseClient

import csv
import datetime as dt
import logging
import json
import pytz

class StrategyABC(ABC):

    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str, supabase_client: SupabaseClient=None, session_id: str = None):
        self.strategy_id = strategy_id
        self.config = config
        self.event_bus = event_bus
        self._running = False
        # Supabase integration (optional but recommended)
        self.supabase_client = supabase_client
        self.session_id = session_id
        self.timezone = pytz.timezone(timezone) if isinstance(timezone, str) else timezone
        if not isinstance(self.timezone, pytz.BaseTzInfo):
            raise ValueError(f"Invalid timezone: {timezone}. Must be a valid pytz timezone string or BaseTzInfo object.")
        if 'symbol' in config: # Single symbol strategy
            self.symbols = [config['symbol']]
        elif 'symbols' in config: # Multiple symbols strategy
            symbols = config['symbols']
            if isinstance(symbols, list) and len(symbols) > 0:
                # Check if it's a list of pairs or just a list of symbols
                if isinstance(symbols[0], list): # List of pairs
                    self.symbols = [sym for pair in symbols for sym in pair]
                else: # Just a list of symbols
                    self.symbols = symbols
            else:
                self.symbols = None
        else:
            self.symbols = None
        if not self.symbols:
            raise ValueError("Strategy config must contain 'symbol' or 'symbols' key")
        self.portfolio_manager = None
        self.broker = None
        self.mode = 'paper' # default mode, will be set by engine
        # Strategy-specific logger with strategy_id in name
        self.logger = logging.getLogger(f"{__name__}.{self.strategy_id}")
    
    # ========== ABSTRACT METHODS (MUST IMPLEMENT) ==========
    
    @abstractmethod
    def on_market_data(self, market_event: MarketEvent):
        """Processes market data and generates signals when appropriate.
        
        Typically we recommend implementing this with helper methods:
        - _check_signals(): Evaluates conditions for entry/exit
        - _generate_entry_signals(): Creates entry signals 
        - _generate_exit_signals(): Creates exit signals
        """
        pass
    
    @abstractmethod
    def save_state(self) -> bool:
        """Saves strategy state to disk"""
        pass
    
    @abstractmethod
    def load_state(self) -> bool:
        """Loads strategy state from disk"""
        pass
    
    @abstractmethod
    def force_eod_close(self):
        """Force closes all positions for this strategy at EOD"""
        pass
    
    # ========== SETUP/CONFIGURATION ==========
    
    def set_mode(self, mode: str):
        """Sets the trading mode (paper/live/backtest)"""
        self.mode = mode
    
    def set_broker(self, broker):
        """Sets the broker reference for this strategy"""
        self.broker = broker
    
    def set_portfolio_manager(self, portfolio_manager):
        """Sets the portfolio manager reference for this strategy"""
        self.portfolio_manager = portfolio_manager
    
    def set_supabase_client(self, supabase_client, session_id: str):
        """Sets the Supabase client and session ID for logging"""
        self.supabase_client = supabase_client
        self.session_id = session_id
        self.logger.info(f"Supabase client set with session {session_id}")
    
    # ========== PROPERTIES & QUERIES ==========
    
    @property
    def is_running(self) -> bool:
        """Returns True if strategy is currently running"""
        return self._running
    
    def is_subscribed(self, symbol: str) -> bool:
        """Checks if strategy is interested in this symbol"""
        return symbol in self.symbols
    
    # ========== LIFECYCLE MANAGEMENT ==========
    
    def start(self):
        """Starts strategy"""
        self.logger.info(f"Strategy started")
        self._running = True
    
    def pause(self):
        """Pauses strategy"""
        self.logger.info(f"Strategy paused")
        self._running = False
    
    def resume(self):
        """Resumes strategy"""
        self.logger.info(f"Strategy resumed")
        self._running = True
    
    def shutdown(self):
        """Shuts down strategy"""
        self.save_state()
        self._running = False
        self.logger.info(f"Strategy shut down")
    
    # ========== LOGGING & INDICATORS ==========

    def log_indicator(self, timestamp: dt.datetime, symbol: str, indicator_name: str, value: float, metadata: dict = None):
        """Logs indicator value for later analysis (e.g. indicator series overlay on entry/exit signals)"""
        try:
            if self.supabase_client and self.session_id:
                indicator_data = {
                    'timestamp': timestamp.isoformat() if timestamp.tzinfo else timestamp.replace(tzinfo=pytz.UTC).isoformat(),
                    'strategy_id': self.strategy_id,
                    'symbols': self.symbols,
                    'symbol': symbol,
                    'indicator_name': indicator_name,
                    'value': value,
                    'metadata': metadata or {}
                }
                self.supabase_client.log_indicator(self.session_id, indicator_data)
                self.logger.info(f"Indicator logged to Supabase: {symbol} indicator_name={indicator_name}, value={value:.3f}")
            else:
                self.logger.warning(f"Falling back to indicator CSVs because Supabase client was not started")
                # Manual CSV fallback only if no Supabase client
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=pytz.UTC)
                local_timestamp = timestamp.astimezone(self.timezone)
                date = local_timestamp.date()
                indicator_filename = self._init_indicators_csv(date)
                with open(indicator_filename, 'a', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow([local_timestamp.strftime('%Y-%m-%d_%H:%M:%S.%f_%Z'), self.strategy_id, self.symbols, symbol, indicator_name, f"{value:6f}", metadata])
        except Exception as e:
            self.logger.error(f"Failed to log indicator {indicator_name}: {e}")

    def log_missed_signal(self, timestamp: dt.datetime, symbol: str, signal_type: str, reason: str, signal_price: Decimal, metadata: dict = None):
        """Logs signals that exceeded thresholds but were not executed due to strategy or execution logic (e.g. already in position, restricted trading hours, ongoing flips/pending orders, risk limits)"""
        try:
            if self.supabase_client and self.session_id:
                missed_signal_data = {
                    'timestamp': timestamp.isoformat() if timestamp.tzinfo else timestamp.replace(tzinfo=pytz.UTC).isoformat(),
                    'strategy_id': self.strategy_id,
                    'symbols': self.symbols,
                    'symbol': symbol,
                    'signal_type': signal_type,
                    'reason': reason,
                    'target_position': None,
                    'current_position': None,
                    'signal_price': signal_price,
                    'metadata': metadata or {}
                }
                self.supabase_client.log_missed_signal(self.session_id, missed_signal_data)
                self.logger.info(f"Missed signal logged to Supabase: {symbol} with reason {reason}")
            else:
                # Manual CSV fallback only if no Supabase client
                self.logger.warning(f"Manual missed signal fallback because {self.supabase_client} and {self.session_id}")
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=pytz.UTC)
                local_timestamp = timestamp.astimezone(self.timezone)
                date = local_timestamp.date()
                missed_signal_filename = self._init_missed_signals_csv(date)
                with open(missed_signal_filename, 'a', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow([
                        local_timestamp.strftime('%Y-%m-%d_%H:%M:%S.%f_%Z'), 
                        self.strategy_id, 
                        self.symbols,
                        symbol, 
                        signal_type, 
                        reason, 
                        None,
                        None,
                        f"{signal_price}",
                        json.dumps(metadata or {})])
        except Exception as e:
            self.logger.error(f"Failed to log missed opportunity: {e}")
    
    def _init_indicators_csv(self, date: dt.date) -> Path:
        """Initializes indicator CSV with headers if it doesn't exist"""
        indicators_filename = INDICATORS_LOG_PATH / self.mode / f"indicators_{date.strftime('%Y-%m-%d')}.csv"
        indicators_filename.parent.mkdir(parents=True, exist_ok=True)
        if not indicators_filename.exists():
            with open(indicators_filename, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(['timestamp', 'strategy_id', 'symbols', 'symbol', 'indicator_name', 'value', 'metadata'])
        return indicators_filename
    
    def _init_missed_signals_csv(self, date: dt.date) -> Path:
        """Initializes missed signals CSV with headers if it doesn't exist"""
        missed_signals_filename = INDICATORS_LOG_PATH / self.mode / f"missed_signals_{date.strftime('%Y-%m-%d')}.csv"
        missed_signals_filename.parent.mkdir(parents=True, exist_ok=True)
        if not missed_signals_filename.exists():
            with open(missed_signals_filename, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(['timestamp', 'strategy_id', 'symbols', 'symbol', 'signal_type', 'reason', 'target_position', 'current_position', 'signal_price', 'metadata'])
        return missed_signals_filename