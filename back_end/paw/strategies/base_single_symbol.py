"""
Single Symbol Strategy Base Class for PAW system
@author: Enrico

Provides common functionality for strategies that trade a single symbol.
Reduces boilerplate code for price history management, position tracking, 
signal generation, and state persistence.
"""

from typing import Dict, Any, Optional
from decimal import Decimal
from collections import deque
import datetime as dt
import json

from .base import StrategyABC
from ..core.events import SignalEvent
from ..core.event_bus import EventBus
from ..utils.env_path import STATE_PATH

class SingleSymbolStrategyBase(StrategyABC):
    """Base class for single-symbol trading strategies with built-in helpers"""
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Force single symbol requirement
        if len(self.symbols) != 1:
            raise ValueError(f"SingleSymbolStrategyBase requires exactly one symbol, got {self.symbols}")
        self.symbol = self.symbols[0]
        # Built-in price history management
        self.lookback_window = config.get('parameters', {}).get('lookback_window', 50)
        self.price_history = deque(maxlen=self.lookback_window)
        # Position sizing & capital  
        self.position_size = config.get('position_sizing', {}).get('size') 
        self.initial_capital = config.get('position_sizing', {}).get('initial_capital')
        self.logger.info(f"SingleSymbolStrategyBase initialized for {self.symbol} with lookback: {self.lookback_window}")
        self.logger.info(f"Position sizing: {self.position_size*100}% of capital, Initial capital: ${self.initial_capital}")
    
    # ========== HELPER METHODS ==========
    
    def get_current_position(self) -> Decimal:
        """Gets current position for the symbol from broker"""
        if not self.broker:
            self.logger.warning(f"Broker not initialized, cannot get current position")
            return Decimal('0')
        positions = self.broker.get_positions()
        position_info = positions.get(self.symbol, {})
        return position_info.get('qty', Decimal('0')) # 'qty' not in position_info IFF no position there
    
    def publish_signal(self, signal_type: str, target_pos: Decimal, strength: float = 1.0, metadata: Optional[Dict] = None):
        """Creates and publishes a signal for this strategy's symbol"""
        if not self.price_history:
            raise ValueError(f"Cannot create signal - no price history available for {self.symbol}")
        # Check if position change is actually needed
        current_pos = self.get_current_position()
        if current_pos == target_pos:
            self.logger.info(f"No signal needed - position already at target: {self.symbol}={current_pos}")
            return
        signal_price = Decimal(str(self.price_history[-1]))
        if signal_price is None:
            self.logger.error(f"signal price is None for {self.symbol} - cannot generate entry signal")
            return
        # Add initial_capital to metadata #UPDATED
        full_metadata = {
            'initial_capital': self.initial_capital,
            **(metadata or {})
        }
        signal = SignalEvent(
            strategy_id=self.strategy_id,
            symbol=self.symbol,
            signal_type=signal_type,
            strength=strength,
            target_pos=target_pos,
            signal_price=signal_price,
            metadata=full_metadata
        )
        self.event_bus.publish(signal)
        self.logger.info(f"Published signal: {signal_type} for {self.symbol} to target_pos={target_pos}")
    
    # ========== IMPLEMENTED ABSTRACT METHODS ==========
    
    def save_state(self) -> bool:
        """Saves single symbol strategy state including price history"""
        try:
            state_dir = STATE_PATH / self.mode
            state_dir.mkdir(parents=True, exist_ok=True)
            state_file = state_dir / f"{self.strategy_id}.json"
            # Base state data that all single symbol strategies need
            state_data = {
                'symbol': self.symbol,
                'lookback_window': self.lookback_window,
                'position_size': self.position_size,
                'initial_capital': self.initial_capital,
                'price_history': list(self.price_history),
                'saved_at': dt.datetime.now(dt.timezone.utc).isoformat()
            }
            # Allow subclasses to add custom state data
            custom_state = self.get_custom_state()
            if custom_state:
                state_data.update(custom_state)
            with open(state_file, 'w') as f:
                json.dump(state_data, f, indent=2)
            self.logger.info(f"Saved state: {len(self.price_history)} price points for {self.symbol}")
            return True
        except Exception as e:
            self.logger.error(f"Error saving single symbol strategy state: {e}")
            return False
    
    def load_state(self) -> bool:
        """Loads single symbol strategy state including price history"""
        try:
            state_file = STATE_PATH / self.mode / f"{self.strategy_id}.json"
            if not state_file.exists():
                self.logger.info(f"No saved state found")
                return False
            with open(state_file, 'r') as f:
                state_data = json.load(f)
            # Validate symbol matches
            if state_data.get('symbol') != self.symbol:
                self.logger.warning(f"Saved state symbol {state_data.get('symbol')} != current symbol {self.symbol}")
                return False
            # Note any differences to position_size or initial_capital
            if state_data.get('position_size') != self.position_size:
                self.logger.info(f"Position size has been changed from {state_data.get('position_size')} to {self.position_size} for this session")
            if state_data.get('initial_capital') != self.initial_capital:
                self.logger.info(f"Initial capital has been changed from {state_data.get('initial_capital')} to {self.initial_capital} for this session")
            # Load price history
            saved_prices = state_data.get('price_history', [])
            self.price_history.clear()
            self.price_history.extend(saved_prices[-self.lookback_window:])  # Respect current lookback window
            # Allow subclasses to load custom state data
            if not self.load_custom_state(state_data):
                self.logger.warning(f"Failed to load custom state data")
                return False
            self.logger.info(f"Loaded state: {len(self.price_history)} price points @ {state_data.get('saved_at')}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to load single symbol strategy state: {e}")
            return False
    
    def force_eod_close(self):
        """Force closes position at EOD for single symbol"""
        try:
            self.pause() # Pause to prevent new signal events from being generated
            current_pos = self.get_current_position()
            if current_pos == Decimal('0'):
                self.logger.info(f"No position to close for {self.symbol} at EOD")
                return
            # Determine signal type based on current position
            signal_type = "SELL" if current_pos > Decimal('0') else "BUY"
            # Create EOD close signal
            metadata = {
                'reason': 'EOD_CLOSE',
                'original_position': float(current_pos)
            }
            self.publish_signal(signal_type, Decimal('0'), metadata=metadata)
            self.logger.info(f"EOD close signal sent for {self.symbol}: {signal_type} {current_pos} -> 0")
        except Exception as e:
            self.logger.error(f"Error during EOD force close for {self.symbol}: {e}")
    
    # ========== EXTENSION POINTS FOR SUBCLASSES ==========
    
    def get_custom_state(self) -> Optional[Dict[str, Any]]:
        """
        Override to add custom state data for saving

        Returns:
            Dictionary of custom state data to save, or None
        """
        return None
    
    def load_custom_state(self, state_data: Dict[str, Any]) -> bool:
        """
        Override to load custom state data
        
        Args:
            state_data: Full state data loaded from file
            
        Returns:
            True if custom state loaded successfully, False otherwise
        """
        return True