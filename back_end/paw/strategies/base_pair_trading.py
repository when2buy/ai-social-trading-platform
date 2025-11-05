"""
Pair Strategy Base Class for PAW system
@author: Enrico

Provides common functionality for strategies that trade a pair of symbols.
Reduces boilerplate code for dual price history management, position tracking, 
timeframe synchronization, signal generation, and state persistence.
"""

from typing import Dict, Any, Optional, Tuple
from decimal import Decimal
from collections import deque
import datetime as dt
import json

from .base import StrategyABC
from ..core.events import SignalEvent
from ..core.event_bus import EventBus
from ..utils.env_path import STATE_PATH

class PairStrategyBase(StrategyABC):
    """Base class for pair trading strategies with built-in helpers"""
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Force exactly 2 symbols requirement
        if len(self.symbols) != 2:
            raise ValueError(f"PairStrategyBase requires exactly 2 symbols, got {self.symbols}")
        self.symbol1 = self.symbols[0]
        self.symbol2 = self.symbols[1]
        # Built-in price history management (like SingleSymbolStrategyBase)
        self.lookback_window = config.get('parameters', {}).get('lookback_window', 50)
        self.prices1 = deque(maxlen=self.lookback_window)
        self.prices2 = deque(maxlen=self.lookback_window)
        # Position tracking; spread is relative to symbol1
        self.position_direction = 0  # 0=flat, 1=long spread, -1=short spread
        self.position_size = config.get('position_sizing', {}).get('size') 
        self.initial_capital = config.get('position_sizing', {}).get('initial_capital')
        # Timeframe synchronization
        self.current_timeframe = None
        self.current_events = [False, False]  # [symbol1_received, symbol2_received]
        self.logger.info(f"PairStrategyBase initialized for {self.symbol1}/{self.symbol2} with lookback: {self.lookback_window}")
    
    # ========== HELPER METHODS ==========
    
    def get_current_positions(self) -> Tuple[Decimal, Decimal]:
        """Gets current positions for both symbols from broker"""
        if not self.broker:
            self.logger.warning(f"Broker not initialized, cannot get current positions")
            return Decimal('0'), Decimal('0')
        positions = self.broker.get_positions()
        pos1 = positions.get(self.symbol1, {}).get('qty', Decimal('0'))
        pos2 = positions.get(self.symbol2, {}).get('qty', Decimal('0'))
        return pos1, pos2
    
    def update_position_direction(self) -> bool:
        """Updates position direction based on current positions. Returns False if force exit was triggered."""
        pos1, pos2 = self.get_current_positions()
        if pos1 > Decimal('0') and pos2 < Decimal('0'):
            self.position_direction = 1  # Long spread
            return True
        elif pos1 < Decimal('0') and pos2 > Decimal('0'):
            self.position_direction = -1  # Short spread  
            return True
        elif pos1 == Decimal('0') and pos2 == Decimal('0'):
            self.position_direction = 0  # Flat
            return True
        else:
            # Unexpected state - force exit everything
            self.logger.warning(f"Unexpected position state: pos1={pos1}, pos2={pos2}. Forcing exit.")
            self._force_exit_all_positions("POSITION_MISALIGNMENT")
            self.position_direction = 0
            return False  # Signal to strategy to abort current processing
    
    def _both_symbols_received(self, timestamp: dt.datetime, symbol: str) -> bool:
        """Returns True only when both symbols have been received for this timeframe"""
        # Round down to minute for timeframe grouping
        timeframe_key = timestamp.replace(second=0, microsecond=0)
        # New timeframe - reset tracking and warn about any incomplete previous timeframe
        if self.current_timeframe != timeframe_key:
            # Log warning if we're abandoning a timeframe that only had partial data
            if self.current_timeframe is not None and not all(self.current_events):
                self.logger.warning(f"Incomplete market data for timeframe {self.current_timeframe}: {self.symbol1}={self.current_events[0]}, {self.symbol2}={self.current_events[1]}")
            # Reset state variables
            self.current_timeframe = timeframe_key
            self.current_events = [False, False]
        # Mark this symbol as received
        if symbol == self.symbol1:
            self.current_events[0] = True
        elif symbol == self.symbol2:
            self.current_events[1] = True
        return all(self.current_events)
    
    def publish_pair_signals(self, target_pos1: Decimal, target_pos2: Decimal, 
                           strength: float = 1.0, metadata: Optional[Dict] = None):
        """
        Creates and publishes signals for both legs of the pair trade
        
        Args:
            target_pos1: Target position for symbol1  
            target_pos2: Target position for symbol2
            strength: Signal strength (0.0 to 1.0)
            metadata: Additional metadata for both signals
        """
        if not self.prices1 or not self.prices2:
            raise ValueError(f"Cannot create signals - no price history available for {self.symbol1}/{self.symbol2}")
        # Get current positions to determine what signals are needed
        current_pos1, current_pos2 = self.get_current_positions()
        # Create base metadata
        base_metadata = {
            'pair_trade': True,
            'initial_capital': self.initial_capital,
            'symbol1': self.symbol1,  # For dynamic hedge ratio logic
            **(metadata or {})
        }
        signals_published = []
        # Only publish signal for symbol1 if position change is needed
        if current_pos1 != target_pos1:
            signal_type1 = "BUY" if target_pos1 > current_pos1 else "SELL"
            signal1 = SignalEvent(
                strategy_id=self.strategy_id,
                symbol=self.symbol1,
                signal_type=signal_type1,
                strength=strength,
                target_pos=target_pos1,
                signal_price=Decimal(str(self.prices1[-1])),
                metadata={**base_metadata, 'pair_symbol': self.symbol2}
            )
            self.event_bus.publish(signal1)
            signals_published.append(f"{signal_type1} {self.symbol1} to {target_pos1}")
        # Only publish signal for symbol2 if position change is needed
        if current_pos2 != target_pos2:
            signal_type2 = "BUY" if target_pos2 > current_pos2 else "SELL"
            signal2 = SignalEvent(
                strategy_id=self.strategy_id,
                symbol=self.symbol2,
                signal_type=signal_type2,
                strength=strength,
                target_pos=target_pos2,
                signal_price=Decimal(str(self.prices2[-1])),
                metadata={**base_metadata, 'pair_symbol': self.symbol1}
            )
            self.event_bus.publish(signal2)
            signals_published.append(f"{signal_type2} {self.symbol2} to {target_pos2}")
        if signals_published:
            self.logger.info(f"Published pair signals: {', '.join(signals_published)}")
        else:
            self.logger.info(f"No signals needed - positions already at target: {self.symbol1}={current_pos1}, {self.symbol2}={current_pos2}")
    
    def _force_exit_all_positions(self, reason: str):
        """Forces exit signals for both legs when positions are misaligned"""
        pos1, pos2 = self.get_current_positions()
        if pos1 == Decimal('0') and pos2 == Decimal('0'):
            self.logger.info(f"No positions to close for {self.symbol1}/{self.symbol2}")
            return
        self.logger.info(f"Force exiting all positions: {self.symbol1}={pos1}, {self.symbol2}={pos2}, reason={reason}")
        self.publish_pair_signals(
            target_pos1=Decimal('0'),
            target_pos2=Decimal('0'),
            strength=1.0,
            metadata={
                'reason': reason,
                'force_exit': True,
                'original_pos1': float(pos1),
                'original_pos2': float(pos2)
            }
        )
        # Reset position direction
        self.position_direction = 0
    
    # ========== IMPLEMENTED ABSTRACT METHODS ==========
    
    def save_state(self) -> bool:
        """Saves pair strategy state including price history for both symbols"""
        try:
            state_dir = STATE_PATH / self.mode
            state_dir.mkdir(parents=True, exist_ok=True)
            state_file = state_dir / f"{self.strategy_id}.json"
            # Base state data that all pair strategies need
            state_data = {
                'symbol1': self.symbol1,
                'symbol2': self.symbol2,
                'lookback_window': self.lookback_window,
                'position_size': self.position_size,
                'initial_capital': self.initial_capital,
                'position_direction': self.position_direction,
                'prices1': list(self.prices1),
                'prices2': list(self.prices2),
                'saved_at': dt.datetime.now(dt.timezone.utc).isoformat()
            }
            # Allow subclasses to add custom state data
            custom_state = self.get_custom_state()
            if custom_state:
                state_data.update(custom_state)
            with open(state_file, 'w') as f:
                json.dump(state_data, f, indent=2)
            self.logger.info(f"Saved state: {len(self.prices1)}/{len(self.prices2)} price points for {self.symbol1}/{self.symbol2}")
            return True
        except Exception as e:
            self.logger.error(f"Error saving pair strategy state: {e}")
            return False
    
    def load_state(self) -> bool:
        """Loads pair strategy state including price history for both symbols"""
        try:
            state_file = STATE_PATH / self.mode / f"{self.strategy_id}.json"
            if not state_file.exists():
                self.logger.info(f"No saved state found")
                return False
            with open(state_file, 'r') as f:
                state_data = json.load(f)
            # Validate symbols match
            if (state_data.get('symbol1') != self.symbol1 or 
                state_data.get('symbol2') != self.symbol2):
                self.logger.warning(f"Saved state symbols {state_data.get('symbol1')}/{state_data.get('symbol2')} != current symbols {self.symbol1}/{self.symbol2}")
                return False
            # Note any differences to position_size or initial_capital
            if state_data.get('position_size') != self.position_size:
                self.logger.info(f"Position size has been changed from {state_data.get('position_size')} to {self.position_size} for this session")
            if state_data.get('initial_capital') != self.initial_capital:
                self.logger.info(f"Initial capital has been changed from {state_data.get('initial_capital')} to {self.initial_capital} for this session")
            # Load price histories
            saved_prices1 = state_data.get('prices1', [])
            saved_prices2 = state_data.get('prices2', [])
            self.prices1.clear()
            self.prices2.clear()
            self.prices1.extend(saved_prices1[-self.lookback_window:])  # Respect current lookback window
            self.prices2.extend(saved_prices2[-self.lookback_window:])
            # Load position direction
            self.position_direction = state_data.get('position_direction', 0)
            # Allow subclasses to load custom state data
            if not self.load_custom_state(state_data):
                self.logger.warning(f"Failed to load custom state data")
                return False
            self.logger.info(f"Loaded state: {len(self.prices1)}/{len(self.prices2)} price points @ {state_data.get('saved_at')}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to load pair strategy state: {e}")
            return False
    
    def force_eod_close(self):
        """Force closes positions for both symbols at EOD"""
        try:
            self.pause()  # Pause to prevent new signal events from being generated
            self._force_exit_all_positions("EOD_CLOSE")
        except Exception as e:
            self.logger.error(f"Error during EOD force close for {self.symbol1}/{self.symbol2}: {e}")
    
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