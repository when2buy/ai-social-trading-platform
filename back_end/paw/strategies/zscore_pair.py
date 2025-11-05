"""
Z-Score Pair Trading Strategy
@refactored_from: best_pair_strategy.py
"""

import numpy as np
from typing import Dict, Any
from decimal import Decimal
import datetime as dt

from ..core.events import MarketEvent
from ..core.event_bus import EventBus
from .base_pair_trading import PairStrategyBase

class ZScorePairStrategy(PairStrategyBase):
    """
    Pair trading strategy using z-score mean reversion
    Trades the spread between two correlated symbols
    """
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str = 'UTC'):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Strategy-specific parameters
        params = config.get('parameters', {})
        self.z_entry_threshold = params.get('z_entry_threshold', 2.5)
        self.z_exit_threshold = params.get('z_exit_threshold', 0.1)
        # Track last update times for each symbol
        self.last_update1 = None
        self.last_update2 = None
        # Log initialization
        self.logger.info(f"Z-score mean reversion pair trading strategy initialized: {self.symbol1}, {self.symbol2}")
        self.logger.info(f"  Lookback: {self.lookback_window}")
        self.logger.info(f"  Entry threshold: ±{self.z_entry_threshold}")
        self.logger.info(f"  Exit threshold: ±{self.z_exit_threshold}")
        self.logger.info(f"  Position size: {self.position_size}")      

    def get_custom_state(self):
        return {
            'z_entry_threshold': self.z_entry_threshold,
            'z_exit_threshold': self.z_exit_threshold,
        }

    def load_custom_state(self, state_data):
        if self.z_entry_threshold != state_data.get('z_entry_threshold'):
            self.logger.info(f"Entry threshold has been changed from {state_data.get('z_entry_threshold')} to {self.z_entry_threshold} for this session")
        if self.z_exit_threshold != state_data.get('z_exit_threshold'):
            self.logger.info(f"Exit threshold has been changed from {state_data.get('z_exit_threshold')} to {self.z_exit_threshold} for this session")
        return super().load_custom_state(state_data)
    
    def on_market_data(self, market_event: MarketEvent):
        """Processes market data and generates signals"""
        if not self._running:
            self.logger.info(f"Processing data while paused: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        else:
            self.logger.info(f"Processing market data: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        try:
            timestamp = market_event.timestamp
            # Update price series based on symbol
            if market_event.symbol == self.symbol1:
                self.prices1.append(float(market_event.px_last))
                self.last_update1 = timestamp
            elif market_event.symbol == self.symbol2:
                self.prices2.append(float(market_event.px_last))  
                self.last_update2 = timestamp
            else:
                self.logger.warning(f"Received market event for unexpected symbol {market_event.symbol}")
                return
            # Only process signals and log indicators if both symbols received for this timeframe
            if not self._both_symbols_received(timestamp, market_event.symbol):
                self.logger.info(f"Waiting for other symbol's data for current timeframe. Only received {market_event.symbol} so far")
                return
            # Check if we have enough data points
            if len(self.prices1) < self.lookback_window or len(self.prices2) < self.lookback_window:
                self.logger.info(f"Building history: {self.symbol1}={len(self.prices1)}, {self.symbol2}={len(self.prices2)} / {self.lookback_window}")
                return
            # Calculate spread statistics
            prices1_arr = np.array(list(self.prices1)[-self.lookback_window:])
            prices2_arr = np.array(list(self.prices2)[-self.lookback_window:])
            log_spread = np.log(prices1_arr) - np.log(prices2_arr)
            spread_mean = log_spread.mean()
            spread_std = log_spread.std()
            if spread_std == 0:
                self.logger.warning(f"Zero standard deviation for spread between {self.symbol1} and {self.symbol2}, cannot calculate z-score")
                return
            current_spread = np.log(self.prices1[-1]) - np.log(self.prices2[-1])
            z_score = (current_spread - spread_mean) / spread_std
            self.logger.info(f"Calculated z_score of {z_score}")
            # Log the indicator values
            self.log_indicator(market_event.timestamp, market_event.symbol, 'z_score', z_score)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'current_spread', current_spread)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'spread_mean', spread_mean)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'spread_std', spread_std)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'price1', self.prices1[-1])
            self.log_indicator(market_event.timestamp, market_event.symbol, 'price2', self.prices2[-1])
            # Generate signals
            self._check_signals(z_score, market_event)
        except Exception as e:
            self.logger.error(f"Error in market data processing: {e}", exc_info=True)
    
    def _check_signals(self, z_score: float, market_event: MarketEvent):
        """Checks for entry/exit signals based on z-score"""
        # Use base class to update position direction and handle race conditions
        if not self.update_position_direction():
            return  # Force exit was triggered, abort processing
        # Get current positions for missed signal logging
        pos1, pos2 = self.get_current_positions()
        # Entry signals (when flat)
        if self.position_direction == 0:
            if not self._running:
                if abs(z_score) >= self.z_entry_threshold:
                    self.logger.info(f"Skipping entry signal, z_score = {z_score}, strategy is paused")
                    signal_type = "LONG_ENTRY" if z_score <= -self.z_entry_threshold else "SHORT_ENTRY"
                    self.log_missed_signal(market_event.timestamp, market_event.symbol, signal_type, "NOT_RUNNING", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'price1': self.prices1[-1], 'price2': self.prices2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
                return
            if z_score <= -self.z_entry_threshold:
                # Long the spread
                self.logger.info(f"[LONG ENTRY SIGNAL]: Long spread, z_score={z_score:.3f} <= -{self.z_entry_threshold}")
                self._generate_entry_signals(1, "LONG_ENTRY", z_score)
            elif z_score >= self.z_entry_threshold:
                # Short entry threshold
                self.logger.info(f"[SHORT ENTRY SIGNAL]: Short spread, z_score={z_score:.3f} >= {self.z_entry_threshold}")
                self._generate_entry_signals(-1, "SHORT_ENTRY", z_score)
        # Exit signals (when positioned)
        elif self.position_direction == 1: # Long position
            if z_score >= -self.z_exit_threshold:
                # Exit long spread
                self._generate_exit_signals("LONG_EXIT", z_score)
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but already long
                self.logger.info(f"Currently LONG spread - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "LONG_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'price1': self.prices1[-1], 'price2': self.prices2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but already long
                self.logger.info(f"Currently LONG spread - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "SHORT_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'price1': self.prices1[-1], 'price2': self.prices2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
        elif self.position_direction == -1: # Short position
            if z_score <= self.z_exit_threshold:
                # Exit short spread
                self._generate_exit_signals("SHORT_EXIT", z_score)
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but already short
                self.logger.info(f"Currently SHORT spread - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "LONG_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'price1': self.prices1[-1], 'price2': self.prices2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but already short
                self.logger.info(f"Currently SHORT spread - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "SHORT_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'price1': self.prices1[-1], 'price2': self.prices2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})

    def _generate_entry_signals(self, signal_type: int, reason: str, z_score: float):
        """Generates entry signals for both legs using base class helper"""
        # Use position_size as percentage allocation (Portfolio Manager handles conversion)
        target_pos1 = Decimal(str(self.position_size)) if signal_type == 1 else Decimal(str(-self.position_size))
        target_pos2 = Decimal(str(-self.position_size)) if signal_type == 1 else Decimal(str(self.position_size))
        self.publish_pair_signals(
            target_pos1=target_pos1,
            target_pos2=target_pos2,
            strength=min(abs(z_score) / self.z_entry_threshold, 1.0),
            metadata={
                'z_score': z_score,
                'price1': self.prices1[-1],
                'price2': self.prices2[-1],
                'spread_direction': 'long' if signal_type == 1 else 'short',
                'reason': reason
            }
        )
        # Update state
        self.position_direction = signal_type
        
    def _generate_exit_signals(self, reason: str, z_score: float):
        """Generates exit signals for both legs using base class helper"""
        self.publish_pair_signals(
            target_pos1=Decimal('0'),
            target_pos2=Decimal('0'),
            strength=1.0,
            metadata={
                'z_score': z_score,
                'price1': self.prices1[-1],
                'price2': self.prices2[-1],
                'reason': reason
            }
        )
        self.position_direction = 0