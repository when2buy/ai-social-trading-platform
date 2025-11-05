"""
Dynamic Hedge Pair Trading Strategy
@refactored-from: us_stock_1min_simple.py
"""

import numpy as np
from typing import Dict, Any
from decimal import Decimal
import datetime as dt

from ..core.events import MarketEvent
from ..core.event_bus import EventBus
from .base_pair_trading import PairStrategyBase

class DynamicHedgePairStrategy(PairStrategyBase):
    """
    Dynamic hedge pair trading strategy using rolling correlation and beta
    Uses percentage changes and dynamic hedge ratios for position sizing
    """
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str = 'UTC'):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Strategy-specific parameters
        params = config.get('parameters', {})
        self.z_entry_threshold = params.get('z_entry_threshold', 2.0)
        self.z_exit_threshold = params.get('z_exit_threshold', 0.3)
        self.z_stop_loss = params.get('z_stop_loss', 3.5)
        self.max_holding = params.get('max_holding_periods', 120) # 2 hours at 1-min bars
        from collections import deque
        self.pct_changes1 = deque(maxlen=self.lookback_window)
        self.pct_changes2 = deque(maxlen=self.lookback_window)
        self.entry_z_score = None
        self.entry_timestamp = None
        self.hedge_ratio = 1 # Initial hedge ratio, will be updated dynamically
        self.holding_periods = 0
        # Log initialization
        self.logger.info(f"Dynamic z-score mean reversion pair trading strategy initialized: {self.symbol1}, {self.symbol2}")
        self.logger.info(f"  Lookback: {self.lookback_window}")
        self.logger.info(f"  Entry threshold: ±{self.z_entry_threshold}")
        self.logger.info(f"  Exit threshold: ±{self.z_exit_threshold}")
        self.logger.info(f"  Stop loss: {self.z_stop_loss}%")
        self.logger.info(f"  Max holding periods: {self.max_holding}")
        self.logger.info(f"  Position size: {self.position_size}")      

    def get_custom_state(self):
        return {
            'z_entry_threshold': self.z_entry_threshold,
            'z_exit_threshold': self.z_exit_threshold,
            'z_stop_loss': self.z_stop_loss,
            'max_holding': self.max_holding,
            'pct_changes1': list(self.pct_changes1),
            'pct_changes2': list(self.pct_changes2),
            'entry_z_score': self.entry_z_score,
            'hedge_ratio': self.hedge_ratio,
            'holding_periods': self.holding_periods,
        }

    def load_custom_state(self, state_data):
        if self.z_entry_threshold != state_data.get('z_entry_threshold'):
            self.logger.info(f"Entry threshold has been changed from {state_data.get('z_entry_threshold')} to {self.z_entry_threshold} for this session")
        if self.z_exit_threshold != state_data.get('z_exit_threshold'):
            self.logger.info(f"Exit threshold has been changed from {state_data.get('z_exit_threshold')} to {self.z_exit_threshold} for this session")
        if self.z_stop_loss != state_data.get('z_stop_loss'):
            self.logger.info(f"Stop loss has been changed from {state_data.get('z_stop_loss')} to {self.z_stop_loss} for this session")
        if self.max_holding != state_data.get('max_holding'):
            self.logger.info(f"Max holding periods has been changed from {state_data.get('max_holding')} to {self.max_holding} for this session")
        # Load percentage change histories
        saved_pct1 = state_data.get('pct_changes1', [])
        saved_pct2 = state_data.get('pct_changes2', [])
        self.pct_changes1.clear()
        self.pct_changes2.clear()
        self.pct_changes1.extend(saved_pct1[-self.lookback_window:])
        self.pct_changes2.extend(saved_pct2[-self.lookback_window:])
        # Restore strategy state
        self.entry_z_score = state_data.get('entry_z_score')
        self.hedge_ratio = state_data.get('hedge_ratio', 1.0)
        self.holding_periods = state_data.get('holding_periods', 0)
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
                # Calculate percentage change if we have previous price
                if len(self.prices1) > 0:
                    pct_change = (float(market_event.px_last) / self.prices1[-1]) - 1
                    self.pct_changes1.append(pct_change)
                # Append current price to base class deque
                self.prices1.append(float(market_event.px_last))
            elif market_event.symbol == self.symbol2:
                # Calculate percentage change if we have previous price
                if len(self.prices2) > 0:
                    pct_change = (float(market_event.px_last) / self.prices2[-1]) - 1
                    self.pct_changes2.append(pct_change)
                # Append current price to base class deque
                self.prices2.append(float(market_event.px_last))
            else:
                self.logger.warning(f"Received market event for unexpected symbol {market_event.symbol}")
                return
            if not self._both_symbols_received(timestamp, market_event.symbol):
                self.logger.info(f"Waiting for other symbol's data for current timeframe. Only received {market_event.symbol} so far")
                return
            # Check if we have enough data points
            if len(self.pct_changes1) < self.lookback_window or len(self.pct_changes2) < self.lookback_window:
                self.logger.info(f"Building history: {self.symbol1}={len(self.pct_changes1)}, {self.symbol2}={len(self.pct_changes2)} / {self.lookback_window}")
                return
            # Calculate dynamic hedge ratios via OLS
            pct_changes1_arr = np.array(list(self.pct_changes1)[-self.lookback_window:])
            pct_changes2_arr = np.array(list(self.pct_changes2)[-self.lookback_window:])
            cov = np.cov(pct_changes1_arr, pct_changes2_arr)[0][1]
            var2 = np.var(pct_changes2_arr)
            if var2 == 0:
                self.logger.warning(f"Zero variance for {self.symbol2} pct_changes, cannot calculate hedge ratio")
                return
            self.hedge_ratio = cov / var2
            if abs(self.hedge_ratio) >= 10.0:
                self.logger.warning(f"Extreme hedge ratio {self.hedge_ratio:.3f} for {self.symbol1}, {self.symbol2}")
            # Calculate spread
            spread_pct_changes = pct_changes1_arr - self.hedge_ratio * pct_changes2_arr
            spread_mean = spread_pct_changes.mean()
            spread_std = spread_pct_changes.std()
            if spread_std == 0:
                self.logger.warning(f"Zero standard deviation for spread between {self.symbol1} and {self.symbol2}, cannot calculate z-score")
                return
            current_spread = self.pct_changes1[-1] - self.hedge_ratio * self.pct_changes2[-1]
            z_score = (current_spread - spread_mean) / spread_std
            self.logger.info(f"Calculated z_score of {z_score}")
            # Log the indicator values
            self.log_indicator(market_event.timestamp, market_event.symbol, 'z_score', z_score)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'hedge_ratio', self.hedge_ratio)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'current_spread', current_spread)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'spread_mean', spread_mean)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'spread_std', spread_std)
            self.log_indicator(market_event.timestamp, market_event.symbol, 'pct_change1', self.pct_changes1[-1])
            self.log_indicator(market_event.timestamp, market_event.symbol, 'pct_change2', self.pct_changes2[-1])
            self.log_indicator(market_event.timestamp, market_event.symbol, 'price1', self.prices1[-1])
            self.log_indicator(market_event.timestamp, market_event.symbol, 'price2', self.prices2[-1])
            # Generate signals
            self._check_signals(z_score, market_event, timestamp)
        except Exception as e:
            self.logger.error(f"Error in market data processing: {e}", exc_info=True)
    
    def _check_signals(self, z_score: float, market_event: MarketEvent, timestamp: dt.datetime):
        """Checks for entry/exit signals based on z-score"""
        if not self.update_position_direction():
            return  # Force exit was triggered, abort processing
        # Get current positions for missed signal logging
        pos1, pos2 = self.get_current_positions()
        if self.entry_timestamp:
            # Calculate periods based on data timestamps
            time_elapsed = (timestamp - self.entry_timestamp).total_seconds()
            self.holding_periods = int(time_elapsed / 60)  # Convert to minutes
        # Entry signals (when flat)
        if self.position_direction == 0:
            if not self._running:
                if abs(z_score) >= self.z_entry_threshold:
                    self.logger.info(f"Skipping entry signal, z_score = {z_score}, strategy is paused")
                    signal_type = "LONG_ENTRY" if z_score <= -self.z_entry_threshold else "SHORT_ENTRY"
                    self.log_missed_signal(market_event.timestamp, market_event.symbol, signal_type, "NOT_RUNNING", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'pctchange1': self.pct_changes1[-1], 'pctchange2': self.pct_changes2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
                return
            if z_score <= -self.z_entry_threshold:
                # Long the spread
                self.logger.info(f"[LONG ENTRY SIGNAL]: Long spread, z_score={z_score:.3f} <= -{self.z_entry_threshold}")
                self._generate_entry_signals(1, "LONG_ENTRY", z_score, market_event)
            elif z_score >= self.z_entry_threshold:
                # Short entry threshold
                self.logger.info(f"[SHORT ENTRY SIGNAL]: Short spread, z_score={z_score:.3f} >= {self.z_entry_threshold}")
                self._generate_entry_signals(-1, "SHORT_ENTRY", z_score, market_event)
        elif self.position_direction == 1: # Long position
            if self.holding_periods >= self.max_holding:
                self.logger.info(f"[MAX HOLDING REACHED] Exiting long spread after {self.holding_periods} periods")
                self._generate_exit_signals("MAX_HOLDING_REACHED", z_score)
            elif self.entry_z_score and abs(z_score - self.entry_z_score) >= self.z_stop_loss:
                self.logger.info(f"[STOP LOSS TRIGGERED] Exiting long spread due to stop loss, z_score={z_score:.3f}, entry_z_score={self.entry_z_score:.3f}")
                self._generate_exit_signals("ZSCORE_STOP_LOSS", z_score)
            elif z_score >= -self.z_exit_threshold:
                # Exit long spread
                self._generate_exit_signals("LONG_EXIT", z_score)
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but already long
                self.logger.info(f"Currently LONG spread - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "LONG_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'pctchange1': self.pct_changes1[-1], 'pctchange2': self.pct_changes2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but already long
                self.logger.info(f"Currently LONG spread - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "SHORT_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'pctchange1': self.pct_changes1[-1], 'pctchange2': self.pct_changes2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
        elif self.position_direction == -1: # Short position
            if self.holding_periods >= self.max_holding:
                self.logger.info(f"[MAX HOLDING REACHED] Exiting short spread after {self.holding_periods} periods")
                self._generate_exit_signals("MAX_HOLDING_REACHED", z_score)
            elif self.entry_z_score and abs(z_score - self.entry_z_score) >= self.z_stop_loss:
                self.logger.info(f"[STOP LOSS TRIGGERED] Exiting short spread due to stop loss, z_score={z_score:.3f}, entry_z_score={self.entry_z_score:.3f}")
                self._generate_exit_signals("ZSCORE_STOP_LOSS", z_score)
            elif z_score <= self.z_exit_threshold:
                # Exit short spread
                self._generate_exit_signals("SHORT_EXIT", z_score)
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but already short
                self.logger.info(f"Currently SHORT spread - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "LONG_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'pctchange1': self.pct_changes1[-1], 'pctchange2': self.pct_changes2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but already short
                self.logger.info(f"Currently SHORT spread - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, market_event.symbol, "SHORT_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'position_direction': self.position_direction, 'pctchange1': self.pct_changes1[-1], 'pctchange2': self.pct_changes2[-1], 'pos1': float(pos1), 'pos2': float(pos2)})
    
    def _generate_entry_signals(self, signal_type: int, reason: str, z_score: float, market_event: MarketEvent):
        """Generates entry signals for both legs"""
        # Use position_size as percentage allocation with hedge ratio (Portfolio Manager handles conversion)
        target_pos1 = Decimal(str(self.position_size)) if signal_type == 1 else Decimal(str(-self.position_size))
        target_pos2 = Decimal(str(-self.position_size)) if signal_type == 1 else Decimal(str(self.position_size))
        # Use base class helper to publish signals
        self.publish_pair_signals(
            target_pos1=target_pos1,
            target_pos2=target_pos2,
            strength=min(abs(z_score) / self.z_entry_threshold, 1.0),
            metadata={
                'z_score': z_score,
                'price1': self.prices1[-1],
                'price2': self.prices2[-1],
                'pctchange1': self.pct_changes1[-1],
                'pctchange2': self.pct_changes2[-1],
                'hedge_ratio': self.hedge_ratio,
                'spread_direction': 'long' if signal_type == 1 else 'short',
                'reason': reason
            }
        )
        # Update state
        self.position_direction = signal_type
        self.entry_z_score = z_score
        self.holding_periods = 0
        self.entry_timestamp = market_event.timestamp
        
    def _generate_exit_signals(self, reason: str, z_score: float):
        """Generates exit signals for both legs"""
        self.publish_pair_signals(
            target_pos1=Decimal('0'),
            target_pos2=Decimal('0'),
            strength=1.0,
            metadata={
                'z_score': z_score,
                'price1': self.prices1[-1],
                'price2': self.prices2[-1],
                'pctchange1': self.pct_changes1[-1],
                'pctchange2': self.pct_changes2[-1],
                'hedge_ratio': self.hedge_ratio,
                'reason': reason
            }
        )
        # Reset state
        self.position_direction = 0
        self.entry_z_score = None
        self.holding_periods = 0