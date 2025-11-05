"""
Bollinger Bands + RSI Mean Reversion Strategy
@refactored_from: refactory/silver.py
@author: Enrico + Claude Code

TODO: confirm the right timeframe as well we should be aggregating to
"""

import numpy as np
from typing import Dict, Any, Optional
from decimal import Decimal
from collections import deque

from ..core.events import MarketEvent
from ..core.event_bus import EventBus
from .base_single_symbol import SingleSymbolStrategyBase

class BollingerRSIStrategy(SingleSymbolStrategyBase):
    """
    Bollinger Bands + RSI single symbol mean reversion strategy

    Enters long when price < lower_band AND rsi < rsi_long_threshold
    Enters short when price > upper_band AND rsi > rsi_short_threshold
    Exits long when price >= mid_band OR maximum holding period is exceeded
    Exits short when price <= mid_band OR maximum holding period is exceeded
    """
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str = 'UTC'):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Strategy parameters
        params = config.get('parameters', {})
        self.bollinger_k = params.get('bollinger_k', 2.0)
        self.rsi_period = params.get('rsi_period', 14)
        self.rsi_long_threshold = params.get('rsi_long_threshold', 30)
        self.rsi_short_threshold = params.get('rsi_short_threshold', 70)
        self.max_holding_period = params.get('max_holding_period', 60)
        # RSI calculation tracking
        self.rsi_gains = deque(maxlen=self.rsi_period)
        self.rsi_losses = deque(maxlen=self.rsi_period)
        # Holding tracking
        self.entry_bar_count = 0 # tracks for how many periods we've kept the entry position
        # Log initialization
        self.logger.info(f"Bollinger+RSI strategy initialized: {self.symbol}")
        self.logger.info(f"  Bollinger: period={self.lookback_window}, K={self.bollinger_k}")
        self.logger.info(f"  RSI: period={self.rsi_period}, long<{self.rsi_long_threshold}, short>{self.rsi_short_threshold}")
        self.logger.info(f"  Max holding: {self.max_holding_period} bars")
        self.logger.info(f"  Position size: {self.position_size}")
    
    def get_custom_state(self) -> Optional[Dict[str, Any]]:
        return {
            'bollinger_k': self.bollinger_k,
            'rsi_period': self.rsi_period,
            'rsi_long_threshold': self.rsi_long_threshold,
            'rsi_short_threshold': self.rsi_short_threshold,
            'max_holding_period': self.max_holding_period,
            'rsi_gains': list(self.rsi_gains),
            'rsi_losses': list(self.rsi_losses),
            'entry_bar_count': self.entry_bar_count
        }
    
    def load_custom_state(self, state_data: Dict[str, Any]) -> bool:
        # Check for parameter changes
        for param in ['bollinger_k', 'rsi_period', 'rsi_long_threshold', 'rsi_short_threshold', 'max_holding_period']:
            old_val = state_data.get(param)
            new_val = getattr(self, param)
            if old_val != new_val:
                self.logger.info(f"{param} changed from {old_val} to {new_val} for this session")
        # Restore RSI state
        self.rsi_gains.clear()
        self.rsi_gains.extend(state_data.get('rsi_gains', []))
        self.rsi_losses.clear() 
        self.rsi_losses.extend(state_data.get('rsi_losses', []))        
        # Restore position tracking
        self.entry_bar_count = state_data.get('entry_bar_count', 0)
        return True
    
    def on_market_data(self, market_event: MarketEvent):
        """Processes market data and generates signals"""
        if market_event.symbol != self.symbol:
            self.logger.warning(f"Market event for unexpected symbol {market_event.symbol}")
            return
        if not self._running:
            self.logger.info(f"Processing data while paused: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        else:
            self.logger.info(f"Processing market data: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        try:
            price = float(market_event.px_last)
            # Update RSI tracking
            self._update_rsi_tracking(price)
            # Update price history
            self.price_history.append(price)
            # Need enough data for Bollinger Bands
            if len(self.price_history) < self.lookback_window:
                self.logger.info(f"Building price history: {len(self.price_history)}/{self.lookback_window} for {self.symbol}")
                return
            # Calculate indicators
            bollinger_middle, bollinger_lower, bollinger_upper, std = self._calculate_bollinger_bands()
            current_rsi = self._calculate_rsi()
            # Log indicators
            self.log_indicator(market_event.timestamp, self.symbol, 'bollinger_middle', bollinger_middle)
            self.log_indicator(market_event.timestamp, self.symbol, 'bollinger_lower', bollinger_lower)
            self.log_indicator(market_event.timestamp, self.symbol, 'bollinger_upper', bollinger_upper)
            self.log_indicator(market_event.timestamp, self.symbol, 'rsi', current_rsi)
            self.log_indicator(market_event.timestamp, self.symbol, 'price1', price)
            self.log_indicator(market_event.timestamp, self.symbol, 'rolling_std', std)
            # Check signals
            self._check_signals(price, bollinger_middle, bollinger_lower, bollinger_upper, current_rsi, market_event)
        except Exception as e:
            self.logger.error(f"Error in market data processing: {e}", exc_info=True)
    
    def _update_rsi_tracking(self, price: float):
        """Updates RSI gain/loss tracking"""        
        if len(self.price_history) > 0:  # Ensure we have previous price
            prev_price = self.price_history[-1]
            price_change = price - prev_price
            if price_change > 0:
                self.rsi_gains.append(price_change)
                self.rsi_losses.append(0.0)
            elif price_change < 0:
                self.rsi_gains.append(0.0)
                self.rsi_losses.append(abs(price_change))
            else:
                self.rsi_gains.append(0.0)
                self.rsi_losses.append(0.0)
    
    def _calculate_bollinger_bands(self) -> tuple[float, float, float, float]:
        """Calculates Bollinger Bands from recent price history"""
        prices = np.array(self.price_history)
        middle = prices.mean()
        std = prices.std()
        lower = middle - self.bollinger_k * std
        upper = middle + self.bollinger_k * std
        return middle, lower, upper, std
    
    def _calculate_rsi(self) -> float:
        """Calculates RSI from gain/loss tracking"""
        if len(self.rsi_gains) < self.rsi_period:
            return 50.0  # Neutral RSI (since RSI in [0,100]) when insufficient data
        avg_gain = np.mean(self.rsi_gains) 
        avg_loss = np.mean(self.rsi_losses)
        if avg_loss == 0:
            return 100.0  # All gains
        rs = avg_gain / avg_loss
        rsi = 100.0 - (100.0 / (1.0 + rs))
        return rsi
    
    def _check_signals(self, price: float, bb_middle: float, bb_lower: float, bb_upper: float, 
                      rsi: float, market_event: MarketEvent):
        """Checks for entry/exit signals"""
        current_pos = self.get_current_position()
        # Update holding period tracking
        if current_pos != Decimal('0'):
            self.entry_bar_count += 1
        # Entry signals (when flat)
        if current_pos == Decimal('0'):
            if not self._running:
                # Check if we would generate signals while paused
                if (price < bb_lower and rsi < self.rsi_long_threshold) or \
                   (price > bb_upper and rsi > self.rsi_short_threshold):
                    signal_type = "LONG_ENTRY" if price < bb_lower else "SHORT_ENTRY"
                    self.log_missed_signal(market_event.timestamp, self.symbol, signal_type, "NOT_RUNNING", 
                                         market_event.px_last, {
                                             'price': price, 'bb_lower': bb_lower, 'bb_upper': bb_upper,
                                             'rsi': rsi, 'rsi_long_threshold': self.rsi_long_threshold,
                                             'rsi_short_threshold': self.rsi_short_threshold
                                         })
                return
            if price < bb_lower and rsi < self.rsi_long_threshold:
                self.logger.info(f"[LONG ENTRY SIGNAL]: Price={price:.2f} < Lower={bb_lower:.2f}, RSI={rsi:.1f} < {self.rsi_long_threshold}")
                self._generate_entry_signal("BUY", price, "LONG_ENTRY", rsi, bb_lower, bb_upper)
                self.entry_bar_count = 0
            elif price > bb_upper and rsi > self.rsi_short_threshold:
                self.logger.info(f"[SHORT ENTRY SIGNAL]: Price={price:.2f} > Upper={bb_upper:.2f}, RSI={rsi:.1f} > {self.rsi_short_threshold}")
                self._generate_entry_signal("SELL", price, "SHORT_ENTRY", rsi, bb_lower, bb_upper)
                self.entry_bar_count = 0
        # Exit signals (when positioned)
        elif current_pos > Decimal('0'):  # Long position
            exit_reason = None
            if price >= bb_middle:
                exit_reason = "BOLLINGER_MEAN_REVERT"
            elif self.entry_bar_count >= self.max_holding_period:
                exit_reason = "MAX_HOLDING_PERIOD"
            if exit_reason:
                self.logger.info(f"[LONG EXIT SIGNAL]: {exit_reason}, held {self.entry_bar_count} bars")
                self._generate_exit_signal("LONG_EXIT", exit_reason, price, rsi)
            else:
                # Log missed signals when already long
                if price < bb_lower and rsi < self.rsi_long_threshold:
                    self.log_missed_signal(market_event.timestamp, self.symbol, "LONG_ENTRY", "ALREADY_LONG", 
                                         market_event.px_last, {
                                             'price': price, 'bb_lower': bb_lower, 'rsi': rsi,
                                             'current_pos': float(current_pos), 'bars_held': self.entry_bar_count
                                         })
                elif price > bb_upper and rsi > self.rsi_short_threshold:
                    self.log_missed_signal(market_event.timestamp, self.symbol, "SHORT_ENTRY", "ALREADY_LONG",
                                         market_event.px_last, {
                                             'price': price, 'bb_upper': bb_upper, 'rsi': rsi,
                                             'current_pos': float(current_pos), 'bars_held': self.entry_bar_count
                                         })
        elif current_pos < Decimal('0'):  # Short position
            exit_reason = None
            if price <= bb_middle:
                exit_reason = "BOLLINGER_MEAN_REVERT" 
            elif self.entry_bar_count >= self.max_holding_period:
                exit_reason = "MAX_HOLDING_PERIOD"
            if exit_reason:
                self.logger.info(f"[SHORT EXIT SIGNAL]: {exit_reason}, held {self.entry_bar_count} bars")
                self._generate_exit_signal("SHORT_EXIT", exit_reason, price, rsi)
            else:
                # Log missed signals when already short
                if price < bb_lower and rsi < self.rsi_long_threshold:
                    self.log_missed_signal(market_event.timestamp, self.symbol, "LONG_ENTRY", "ALREADY_SHORT",
                                         market_event.px_last, {
                                             'price': price, 'bb_lower': bb_lower, 'rsi': rsi,
                                             'current_pos': float(current_pos), 'bars_held': self.entry_bar_count
                                         })
                elif price > bb_upper and rsi > self.rsi_short_threshold:
                    self.log_missed_signal(market_event.timestamp, self.symbol, "SHORT_ENTRY", "ALREADY_SHORT",
                                         market_event.px_last, {
                                             'price': price, 'bb_upper': bb_upper, 'rsi': rsi,
                                             'current_pos': float(current_pos), 'bars_held': self.entry_bar_count
                                         })
    
    def _generate_entry_signal(self, signal_type: str, price: float, reason: str, 
                              rsi: float, bb_lower: float, bb_upper: float):
        """Generates entry signal"""
        target_pos = Decimal(str(self.position_size)) if signal_type == "BUY" else Decimal(str(-self.position_size)) 
        # Calculate signal strength based on how extreme the conditions are
        if signal_type == "BUY":
            # Stronger signal when price is further below lower band and RSI is lower
            price_strength = max(0, (bb_lower - price) / bb_lower)
            rsi_strength = max(0, (self.rsi_long_threshold - rsi) / self.rsi_long_threshold)
        else:
            # Stronger signal when price is further above upper band and RSI is higher
            price_strength = max(0, (price - bb_upper) / bb_upper)
            rsi_strength = max(0, (rsi - self.rsi_short_threshold) / (100 - self.rsi_short_threshold))
        strength = min((price_strength + rsi_strength) / 2, 1.0)
        metadata = {
            'reason': reason,
            'rsi': rsi,
            'bollinger_lower': bb_lower,
            'bollinger_upper': bb_upper,
            'price_strength': price_strength,
            'rsi_strength': rsi_strength
        }
        self.publish_signal(signal_type, Decimal(str(target_pos)), strength, metadata)
    
    def _generate_exit_signal(self, reason: str, exit_reason: str, price: float, rsi: float):
        """Generates exit signal"""
        metadata = {
            'reason': reason,
            'exit_reason': exit_reason,
            'rsi': rsi,
            'bars_held': self.entry_bar_count,
            'price': price
        }
        self.publish_signal("SELL" if reason == "LONG_EXIT" else "BUY", Decimal('0'), 1.0, metadata)
        self.entry_bar_count = 0
