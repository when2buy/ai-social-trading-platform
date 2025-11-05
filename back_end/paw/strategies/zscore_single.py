"""
Z-Score mean reversion strategy
@refactored-from: stratagy_qqq_1min.ipynb
@author: Enrico + Claude Code
"""

import numpy as np
from typing import Dict, Any, Optional
from decimal import Decimal

from ..core.event_bus import EventBus
from ..core.events import MarketEvent
from .base_single_symbol import SingleSymbolStrategyBase

class ZScoreSingleStrategy(SingleSymbolStrategyBase):
    """
    Z-Score single symbol mean reversion strategy
    
    Enters long when z-score <= -z_entry_threshold (oversold)
    Enters short when z-score >= z_entry_threshold (overbought)
    Exits long when z-score >= -z_exit_threshold (no longer oversold)
    Exits short when z-score <= z_exit_threshold (no longer overbought)
    """
    
    def __init__(self, strategy_id: str, config: Dict[str, Any], event_bus: EventBus, timezone: str = 'UTC'):
        super().__init__(strategy_id, config, event_bus, timezone)
        # Strategy parameters
        params = config.get('parameters', {})
        self.z_entry_threshold = params.get('z_entry_threshold', 2.0)
        self.z_exit_threshold = params.get('z_exit_threshold', 0.5)
        # Log initialization
        self.logger.info(f"Z-Score mean reversion strategy initialized: {self.symbol}")
        self.logger.info(f"  Lookback: {self.lookback_window}")
        self.logger.info(f"  Entry threshold: ±{self.z_entry_threshold}")
        self.logger.info(f"  Exit threshold: ±{self.z_exit_threshold}")
        self.logger.info(f"  Position size: {self.position_size}")        
        # NOTE: We call set_broker and set_portfolio_manager (inherited from base.py) in the engine

    def get_custom_state(self) -> Optional[Dict[str, Any]]:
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
        if market_event.symbol != self.symbol:
            self.logger.warning(f"The recent Market Event recieved is for symbol {market_event.symbol}")
            return
        if not self._running:
            self.logger.info(f"Processing data while paused: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        else:
            self.logger.info(f"Processing market data: {market_event.symbol} at {market_event.timestamp} - last price: {market_event.px_last}")
        price = market_event.px_last
        # Update price history
        self.price_history.append(float(price))
        # Need full lookback window before trading
        if len(self.price_history) < self.lookback_window:
            self.logger.info(f"Building price history: {len(self.price_history)}/{self.lookback_window} for {self.symbol}")
            return
        # Calculate z-score
        prices = np.array(self.price_history)
        mean = prices.mean()
        std = prices.std()
        if std == 0:
            self.logger.warning(f"Zero standard deviation in price history for {self.symbol}")
            return
        z_score = (float(price) - mean) / std
        self.logger.info(f"The recent Market Event recieved earned a z_score of {z_score}")
        # Log the indicator values
        self.log_indicator(market_event.timestamp, self.symbol, 'z_score', z_score)
        self.log_indicator(market_event.timestamp, self.symbol, 'price1', float(price))
        self.log_indicator(market_event.timestamp, self.symbol, 'rolling_mean', mean)
        self.log_indicator(market_event.timestamp, self.symbol, 'rolling_std', std)
        # Generate signals based on z-score
        self._check_signals(z_score, price, market_event)
    
    def _check_signals(self, z_score: float, price: Decimal, market_event: MarketEvent):
        """Checks for entry/exit signals based on z-score"""
        current_pos = self.get_current_position() 
        if abs(z_score) > self.z_entry_threshold:
            self.logger.info(f"[SIGNIFICANT ZSCORE] {self.symbol}: z={z_score:.3f}, price=${price:.2f}, pos={current_pos}")
        # Entry signals (when flat)
        if current_pos == Decimal('0'):
            if not self._running:
                if abs(z_score) >= self.z_entry_threshold:
                    self.logger.info(f"Skipping entry signal, z_score={z_score}, strategy is paused")
                    signal_type = "LONG_ENTRY" if z_score <= -self.z_entry_threshold else "SHORT_ENTRY"
                    self.log_missed_signal(market_event.timestamp, self.symbol, signal_type, "NOT_RUNNING", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'price': float(price)})
                return
            if z_score <= -self.z_entry_threshold:
                # Long entry signal
                self.logger.info(f"{self.symbol}: [LONG ENTRY SIGNAL] z_score={z_score:.3f} <= -{self.z_entry_threshold}")
                self._generate_entry_signals("BUY", price, "LONG_ENTRY", z_score)
            elif z_score >= self.z_entry_threshold:
                # Short entry signal
                self.logger.info(f"{self.symbol}: [SHORT ENTRY SIGNAL] z_score={z_score:.3f} >= {self.z_entry_threshold}")
                self._generate_entry_signals("SELL", price, "SHORT_ENTRY", z_score)
        # Exit signals (when positioned)
        elif current_pos > Decimal('0'):  # Long position
            if z_score >= -self.z_exit_threshold:
                # Exit long
                self._generate_exit_signals("LONG_EXIT", z_score)
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but already long
                self.logger.info(f"{self.symbol}: Already LONG - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, self.symbol, "LONG_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'price': float(price),'current_pos': float(current_pos)})
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but we're long
                self.logger.info(f"{self.symbol}: Currently LONG - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, self.symbol, "SHORT_ENTRY", "ALREADY_LONG", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'price': float(price), 'current_pos': float(current_pos)})
        elif current_pos < Decimal('0'):  # Short position
            if z_score <= self.z_exit_threshold:
                # Exit shorts
                self._generate_exit_signals("SHORT_EXIT", z_score)
            elif z_score >= self.z_entry_threshold:
                # Would be a short entry but already short
                self.logger.info(f"{self.symbol}: Already SHORT - ignoring z_score={z_score:.3f} (would be short entry)")
                self.log_missed_signal(market_event.timestamp, self.symbol, "SHORT_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'price': float(price), 'current_pos': float(current_pos)})
            elif z_score <= -self.z_entry_threshold:
                # Would be a long entry but we're short
                self.logger.info(f"{self.symbol}: Currently SHORT - ignoring z_score={z_score:.3f} (would be long entry)")
                self.log_missed_signal(market_event.timestamp, self.symbol, "LONG_ENTRY", "ALREADY_SHORT", market_event.px_last, {'z_score': z_score, 'threshold': self.z_entry_threshold, 'price': float(price), 'current_pos': float(current_pos)})
                
    def _generate_entry_signals(self, signal_type: str, price: Decimal, reason: str, z_score: float):
        """Enters a new position"""
        target_pos = Decimal(str(self.position_size)) if signal_type == "BUY" else Decimal(str(-self.position_size)) 
        strength = min(abs(z_score)/self.z_entry_threshold, 1.0)
        metadata = {
            'reason': reason,
            'z_score': z_score,
            'lookback_mean': np.mean(self.price_history),
            'lookback_std': np.std(self.price_history),
        }
        self.publish_signal(signal_type, target_pos, strength, metadata)
        
    def _generate_exit_signals(self, reason: str, z_score: Optional[float]):
        """Closes current position"""
        current_pos = self.get_current_position()
        if current_pos == Decimal('0'):
            self.logger.info(f"No position already, so we don't need to close it")
            return
        signal_type = "SELL" if current_pos > Decimal('0') else "BUY"
        metadata = {
            'reason': reason,
            'z_score': z_score,
            'position_closed': float(current_pos),
        }
        self.publish_signal(signal_type, Decimal('0'), metadata=metadata)