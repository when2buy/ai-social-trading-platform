"""
Data aggregation layer for the PAW system
@author: Enrico

The idea is that this subscribes to market events for all symbols and then for each strategy, packages the raw market events into aggregated market events at the right frequency for the strategy

NOTE (from Alpaca):
Minute bars are emitted right after each minute mark. They contain the trades from the previous minute. 
Bars are calculated, and available, 1 second after the close of each minute (eg the 9:31 bar is calculated at 9:32:01). Because trade data can be delivered up to 10 seconds after the actual execution, the bar is then recalculated after 30 seconds (eg the 9:31 bar is re-calculated at 9:32:30) and will include any trades received after the initial calculation.
"""

from typing import List, Optional
from decimal import Decimal
from collections import defaultdict
import logging
import datetime as dt
import json

from .events import MarketEvent
from .event_bus import EventBus
from ..strategies.base import StrategyABC
from ..utils.env_path import STATE_PATH

logger = logging.getLogger(__name__)

class AggregationState:
    """Tracks aggregation state for a (symbol, timeframe) pair"""
    def __init__(self, symbol: str, timeframe: str, timeframe_seconds: int):
        self.symbol = symbol
        self.timeframe = timeframe
        self.timeframe_seconds = timeframe_seconds
        self.accumulated_events: List[MarketEvent] = []
        self.bar_start_time: Optional[dt.datetime] = None
        self.bar_end_time: Optional[dt.datetime] = None

    def add_event(self, event: MarketEvent, source_timeframe_seconds: int):
        """Adds a market event to the current aggregation"""
        self.accumulated_events.append(event)
        if self.bar_start_time is None: 
            self.bar_start_time = self._calculate_bar_start(event.source_ts) # this is confusing but basically source_ts is the start of the bar (9:44 bar is outputted by broker at 9:45)
            self.bar_end_time = self.bar_start_time + dt.timedelta(seconds=self.timeframe_seconds-source_timeframe_seconds) # e.g. 9:45, 9:46, 9:47, 9:48, 9:49 for 5-min bar
            logger.info(f"Forming {self.timeframe} bar for {event.symbol} from {self.bar_start_time} to {self.bar_end_time}")
    
    def _calculate_bar_start(self, timestamp: dt.datetime) -> dt.datetime:
        """Calculates the bar start time for a given timestamp; necessary for non-bar market events"""
        epoch = timestamp.timestamp()
        bar_start_epoch = (epoch // self.timeframe_seconds) * self.timeframe_seconds
        return dt.datetime.fromtimestamp(bar_start_epoch, tz=timestamp.tzinfo)
    
    def compute_bar(self) -> MarketEvent:
        """Computes aggregated bar from accumulated events"""
        if not self.accumulated_events:
            raise ValueError(f"No events to aggregate for {self.symbol} at {self.timeframe}")
        px_opens = [e.px_open for e in self.accumulated_events if e.px_open is not None]
        px_highs = [e.px_high for e in self.accumulated_events if e.px_high is not None]
        px_lows = [e.px_low for e in self.accumulated_events if e.px_low is not None]
        px_closes = [e.px_close for e in self.accumulated_events if e.px_close is not None]
        px_volumes = [e.px_volume for e in self.accumulated_events if e.px_volume is not None]
        if not px_opens: # Use last price if no OHLC data available, e.g. for tick data
            prices = [e.px_last for e in self.accumulated_events if e.px_last is not None]
            if not prices:
                raise ValueError(f"No price data available for {self.symbol} at {self.timeframe}")
            px_open, px_high, px_low, px_close = prices[0], max(prices), min(prices), prices[-1]
        else:
            px_open, px_high, px_low, px_close = px_opens[0], max(px_highs), min(px_lows), px_closes[-1]
        px_volume = sum(px_volumes) if px_volumes else Decimal('0')
        last_event = self.accumulated_events[-1] # For bid/ask
        return MarketEvent(
            symbol=self.symbol,
            source_ts=self.bar_end_time,
            px_last=px_close,
            px_volume=px_volume,
            px_open=px_open,
            px_close=px_close,
            px_high=px_high,
            px_low=px_low,
            bid_price=last_event.bid_price,
            ask_price=last_event.ask_price,
            bid_size=last_event.bid_size,
            ask_size=last_event.ask_size,
            metadata={'timeframe': self.timeframe}
        )
    
    def reset(self, curr_event_ts: dt.datetime, source_timeframe_seconds: int):
        """Resets state for next bar"""
        self.accumulated_events.clear()
        self.bar_start_time = self._calculate_bar_start(curr_event_ts + dt.timedelta(seconds=source_timeframe_seconds))
        self.bar_end_time = self.bar_start_time + dt.timedelta(seconds=self.timeframe_seconds-source_timeframe_seconds)
        logger.info(f"Forming {self.timeframe} bar for {self.symbol} from {self.bar_start_time} to {self.bar_end_time}")

class AggregationLayer:
    """Aggregates market events into bars for strategies based on their defined timeframes"""
    def __init__(self, event_bus: EventBus, source_timeframe: str = '1min', mode: str = 'paper'):
        self.event_bus = event_bus
        self.mode = mode
        self.source_timeframe = source_timeframe
        self.source_timeframe_seconds = self._parse_timeframe(source_timeframe)
        self.strategy_configs = {} # strategy_id -> {'strategy': obj, 'symbols': set, 'timeframe': '5min'}
        self.subscriptions = defaultdict(list) # (symbol, timeframe) -> [strategy_ids]
        self.aggregation_states = {} # (symbol, timeframe) -> AggregationState 
        self.event_bus.subscribe(MarketEvent, self._on_raw_market_event)
        logger.info(f"AggregationLayer initialized")

    def register_strategy(self, strategy_id: str, strategy: StrategyABC, symbols: List[str], timeframe: str):
        """Registers a strategy with its desired timeframe"""
        try:
            timeframe_seconds = self._parse_timeframe(timeframe)
        except ValueError as e:
            logger.error(f"Invalid timeframe {timeframe} for strategy {strategy_id}: {e}")
            raise
        if timeframe_seconds < self.source_timeframe_seconds:
            raise ValueError(f"Strategy {strategy_id} requested {timeframe} but source data is {self.source_timeframe}")
        self.strategy_configs[strategy_id] = {
            'strategy': strategy,
            'symbols': set(symbols),
            'timeframe': timeframe,
            'timeframe_seconds': timeframe_seconds
        }
        for symbol in symbols:
            key = (symbol, timeframe)
            if strategy_id not in self.subscriptions[key]:
                self.subscriptions[key].append(strategy_id)
        logger.info(f"Registered strategy {strategy_id} for symbols {symbols} with timeframe {timeframe}")
    
    def _parse_timeframe(self, timeframe: str) -> int:
        """Parses a timeframe string into seconds"""
        import re
        match = re.match(r'^(\d+)(sec|s|min|m|hour|h|day|d)$', timeframe.lower())
        if not match:
            raise ValueError(f"Invalid timeframe format: {timeframe}")
        value, unit = int(match.group(1)), match.group(2)
        if unit in ['sec', 's']:
            return value
        elif unit in ['min', 'm']:
            return value * 60
        elif unit in ['hour', 'h']:
            return value * 3600
        elif unit in ['day', 'd']:
            return value * 86400
        else:
            raise ValueError(f"Unsupported timeframe unit: {unit}")
        
    def _on_raw_market_event(self, event: MarketEvent):
        """Processes raw market events and aggregates them into bars"""
        logger.info(f"Received market event for {event.symbol} at {event.source_ts} with price {event.px_last}")
        symbol = event.symbol
        relevant_pairs = [(s, tf) for (s, tf) in self.subscriptions.keys() if s == symbol]
        for _, timeframe in relevant_pairs:
            key = (symbol, timeframe)
            if key not in self.aggregation_states:
                timeframe_seconds = self._parse_timeframe(timeframe)
                self.aggregation_states[key] = AggregationState(symbol, timeframe, timeframe_seconds)
            state: AggregationState = self.aggregation_states[key]
            # Check if this event completes the current bar; if yes, then emit it
            if state.bar_start_time and event.source_ts >= state.bar_end_time:
                if event.source_ts == state.bar_end_time: # e.g. the 9:45 aggregated bar with bar_end_time=9:49 should contain 9:49
                    state.add_event(event, self.source_timeframe_seconds)
                try:
                    completed_bar = state.compute_bar()
                    for strategy_id in self.subscriptions[key]:
                        strategy: StrategyABC = self.strategy_configs[strategy_id]['strategy']
                        strategy.on_market_data(completed_bar)
                    logger.info(f"Emitted aggregated {timeframe} bar for {symbol} ending at {state.bar_end_time}")
                except Exception as e:
                    logger.error(f"Error computing bar for {symbol} at {timeframe}: {e}")
                if event.source_ts == state.bar_end_time:
                    state.reset(event.source_ts, self.source_timeframe_seconds)
                else:
                    state.reset(event.source_ts - dt.timedelta(seconds=self.source_timeframe_seconds), self.source_timeframe_seconds)
                    state.add_event(event, self.source_timeframe_seconds)
            else:  
                state.add_event(event, self.source_timeframe_seconds)
    
    def save_state(self):
        """Saves partial aggregation states to disk"""
        try:
            state_data = {}
            for key, state in self.aggregation_states.items():
                if state.accumulated_events:
                    state_data[f"{key[0]}+{key[1]}"] = {
                        'symbol': state.symbol,
                        'timeframe': state.timeframe,
                        'bar_start_time': state.bar_start_time.isoformat() if state.bar_start_time else None,
                        'bar_end_time': state.bar_end_time.isoformat() if state.bar_end_time else None,
                        'event_count': len(state.accumulated_events),
                        'events': [{
                            'source_ts': e.source_ts.isoformat(),
                            'px_open': str(e.px_open) if e.px_open is not None else None,
                            'px_high': str(e.px_high) if e.px_high is not None else None,
                            'px_low': str(e.px_low) if e.px_low is not None else None,
                            'px_close': str(e.px_close) if e.px_close is not None else None,
                            'px_last': str(e.px_last) if e.px_last is not None else None,
                            'px_volume': str(e.px_volume) if e.px_volume is not None else None,
                            'bid_price': str(e.bid_price) if e.bid_price is not None else None,
                            'ask_price': str(e.ask_price) if e.ask_price is not None else None,
                            'bid_size': str(e.bid_size) if e.bid_size is not None else None,
                            'ask_size': str(e.ask_size) if e.ask_size is not None else None
                        } for e in state.accumulated_events]
                    }
            if state_data:
                state_file = STATE_PATH / self.mode / 'aggregation.json'
                state_file.parent.mkdir(parents=True, exist_ok=True)
                with open(state_file, 'w') as f:
                    json.dump(state_data, f, indent=4)
                logger.info(f"Saved aggregation state to {state_file} for {len(state_data)} symbol-timeframe pairs")
        except Exception as e:
            logger.error(f"Error saving aggregation state: {e}")

    def load_state(self):
        """Loads partial aggregation states from disk"""
        try:
            state_file = STATE_PATH / self.mode / 'aggregation.json'
            if not state_file.exists():
                logger.info(f"No aggregation state file found at {state_file}")
                return
            with open(state_file, 'r') as f:
                state_data = json.load(f)
            for _, data in state_data.items():
                symbol, timeframe = data['symbol'], data['timeframe']
                timeframe_seconds = self._parse_timeframe(timeframe)
                # Only restore if we have active subscriptions for this pair
                if (symbol, timeframe) in self.subscriptions:
                    state = AggregationState(symbol, timeframe, timeframe_seconds)
                    if data['bar_start_time']:
                        state.bar_start_time = dt.datetime.fromisoformat(data['bar_start_time'])
                    if data['bar_end_time']:
                        state.bar_end_time = dt.datetime.fromisoformat(data['bar_end_time'])
                    for event_data in data['events']:
                        event = MarketEvent(
                            symbol=symbol,
                            source_ts=dt.datetime.fromisoformat(event_data['source_ts']),
                            px_open=Decimal(event_data['px_open']) if event_data['px_open'] else None,
                            px_high=Decimal(event_data['px_high']) if event_data['px_high'] else None,
                            px_low=Decimal(event_data['px_low']) if event_data['px_low'] else None,
                            px_close=Decimal(event_data['px_close']) if event_data['px_close'] else None,
                            px_last=Decimal(event_data['px_last']) if event_data['px_last'] else None,
                            px_volume=Decimal(event_data['px_volume']) if event_data['px_volume'] else None,
                            bid_price=Decimal(event_data['bid_price']) if event_data['bid_price'] else None,
                            ask_price=Decimal(event_data['ask_price']) if event_data['ask_price'] else None,
                            bid_size=Decimal(event_data['bid_size']) if event_data['bid_size'] else None,
                            ask_size=Decimal(event_data['ask_size']) if event_data['ask_size'] else None
                        )
                        state.accumulated_events.append(event)
                    self.aggregation_states[(symbol, timeframe)] = state
                    logger.info(f"Restored aggregation state for {symbol} at {timeframe} with {len(state.accumulated_events)} events")
        except Exception as e:
            logger.error(f"Error loading aggregation state: {e}")
    
    def clear_pending_bars(self):
        """Clears any pending incomplete bars at market close to avoid stale data emission next day"""
        try:
            cleared_count = 0
            for key, state in self.aggregation_states.items():
                if state.accumulated_events:
                    symbol, timeframe = key
                    event_count = len(state.accumulated_events)
                    state.accumulated_events.clear()
                    state.bar_start_time = None
                    state.bar_end_time = None
                    cleared_count += 1
                    logger.info(f"Cleared {event_count} pending events for incomplete {timeframe} bar of {symbol}")
            if cleared_count > 0:
                logger.info(f"Cleared {cleared_count} incomplete bars at market close")
            else:
                logger.info("No incomplete bars to clear at market close")
        except Exception as e:
            logger.error(f"Error clearing pending bars: {e}")