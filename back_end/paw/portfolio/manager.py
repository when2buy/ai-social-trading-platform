"""
PM layer for the PAW system
@author: Enrico
"""

import logging
import csv
import json
from typing import Dict, Any
import datetime as dt
from decimal import Decimal
import pytz

from ..core.events import SignalEvent, FillEvent, OrderEvent, OrderSide, OrderType, TerminalOrderEvent, MarketEvent
from ..core.event_bus import EventBus
from ..brokers.base import BrokerABC
from .performance import PerformanceTracker
from ..utils.order_id import OrderIDGenerator
from ..utils.env_path import INDICATORS_LOG_PATH
from ..supabase.client import SupabaseClient

logger = logging.getLogger(__name__)

class PortfolioManager:
    
    def __init__(self, broker: BrokerABC, event_bus: EventBus, timezone: str, mode: str = 'paper', supabase_client: SupabaseClient =None, session_id: str = None):
        self.broker = broker
        self.event_bus = event_bus
        self.mode = mode
        # Supabase integration (optional)
        self.supabase_client = supabase_client
        self.session_id = session_id
        self.timezone = pytz.timezone(timezone) if isinstance(timezone, str) else timezone
        if not isinstance(self.timezone, pytz.BaseTzInfo):
            raise ValueError(f"Inavlid timezone: {timezone}. Must be a valid pytz timezone string or BaseTzInfo object")
        # Position tracking
        self.positions : Dict[str, Decimal] = {} # symbol -> quantity; this is updated only after fills and should only be used for fill-related processing (i.e. not for signal generation)
        self.pending_flips = {} # symbol -> {'first_order_id': str, 'second_order': OrderEvent, 'first_done': False, 'created_at': dt.datetime)
        self.pending_orders = {} # symbol -> OrderEvent
        self.last_fill_timestamps = {} # symbol -> dt.datetime; tracks last fill time to prevent stale market events 
        self.flip_timeout_seconds = 30 # Max time to wait for a flip to complete before giving up
        # PnL tracking
        self.avg_entry_prices = {}
        self.entry_commissions = {}  # Track commission paid when opening positions
        # Transaction costs
        self.commission_rate = self.broker.commission_rate
        # Performance tracking
        self.performance = PerformanceTracker(self.mode, supabase_client, session_id)
        self.performance.load_state()
        # Order ID generation
        self.order_id_generator = OrderIDGenerator(broker=self.broker)
        # Initialize positions
        self.init_positions()
    
    def init_positions(self):
        """Initializes positions by checking with broker; formerly called sync_positions() and used to sync positions but was deemed unneccessary"""
        try:
            broker_positions = self.broker.get_positions()
            # Track which symbols we've seen from broker
            broker_symbols = set()
            for symbol, info in broker_positions.items():
                broker_symbols.add(symbol)
                qty = info.get('qty', Decimal('0')) 
                old_qty = self.positions.get(symbol, Decimal('0'))
                if old_qty != qty:
                    logger.info(f"Synced position for {symbol}: {old_qty} -> {qty} shares")
                    self.positions[symbol] = qty
                if qty != 0 and symbol not in self.avg_entry_prices: # triggers only at the start if we had a pre-existing position
                    avg_entry_price = info.get('avg_entry_price', Decimal('0'))
                    if avg_entry_price > 0:
                        self.avg_entry_prices[symbol] = avg_entry_price
                        logger.info(f"Synced average entry price for {symbol}: ${avg_entry_price:.2f}")
                    else:
                        logger.warning(f"Avg entry price for {qty} of {symbol} is zero, skipping")
            # Remove positions that are no longer in broker
            for symbol in list(self.positions.keys()):
                if symbol not in broker_symbols:
                    logger.info(f"Removing position for {symbol} as it no longer exists in broker")
                    del self.positions[symbol]
                    del self.avg_entry_prices[symbol]
            logger.info(f"Positions synced with broker: {len(self.positions)} positions")
        except Exception as e:
            logger.error(f"Failed to sync positions: {e}")

    def _mark_order_pending(self, symbol: str, order: OrderEvent):
        """Marks a symbol as having pending orders"""
        self.pending_orders[symbol] = order
        logger.info(f"Marked {symbol} as having pending order: {order.order_id} ({order.side.name} {order.qty} shares) by {order.strategy_id} with client_id {order.client_order_id}")
    
    def _unmark_order_pending(self, symbol: str):
        """Unmarks a symbol as having pending orders"""
        if symbol in self.pending_orders:
            del self.pending_orders[symbol]
            logger.info(f"Unmarked {symbol} as having pending orders")

    def set_strategy_info(self, strategy_info: Dict[str, Any]):
        """Sets strategy information for performance tracking"""
        self.performance.set_strategy_info(strategy_info)
        logger.info(f"Strategy info set in portfolio manager for {len(strategy_info)} strategies")

    #==== SIGNAL PROCESSING
            
    def process_signal(self, signal: SignalEvent):
        """Converts signal to order"""
        # Check if we already have pending orders for the symbol of this signal
        if signal.symbol in self.pending_orders:
            pending_order = self.pending_orders[signal.symbol]
            logger.warning(f"SIGNAL REJECTED for {signal.symbol} - pending order already exists\n"
                    f"  Pending: {pending_order.side} {pending_order.qty} @ {pending_order.order_type} (ID: {pending_order.order_id}, CLIENT ID: {pending_order.client_order_id}, STRATEGY: {pending_order.strategy_id})\n"
                    f"  Rejected: {signal.signal_type} to target_pos={signal.target_pos} from {signal.strategy_id} (metadata: {signal.metadata})")
            self._log_missed_signal_to_strategy(signal, f"Pending order {pending_order.order_id} already exists")
            return
        # Check if we're mid-flip for this symbol
        self._check_flip_timeouts()
        if signal.symbol in self.pending_flips:
            logger.warning(f"SIGNAL REJECTED for {signal.symbol} - position flip in progress")
            # NOTE: the idea is that if we queue the signal, it might not be an optimal entry point anymore, so we just skip it; if we don't queue the signal and just go ahead with it, then we may end up with a position flip that is not allowed by Alpaca
            self._log_missed_signal_to_strategy(signal, "Position flip in progress")
            return        
        # TODO: Check if we have enough equity/buying power to actually make the order
        # Get current and target positions of the symbol associated with the signal event
        # NOTE: we do not call self.sync_positions() to try to update portfolio positions; our solution instead is to just rely solely on broker positions for signal processing (since portfolio positions is for fill event processing anyways and shouldn't have anything to do with signals)
        signal_price_str = f"{signal.signal_price:.3f}" if signal.signal_price else "N/A"
        try:
            broker_positions = self.broker.get_positions() 
            current_pos = broker_positions.get(signal.symbol, {}).get('qty', 0)
        except Exception as e:
            logger.error(f"Failed to get broker positions for signal processing: {e}", exc_info=True)
            self._log_missed_signal_to_strategy(signal, f"Broker error getting positions: {str(e)}")
            return
        target_pos = signal.target_pos
        if target_pos != 0: # Size position dynamically
            # Get strategy's total PnL and current equity (use float throughout like greedy branch)
            initial_capital = signal.metadata.get('initial_capital', 10000)
            strategy_pnl = self.performance.get_strategy_total_pnl(signal.strategy_id)
            current_equity = initial_capital + float(strategy_pnl)
            # Calculate dynamic position size based on strategy type
            if signal.metadata.get('pair_trade'):
                hedge_ratio = signal.metadata.get('hedge_ratio')
                if hedge_ratio is not None:
                    # Dynamic hedge pair - allocate based on hedge ratio relative to symbol1
                    symbol1 = signal.metadata.get('symbol1')
                    if signal.symbol == symbol1:
                        # Symbol1 gets base allocation
                        total_weight = 1 + abs(hedge_ratio)
                        allocation = float(abs(target_pos)) * current_equity / total_weight
                    else:
                        # Symbol2 gets hedge ratio weighted allocation
                        total_weight = 1 + abs(hedge_ratio)  
                        allocation = float(abs(target_pos)) * current_equity * abs(hedge_ratio) / total_weight
                else:
                    # Equal weight pair - split 50/50
                    allocation = float(abs(target_pos)) * current_equity / 2
            else:
                # Single symbol - use full allocation
                allocation = float(abs(target_pos)) * current_equity
            if allocation > current_equity:
                logger.info(f"Levered position: allocating ${allocation}, even though current equity is ${current_equity}")
            # Calculate actual share quantity
            if not signal.signal_price or signal.signal_price <= 0:
                logger.error(f"Invalid signal price for {signal.strategy_id}: {signal.signal_price} - cannot calculate position size")
                self._log_missed_signal_to_strategy(signal, f"Invalid signal price: {signal.signal_price}")
                return
            dynamic_qty = int(allocation / float(signal.signal_price))
            if dynamic_qty > 0:
                # Apply sign from target_pos
                old_target = target_pos
                target_pos = Decimal(dynamic_qty) if target_pos > 0 else Decimal(-dynamic_qty)
                logger.info(f"Dynamic sizing: {signal.strategy_id} adjusted from {old_target} to {target_pos} "
                        f"(equity=${current_equity:.2f}, allocation=${allocation:.2f})")
            else:
                logger.warning(f"Dynamic sizing calculated int({allocation}/{float(signal.signal_price)}) = 0 shares for {signal.strategy_id} - skipping signal")
                self._log_missed_signal_to_strategy(signal, f"Zero shares calculated by dynamic sizing: int({allocation}/{float(signal.signal_price)})")
                return
        # If we've made it thus far, the signal deserves to be processed
        logger.info(f"Processing signal: {signal.signal_type} for {signal.symbol} by {signal.strategy_id}"
                    f" (target_pos: {target_pos}, strength: {signal.strength}, signal_price: {signal_price_str}, metadata: {signal.metadata})")
        # Calculate position change needed
        pos_change = target_pos - current_pos
        if pos_change == 0:
            logger.info(f"Already at target position for {signal.symbol}: {current_pos}")
            self._log_missed_signal_to_strategy(signal, "Already at target position")
            return
        # Check if this is a flip (i.e. if it crosses zero)
        is_flip = (current_pos > 0 and target_pos < 0) or (current_pos < 0 and target_pos > 0)
        if is_flip: # If it's a flip, we need to handle it carefully because Alpaca does not allow flipping in one order
            self._create_flip_orders(signal, current_pos, target_pos)
        else:
            if pos_change > 0: # Need to buy
                if current_pos >= 0: # Already long or flat
                    self._create_and_publish_order(signal, OrderSide.BUY, int(pos_change), f"INCREASING_LONG_{pos_change}")
                else: # Reducing short position
                    self._create_and_publish_order(signal, OrderSide.BUY_TO_COVER, int(pos_change), f"REDUCE_SHORT_{pos_change}")
            else: # Need to sell
                if current_pos <= 0: # Already short or flat
                    self._create_and_publish_order(signal, OrderSide.SELL_TO_SHORT, int(abs(pos_change)), f"INCREASING_SHORT_{abs(pos_change)}")
                else: # Reducing long position
                    self._create_and_publish_order(signal, OrderSide.SELL, int(abs(pos_change)), f"REDUCE_LONG_{abs(pos_change)}")
    
    def _log_missed_signal_to_strategy(self, signal: SignalEvent, reason: str):
        """Logs missed signals back to the strategy"""
        try:
            if self.supabase_client and self.session_id:
                missed_signal_data = {
                    'timestamp': signal.timestamp.isoformat() if signal.timestamp.tzinfo else signal.timestamp.replace(tzinfo=pytz.UTC).isoformat(),
                    'strategy_id': signal.strategy_id,
                    'symbol': signal.symbol,
                    'signal_type': signal.signal_type,
                    'reason': reason,
                    'target_position': signal.target_pos,
                    'current_position': self.positions.get(signal.symbol, Decimal('0')),
                    'signal_price': signal.signal_price if signal.signal_price else None,
                    'metadata': {
                        'signal_strength': signal.strength,
                        'signal_metadata': signal.metadata
                    }
                }
                self.supabase_client.log_missed_signal(self.session_id, missed_signal_data)
            else: # Manual CSV fallback only if no Supabase client
                timestamp = signal.timestamp    
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=pytz.UTC)
                local_timestamp = timestamp.astimezone(self.timezone)
                date = local_timestamp.date()
                missed_signals_filename = INDICATORS_LOG_PATH / self.mode / f"missed_signals_{date.strftime('%Y-%m-%d')}.csv"
                missed_signals_filename.parent.mkdir(parents=True, exist_ok=True)
                if not missed_signals_filename.exists():
                    with open(missed_signals_filename, 'w', newline='') as f:
                        writer = csv.writer(f)
                        writer.writerow(['timestamp', 'strategy_id', 'symbols', 'signal_type', 'reason', 'target_position', 'current_position' 'signal_price', 'metadata'])
                with open(missed_signals_filename, 'a', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow([local_timestamp, signal.strategy_id, signal.symbol, signal.signal_type, reason, signal.target_pos, self.positions.get(signal.symbol, Decimal('0')), signal.signal_price, json.dumps({'signal_strength': signal.strength, 'target_pos': float(signal.target_pos), 'signal_metadata': signal.metadata})])
        except Exception as e:
            logger.error(f"Failed to log missed signal for strategy {signal.strategy_id}: {e}", exc_info=True)

    def _create_flip_orders(self, signal: SignalEvent, current_pos: Decimal, target_pos: Decimal):
        """Creates two orders for position flip"""
        symbol = signal.symbol
        signal_price_str = f"{signal.signal_price:.3f}" if signal.signal_price else "N/A"
        order_id1 = self.order_id_generator.generate()
        order_id2 = self.order_id_generator.generate()
        client_order_id1 = f"{order_id1}~{signal.strategy_id}~{signal_price_str}"
        client_order_id2 = f"{order_id2}~{signal.strategy_id}~{signal_price_str}"
        if current_pos < 0 and target_pos > 0: # Short to long
            direction = 'short_to_long'
            # Cover short
            cover_qty = abs(current_pos)
            first_order = OrderEvent(
                order_id=order_id1,
                client_order_id=client_order_id1,
                strategy_id=signal.strategy_id,
                symbol=symbol,
                side=OrderSide.BUY_TO_COVER,
                qty=Decimal(str(cover_qty)),
                order_type=OrderType.MARKET,
                metadata={
                    'signal_strength': signal.strength,
                    'signal_metadata': signal.metadata,
                    'reason': f"COVER_SHORT_{cover_qty}",
                    'flip_direction': direction
                }
            )
            # Open long
            second_order = OrderEvent(
                order_id=order_id2,
                client_order_id=client_order_id2,
                strategy_id=signal.strategy_id,
                symbol=symbol,
                side=OrderSide.BUY,
                qty=Decimal(str(target_pos)),
                order_type=OrderType.MARKET,
                metadata={
                    'signal_strength': signal.strength,
                    'signal_metadata': signal.metadata,
                    'reason': f"OPEN_LONG_{target_pos}",
                    'flip_direction': direction
                }
            )
        elif current_pos > 0 and target_pos < 0: # Long to short
            direction = 'long_to_short'
            # Close long
            cover_qty = current_pos
            first_order = OrderEvent(
                order_id=order_id1,
                client_order_id=client_order_id1,
                strategy_id=signal.strategy_id,
                symbol=symbol,
                side=OrderSide.SELL,
                qty=Decimal(str(cover_qty)),
                order_type=OrderType.MARKET,
                metadata={
                    'signal_strength': signal.strength,
                    'signal_metadata': signal.metadata,
                    'reason': f"CLOSE_LONG_{cover_qty}",
                    'flip_direction': direction
                }
            )
            # Open short
            second_order = OrderEvent(
                order_id=order_id2,
                client_order_id=client_order_id2,
                strategy_id=signal.strategy_id,
                symbol=symbol,
                side=OrderSide.SELL_TO_SHORT,
                qty=Decimal(str(abs(target_pos))),
                order_type=OrderType.MARKET,
                metadata={
                    'signal_strength': signal.strength,
                    'signal_metadata': signal.metadata,
                    'reason': f"OPEN_SHORT_{abs(target_pos)}",
                    'flip_direction': direction
                }
            )
        else:
            logger.error(f"Invalid position flip from {current_pos} to {target_pos} for {symbol}")
            return
        # Track pending flip
        self.pending_flips[symbol] = {
            'first_order_id': first_order.order_id,
            'second_order': second_order,
            'first_done': False,
            'created_at': dt.datetime.now(dt.timezone.utc)
        }
        self._mark_order_pending(first_order.symbol, first_order)
        # Only publish first order (process_fill will trigger the second one for us after first is done)
        self.event_bus.publish(first_order)
        logger.info(f"Position flip initiated for {symbol}: {direction}, first_order: {first_order.order_id}")

    def _create_and_publish_order(self, signal: SignalEvent, side: OrderSide, qty: int, reason: str):
        """Creates and publishes a single order"""
        # Validate quantity
        if qty <= 0:
            logger.error(f"Invalid order quantity {qty} for {signal.symbol}, skipping order creation")
            return
        order_id = self.order_id_generator.generate()
        signal_price_str = f"{signal.signal_price:.3f}" if signal.signal_price else "N/A"
        client_order_id = f"{order_id}~{signal.strategy_id}~{signal_price_str}"
        # Create order event
        order = OrderEvent(
            order_id=order_id,
            client_order_id=client_order_id,
            strategy_id=signal.strategy_id,
            symbol=signal.symbol,
            side=side,
            qty=Decimal(str(qty)),
            order_type=OrderType.MARKET,  # for simplicity, using market orders
            metadata={
                'signal_strength': signal.strength,
                'signal_metadata': signal.metadata,
                'reason': reason,
                'original_string_type': signal.signal_type
            }
        )
        # Publish order
        self._mark_order_pending(order.symbol, order)
        self.event_bus.publish(order)
        logger.info(f"[PUBLISHED ORDER-EVENT]: {order.order_id} for {signal.symbol} - {side} {qty} (reason: {reason})")

    #==== FILL PROCESSING
    
    def process_fill(self, fill: FillEvent):
        """Records FillEvent"""
        self._check_flip_timeouts()
        symbol = fill.symbol 
        logger.info(f"Processing fill for {symbol}: {fill.filled_qty} @ ${fill.fill_price:.2f}") 
        try:
            # Unmark order as pending if it's the final fill for the order
            if not fill.is_partial:
                if symbol in self.pending_flips:
                    if fill.order_id == self.pending_flips[symbol]['first_order_id']: # first order was just filled
                        self._mark_order_pending(symbol, self.pending_flips[symbol]['second_order'])
                else: # not part of a flip
                    self._unmark_order_pending(symbol)
            # Update portfolio-side positions
            old_pos = self.positions.get(symbol, Decimal('0'))
            fill_side_multiplier = 1 if fill.side in [OrderSide.BUY, OrderSide.BUY_TO_COVER] else -1
            self.positions[symbol] = old_pos + (fill.filled_qty * fill_side_multiplier)
            # Store old average entry price before updating for equity calculation
            old_avg_entry_price = self.avg_entry_prices.get(symbol, Decimal('0'))
            # Calculate PnL
            realized_pnl_gross = Decimal('0')
            realized_pnl_net = Decimal('0')
            commission = fill.commission 
            if symbol not in self.avg_entry_prices or self.avg_entry_prices[symbol] == 0:
                if old_pos == 0: # Opening a new position
                    self.avg_entry_prices[symbol] = fill.fill_price
                    # Track entry commission separately
                    if symbol not in self.entry_commissions:
                        self.entry_commissions[symbol] = Decimal('0')
                    self.entry_commissions[symbol] = commission
                    logger.info(f"Opening new position for {symbol}: average entry price set to ${self.avg_entry_prices[symbol]:.2f}, entry commission ${commission:.2f}") 
                else: # We have a position but no average price - which should NOT happen
                    logger.error(f"No average entry price for {symbol} despite having a prior position of {old_pos}")
                    # Fallback to broker's average price
                    broker_position = self.broker.get_position(symbol)
                    broker_avg_entry_price = broker_position.get('avg_entry_price', fill.avg_fill_price)
                    self.avg_entry_prices[symbol] = broker_avg_entry_price
            else:
                if (old_pos > 0 and fill_side_multiplier < 0) or (old_pos < 0 and fill_side_multiplier > 0): # Reducing position
                    if old_pos > 0: # Selling long
                        realized_pnl_gross = fill.filled_qty * (fill.fill_price - self.avg_entry_prices[symbol]) 
                    else: # Covering short
                        realized_pnl_gross = fill.filled_qty * (self.avg_entry_prices[symbol] - fill.fill_price)
                    # Calculate proportional commission for partial closes
                    proportion_closed = fill.filled_qty / abs(old_pos)
                    # Partial close - only take a fair share of the commission cost
                    proportional_entry_commission = self.entry_commissions.get(symbol, Decimal('0')) * proportion_closed
                    realized_pnl_net = realized_pnl_gross - proportional_entry_commission - commission
                    # Update remaining commission for the remaining position
                    self.entry_commissions[symbol] = self.entry_commissions.get(symbol, Decimal('0')) * (1 - proportion_closed)
                else: # Adding to position, no PnL 
                    total_abs_qty = abs(old_pos) + fill.filled_qty
                    if total_abs_qty != 0:
                        self.avg_entry_prices[symbol] = (abs(old_pos) * self.avg_entry_prices[symbol] + fill.filled_qty * fill.avg_fill_price) / total_abs_qty
                    self.entry_commissions[symbol] += commission
            # If position was fully cut, reset average price and entry commissions
            if self.positions[symbol] == 0:
                self.avg_entry_prices[symbol] = Decimal('0')
                self.entry_commissions[symbol] = Decimal('0')
            # Calculate slippage
            # NOTE: positive = BAD, negative = GOOD since we can interpret slippage as a cost
            slippage = Decimal('0')
            signal_price = fill.signal_price
            if signal_price:
                slippage_per_share = fill.fill_price - signal_price
                slippage = fill_side_multiplier * slippage_per_share * fill.filled_qty
            else:
                logger.warning(f"No signal price found for fill {fill.order_id}")
            # Handle flipping
            if symbol in self.pending_flips:
                flip_info = self.pending_flips[symbol]
                if fill.order_id == flip_info['first_order_id']: # Fill is for first order
                    if fill.is_partial:
                        logger.warning(f"Partial fill for first flip order {fill.order_id} ({fill.cumulative_filled_qty}/{fill.total_order_qty} shares filled so far)")
                    else: # First order completely filled, so we should send second
                        logger.info(f"First flip order completed for {symbol}, sending second order")
                        self.event_bus.publish(flip_info['second_order'])
                        flip_info['first_done'] = True
                elif flip_info.get('first_done'): # Fill is for second order
                    if fill.is_partial:
                        logger.warning(f"Partial fill for second flip order {fill.order_id} ({fill.cumulative_filled_qty}/{fill.total_order_qty} shares filled so far)")
                    else: # Flip is complete
                        logger.info(f"Second flip order completed for {symbol}, removing from pending flips")
                        del self.pending_flips[symbol]
            # Record trade
            signal_metadata = {}
            if fill.metadata and 'signal_metadata' in fill.metadata:
                signal_metadata = fill.metadata['signal_metadata']
            side = 'BUY' if fill.side in [OrderSide.BUY, OrderSide.BUY_TO_COVER] else 'SELL'
            self.performance.record_trade(
                timestamp=fill.fill_ts,
                order_id=fill.order_id,
                broker_order_id=fill.broker_order_id,
                strategy_id=fill.strategy_id,
                side=side,
                symbol=symbol,
                quantity=fill.filled_qty,
                price=fill.fill_price,
                old_position=old_pos,
                new_position=self.positions[symbol],
                pnl_gross=realized_pnl_gross,
                pnl_net=realized_pnl_net,
                slippage=slippage,
                signal_price=signal_price,
                metadata=signal_metadata
            )    
            # Track last fill timestamp to prevent stale market events
            self.last_fill_timestamps[symbol] = fill.fill_ts
            # Trigger equity update since realized PnL changed
            try:
                self.performance.update_equity(
                    timestamp=fill.fill_ts,
                    avg_entry_price=self.avg_entry_prices.get(symbol),
                    old_avg_entry_price=old_avg_entry_price,
                    triggered_from_trade=True,
                    trade_strategy_id=fill.strategy_id,
                    trade_symbol=symbol,
                    old_pos=old_pos,
                    broker_order_id=fill.broker_order_id) 
            except Exception as e:
                logger.error(f"Failed to update equity after fill: {e}", exc_info=True)
            logger.info(f"Fill processed: {symbol} {side} {fill.filled_qty} @ ${fill.fill_price} "
                   f"(position: {old_pos} -> {self.positions[symbol]})")
        except Exception as e:
            logger.error(f"Failed to process fill for {symbol}: {e}", exc_info=True)

    def process_terminal_order(self, event: TerminalOrderEvent):
        """Handles cancelled, rejected, or expired orders"""
        symbol = event.symbol
        self._unmark_order_pending(symbol)
        logger.warning(f"[TERMINAL ORDER DETECTED] Order {event.order_id} terminated: {event.status.name} "
                  f"(filled: {event.filled_qty}/{event.filled_qty + event.remaining_qty})")
        # Check if this is part of a flip
        if symbol in self.pending_flips:
            flip_info = self.pending_flips[symbol]
            if event.order_id == flip_info['first_order_id']: # For first order
                if event.filled_qty > 0:
                    logger.error(f"FLIP FAILED: First order partially filled ({event.filled_qty} shares) before {event.status.name}")
                    # NOTE: No need to do anything else like force position sync because separate FillEvents would have to have been published anyways to account for that event.filled_qty
                # Cancel the entire flip, since doing otherwise would result in a position error
                logger.warning(f"Cancelling second flip for {symbol} as well because first order {event.status.name}")
                del self.pending_flips[symbol]
            elif flip_info.get('first_done') and flip_info['second_order'].order_id == event.order_id: # For second order
                logger.error(f"FLIP FAILED: Second order was not filled because {event.status.name}")
                del self.pending_flips[symbol]
            return
        # If not part of a flip, just log the terminal order
        if event.filled_qty > 0: # Partial fill before termination
            logger.warning(f"Order {event.order_id} partially filled {event.filled_qty} shares before {event.status.name}")
        else: # No fills, position should still be accurate
            logger.info(f"Order {event.order_id} {event.status.name} with no fills")

    def _check_flip_timeouts(self):
        """Checks for flips that have timed out and cancels them"""
        current_time = dt.datetime.now(dt.timezone.utc)
        symbols_to_cleanup = []
        for symbol, flip_info in self.pending_flips.items():
            elapsed = (current_time - flip_info['created_at']).total_seconds()
            if elapsed > self.flip_timeout_seconds:
                logger.error(f"Flip timeout for {symbol} after {elapsed:.2f} seconds, cancelling flip")
                if not flip_info.get('first_done'): # still at first order, so second hasn't processed yet
                    logger.info(f"Attempting to cancel first order {flip_info['first_order_id']} for {symbol}")
                    self.broker.cancel_order(flip_info['first_order_id'])
                else: # first done, second order might still be pending
                    second_order_Id = flip_info['second_order'].order_id
                    logger.info(f"Attempting to cancel second order {second_order_Id} for {symbol}")
                    self.broker.cancel_order(second_order_Id)
                symbols_to_cleanup.append(symbol)
        for symbol in symbols_to_cleanup:
            del self.pending_flips[symbol]

    def get_positions(self) -> Dict[str, Decimal]:
        """Gets current portfolio positions"""
        return self.positions.copy()
    
    def update_market_equity(self, market_event: MarketEvent):
        """Updates equity tracking based on market events for per-strategy PnL"""
        try: 
            symbol = market_event.symbol
            if symbol in self.positions and self.positions[symbol] != Decimal('0'):
                timestamp = market_event.source_ts + dt.timedelta(minutes=1) #NOTE: this works assuming we are subscribed to bars; for ticks no need to add anything
                # Skip stale market events that arrive after fills
                if symbol in self.last_fill_timestamps:
                    if timestamp < self.last_fill_timestamps[symbol]:
                        logger.debug(f"Skipping stale market event for {symbol} at {market_event.timestamp} (last fill at {self.last_fill_timestamps[symbol]})")
                        return
                avg_entry_price = self.avg_entry_prices.get(symbol)
                logger.info(f"Updating market equity for {symbol} at price ${market_event.px_last:.2f} with position {self.positions[symbol]} and avg_entry_price {avg_entry_price:.2f}")
                self.performance.update_equity(
                    timestamp=timestamp,
                    market_event=market_event, 
                    avg_entry_price=avg_entry_price)
        except Exception as e:
            logger.error(f"Failed to update market equity for {market_event.symbol}: {e}", exc_info=True)
    
    def shutdown(self):
        """Saves performance state on shutdown"""
        self.performance.save_state()