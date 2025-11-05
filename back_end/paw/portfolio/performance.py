"""
Performance tracking for the PAW system
@author: Enrico
"""

import logging
import csv
from typing import Dict
import datetime as dt
from decimal import Decimal
import pytz 
import json
from typing import Any

from ..utils.env_path import CONFIG_PATH, TRADES_LOG_PATH, RESULTS_LOG_PATH, STATE_PATH
from ..core.events import MarketEvent
from ..supabase.client import SupabaseClient
from typing import Optional

logger = logging.getLogger(__name__)

class PerformanceTracker:
    
    def __init__(self, mode: str = "paper", supabase_client: SupabaseClient =None, session_id: Optional[str] = None):
        # NOTE: we need some metrics like PnL, drawdown, win rate to be calculated in real time because they will be useful for risk management XXXX
        self.mode = mode
        # Supabase integration (optional)
        self.supabase_client = supabase_client
        self.session_id = session_id
        # Counters
        self.trade_count = 0
        # Per-strategy tracking
        self.strategy_positions = {} # strategy_id -> {symbol1: pos1, symbol2: pos2, ...}; NOTE: pos is negative if shorting
        self.strategy_leg_pnl = {} # strategy_id -> {symbol1: total_pnl1, symbol2: total_pnl2, ...}
        self.strategy_info = {} # strategy_id -> strategy metadata
        self.strategy_realized_pnl = {} # strategy_id -> {symbol1: realized_pnl1, symbol2: realized_pnl2, ...}
        self.latest_prices = {} # symbol -> latest price
        # Track broker_order_id to distinguish partial fills from new orders (per-order tracking)
        self.order_tracking = {}  # broker_order_id -> {'unrealized_pnl': value, 'processed': bool}
        # Useful directories
        self.results_dir = RESULTS_LOG_PATH / self.mode
        self.trades_dir = TRADES_LOG_PATH / self.mode
        # Trades CSV setup
        self.current_trades_date = None
        self.trades_csv_path = None
        # Equity CSV setup
        self.current_equity_date = None
        self.equity_csv_path = None
        # Set timezone for reporting
        from ..utils.config_loader import load_config
        engine_config = load_config(CONFIG_PATH / "engine.yaml")
        self.timezone = pytz.timezone(engine_config.get('reporting_timezone', 'UTC'))
        logger.info(f"PerformanceTracker initialized")
    
    def set_strategy_info(self, strategy_info: Dict[str, Any]):
        """Sets up strategy information for per-strategy tracking"""
        self.strategy_info = strategy_info
        # Initialize data structures for each strategy
        for strategy_id in strategy_info.keys():
            if strategy_id not in self.strategy_positions:
                self.strategy_positions[strategy_id] = {}
            if strategy_id not in self.strategy_leg_pnl:
                self.strategy_leg_pnl[strategy_id] = {}
        logger.info(f"Set strategy info for {len(self.strategy_info)} strategies: {list(self.strategy_info.keys())}")
        
    def _format_timestamp(self, timestamp: dt.datetime) -> str:
        """Formats timestamp to string in the configured timezone"""
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=pytz.UTC)
        local_time = timestamp.astimezone(self.timezone)
        return local_time.strftime('%Y-%m-%d_%H:%M:%S.%f_%Z')
    
    def update_equity(self, timestamp: dt.datetime, market_event: MarketEvent = None, # this is optional because we also want to update equity without a market event, e.g. after a trade
                      avg_entry_price: Decimal = None, old_avg_entry_price: Decimal = None, triggered_from_trade: bool = False, trade_strategy_id: str = None, trade_symbol: str = None, old_pos: Decimal = None, broker_order_id: str = None): 
        """Updates portfolio equity curve with new value; distinguishes between per-strategy equities by including a strategy_id column"""
        try:
            if market_event and avg_entry_price is not None: # Triggered from MarketEvent
                symbol = market_event.symbol
                curr_px_close = market_event.px_close
                self.latest_prices[symbol] = curr_px_close
                for strategy_id, positions in self.strategy_positions.items():
                    # Only process if this strategy has or had positions with this symbol
                    has_position = symbol in positions and positions[symbol] != Decimal('0')
                    has_realized_pnl = (strategy_id in self.strategy_realized_pnl and symbol in self.strategy_realized_pnl[strategy_id])
                    if has_position or has_realized_pnl:
                        logger.info(f"{strategy_id} has {positions[symbol]} shares of symbol {symbol}. Updating its equity...")
                        position = positions.get(symbol, Decimal('0'))
                        if has_position:
                            unrealized_pnl = position * (curr_px_close - avg_entry_price)
                        else:
                            unrealized_pnl = Decimal('0')
                        realized_pnl = Decimal('0')
                        if has_realized_pnl:
                            realized_pnl = self.strategy_realized_pnl[strategy_id][symbol]
                        logger.info(f"{strategy_id}, {symbol}: position={position}, unrealized_pnl={unrealized_pnl}, realized_pnl={realized_pnl}")
                        total_pnl = unrealized_pnl + realized_pnl
                        if strategy_id not in self.strategy_leg_pnl:
                            self.strategy_leg_pnl[strategy_id] = {}
                        self.strategy_leg_pnl[strategy_id][symbol] = total_pnl
                        self._write_equity_row(timestamp, strategy_id, symbol, total_pnl, unrealized_pnl, realized_pnl, position)
            elif triggered_from_trade and trade_strategy_id and trade_symbol and avg_entry_price is not None:
                # Check if this is the first fill of an order using per-order tracking
                is_first_fill_of_order = broker_order_id not in self.order_tracking
                # Only update the specific strategy symbol that just got traded
                position = self.strategy_positions[trade_strategy_id].get(trade_symbol, Decimal('0'))
                realized_pnl = Decimal('0')
                if (trade_strategy_id in self.strategy_realized_pnl and trade_symbol in self.strategy_realized_pnl[trade_strategy_id]):
                    realized_pnl = self.strategy_realized_pnl[trade_strategy_id][trade_symbol] # NOTE: we don't update this here because we already update it in record_trade
                unrealized_pnl = Decimal('0')
                # Determine if this is an entry or exit order 
                # NOTE: this works because we separate the entry and exit components of flips in manager.py
                is_entry_order = old_pos is None or old_pos == Decimal('0') or abs(position) > abs(old_pos)
                is_exit_order = old_pos is not None and old_pos != Decimal('0') and abs(position) < abs(old_pos)
                # Use different logic for entry vs exit orders
                if position == Decimal('0'): # Position fully closed, always set unrealized PnL to 0
                    unrealized_pnl = Decimal('0')
                    logger.info(f"Position closed: Set unrealized PnL to 0 for {trade_symbol} (order: {broker_order_id})")
                elif is_entry_order: # Entry order: Use first fill copy logic (calculate once, reuse for partial fills)
                    # NOTE: this logic only works for market orders where partial fills happen seconds/ms apart; for limit orders, this will have to be revisited XXXX
                    if is_first_fill_of_order:
                        if old_avg_entry_price is not None and old_avg_entry_price != Decimal('0') and trade_symbol in self.latest_prices:
                            # Use the OLD average entry price for existing position's unrealized PnL
                            unrealized_pnl = old_pos * (self.latest_prices[trade_symbol] - old_avg_entry_price) if old_pos else Decimal('0')
                            logger.info(f"Calculated unrealized_pnl of {trade_strategy_id}'s {trade_symbol} to be {old_pos}*({self.latest_prices[trade_symbol]} - {old_avg_entry_price})={unrealized_pnl}")
                        else:
                            unrealized_pnl = Decimal('0')
                        self.order_tracking[broker_order_id] = {'unrealized_pnl': unrealized_pnl, 'processed': True}
                        logger.info(f"Entry order first fill: Calculated and stored unrealized PnL {unrealized_pnl} for {trade_symbol} using old_avg_entry_price {old_avg_entry_price} (order: {broker_order_id})")
                    else:
                        unrealized_pnl = self.order_tracking[broker_order_id]['unrealized_pnl']
                        logger.info(f"Entry order partial fill: Reusing stored unrealized PnL {unrealized_pnl} for {trade_symbol} (order: {broker_order_id})")
                elif is_exit_order: # Exit order: Always recalculate based on remaining position
                    if avg_entry_price is not None and trade_symbol in self.latest_prices:
                        unrealized_pnl = position * (self.latest_prices[trade_symbol] - avg_entry_price)
                        logger.info(f"Calculated unrealized_pnl of {trade_strategy_id}'s {trade_symbol} to be {position}*({self.latest_prices[trade_symbol]} - {avg_entry_price})={unrealized_pnl}")
                    logger.info(f"Exit order: Recalculated unrealized PnL {unrealized_pnl} for remaining position {position} of {trade_symbol} (order: {broker_order_id})")
                else:
                    logger.warning(f"Unexpected position change from {old_pos} to {position}. Setting unrealized PnL to 0")
                    unrealized_pnl = Decimal('0')
                total_pnl = realized_pnl + unrealized_pnl
                if trade_strategy_id not in self.strategy_leg_pnl:
                    self.strategy_leg_pnl[trade_strategy_id] = {}
                self.strategy_leg_pnl[trade_strategy_id][trade_symbol] = total_pnl
                self._write_equity_row(timestamp, trade_strategy_id, trade_symbol, total_pnl, unrealized_pnl, realized_pnl, position)
        except Exception as e:
            logger.error(f"Failed to update equity: {e}", exc_info=True)
            raise

    def _write_equity_row(self, timestamp: dt.datetime, strategy_id: str, symbol: str, total_pnl: Decimal,
                              unrealized_pnl: Decimal, realized_pnl: Decimal, position: Decimal):
        """Writes a row of equity series data to supabase, with CSV fallback"""
        try:
            strategy_info = self.strategy_info.get(strategy_id, {})
            symbols = strategy_info.get('symbols', [symbol])
            if self.supabase_client and self.session_id:
                # Extract strategy info for database
                equity_data = {
                    'timestamp': timestamp.isoformat() if timestamp.tzinfo else timestamp.replace(tzinfo=pytz.UTC).isoformat(),
                    'strategy_id': strategy_id,
                    'symbols': symbols,
                    'symbol': symbol,
                    'total_pnl': total_pnl,
                    'unrealized_pnl': unrealized_pnl,
                    'realized_pnl': realized_pnl,
                    'position': position
                }
                self.supabase_client.log_equity_update(self.session_id, equity_data)
                logger.info(f"Equity logged to Supabase: {strategy_id} {symbol} total_pnl={total_pnl:.4f}")
            else: # Manual CSV fallback only if no Supabase client (client has CSV fallback already)
                self._init_equity_csv()
                logger.info(f"Writing equity CSV row for {strategy_id} {symbol} to {self.equity_csv_path} ")
                with open(self.equity_csv_path, 'a', newline='') as f: 
                    writer = csv.writer(f)
                    writer.writerow([
                        self._format_timestamp(timestamp),
                        strategy_id,
                        symbols,
                        symbol,
                        f"{total_pnl}",
                        f"{unrealized_pnl}",
                        f"{realized_pnl}",
                        f"{position}"
                    ])
        except Exception as e:
            logger.error(f"Failed to write equity CSV row for {strategy_id} {symbol}: {e}")
            raise
    
    def _init_equity_csv(self):
        """Creates or validates the equity CSV file with headers"""
        now = dt.datetime.now()
        # Roll over at 5:15 AM local/SGX time
        if now.time() < dt.time(5, 15, 0):
            trading_date = (now - dt.timedelta(days=1)).date()
        else:
            trading_date = now.date()
        # Ensure results directory exists
        self.results_dir.mkdir(parents=True, exist_ok=True)
        # Check if we need to rotate to a new file
        if self.current_equity_date != trading_date:
            self.current_equity_date = trading_date
            filename = f"equity_{trading_date.strftime('%Y-%m-%d')}.csv"
            self.equity_csv_path = self.results_dir / filename
        # Check if we need to write a header
        header = ['timestamp', 'strategy_id', 'symbols', 'symbol', 'total_pnl', 'unrealized_pnl', 'realized_pnl', 'position']
        try:
            needs_header = True
            if self.equity_csv_path.exists():
                with open(self.equity_csv_path, 'r') as f:
                    reader = csv.reader(f)
                    first_line = next(reader)
                    # Check if the first line has the expected headers
                    if first_line == header:
                        needs_header = False
            if needs_header:  # Write header
                with open(self.equity_csv_path, 'a', newline='') as f:  # We use append so we don't delete the existing file if there is a bug
                    writer = csv.writer(f)
                    writer.writerow(header)
                logger.info(f"Initialized equity CSV with headers at {self.equity_csv_path}")
        except Exception as e:
            logger.error(f"Failed to initialize equity CSV: {e}")
            raise

    def record_trade(self, timestamp: dt.datetime, order_id: str, broker_order_id: str, strategy_id: str, side: str, symbol: str, quantity: Decimal, price: Decimal,
                      old_position: Decimal, new_position: Decimal, pnl_gross: Decimal, pnl_net: Decimal, slippage: Decimal, signal_price: Decimal = None, metadata: Dict[str, Any] = None):
        """Records a given trade to CSV file immediately"""
        try:
            # Update strategy positions first
            if strategy_id not in self.strategy_positions:
                self.strategy_positions[strategy_id] = {}
            self.strategy_positions[strategy_id][symbol] = new_position
            # Update trade count
            self.trade_count += 1
            # Update strategy leg realized PnL
            if strategy_id not in self.strategy_realized_pnl:
                self.strategy_realized_pnl[strategy_id] = {}
            if symbol not in self.strategy_realized_pnl[strategy_id]:
                self.strategy_realized_pnl[strategy_id][symbol] = Decimal('0')
            self.strategy_realized_pnl[strategy_id][symbol] += pnl_net
            logger.info(f"Increased realized pnl of {strategy_id}'s {symbol} by {pnl_net} to {self.strategy_realized_pnl[strategy_id][symbol]}")
            strategy_info = self.strategy_info.get(strategy_id, {})
            strategy_type = strategy_info.get('strategy_type', 'Unknown')
            symbols = strategy_info.get('symbols', [symbol])
            if self.supabase_client and self.session_id:
                # Extract strategy info for database
                trade_data = {
                    'timestamp': timestamp.isoformat() if timestamp.tzinfo else timestamp.replace(tzinfo=pytz.UTC).isoformat(),
                    'strategy_id': strategy_id,
                    'strategy_type': strategy_type,
                    'symbols': symbols,
                    'side': side,
                    'symbol': symbol,
                    'quantity': quantity,
                    'price': price,
                    'old_position': old_position,
                    'new_position': new_position,
                    'pnl_gross': pnl_gross,
                    'pnl_net': pnl_net,
                    'slippage': slippage,
                    'signal_price': signal_price if signal_price else None,
                    'order_id': order_id,
                    'broker_order_id': broker_order_id,
                    'metadata': metadata or {}
                }
                self.supabase_client.log_trade(self.session_id, trade_data)
                logger.info(f"Trade logged to Supabase: {side} {quantity:.4f} {symbol}")
            else:
                # Manual CSV fallback only if no Supabase client
                self._init_trades_csv()
                logger.info(f"Writing trades CSV row for {strategy_id} {symbol} to {self.trades_csv_path} ")
                # Write to current day's CSV
                with open(self.trades_csv_path, 'a', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow([
                        self._format_timestamp(timestamp),
                        strategy_id,
                        strategy_type,
                        symbols,
                        side,
                        symbol,
                        f"{quantity}",
                        f"{price}",
                        f"{old_position}",
                        f"{new_position}",
                        f"{pnl_gross}",
                        f"{pnl_net}",
                        f"{slippage}",
                        f"{signal_price}" if signal_price else "N/A",
                        order_id,
                        broker_order_id,
                        json.dumps(metadata) if metadata else "{}"  # Ensure metadata is JSON serializable
                    ])
            logger.info(f"Trade recorded: {side} {quantity:.4f} {symbol} @ ${price:.2f} to go from {old_position:.2f} to {new_position:.2f} shares"
                       f"Gross PnL: ${pnl_gross:.2f}, Net PnL: ${pnl_net:.2f} ,"
                       f"Slippage: ${slippage:.4f} (total trades: {self.trade_count})")
        except Exception as e:
            logger.error(f"Failed to record trade: {e}")
            raise

    def _init_trades_csv(self):
        """Creates/validates the trades CSV file and adds headers if necessary"""
        now = dt.datetime.now() # In local (SGX) time, to be consistent with run_paper_trading.py
        # Roll over at 5:15 AM local SGX time
        if now.time() < dt.time(5, 15, 0):
            trading_date = (now - dt.timedelta(days=1)).date()  # Use previous day if before 5:15 AM
        else:
            trading_date = now.date()
        # Ensure trades directory exists
        self.trades_dir.mkdir(parents=True, exist_ok=True)
        # Check if we need to rotate to a new file
        if self.current_trades_date != trading_date:
            self.current_trades_date = trading_date
            filename = f"{trading_date.strftime('%Y-%m-%d')}.csv"
            self.trades_csv_path = self.trades_dir / filename
        # Check if we need to write a header
        header = ['timestamp', 'strategy_id', 'strategy_type', 'symbols', 'side', 'symbol', 'quantity', 'price', 'old_position', 'new_position', 'pnl_gross', 'pnl_net', 'slippage', 'signal_price', 'order_id', 'broker_order_id', 'metadata']
        try: 
            needs_header = True
            if self.trades_csv_path.exists():
                with open(self.trades_csv_path, 'r') as f:
                    reader = csv.reader(f)
                    first_line = next(reader)
                    # Check if the first line has the expected headers
                    if first_line == header:
                        needs_header = False
            if needs_header:  # Write header
                with open(self.trades_csv_path, 'a', newline='') as f: # We use append so we don't delete the existing file if there is a bug
                    writer = csv.writer(f)
                    writer.writerow(header)
                logger.info(f"Initialized trades CSV with headers at {self.trades_csv_path}")
        except Exception as e:
            logger.error(f"Failed to initialize trades CSV: {e}")
            raise

    def save_state(self):
        """Saves strategy positions and PnL data to disk"""
        try:
            state_data = {
                'strategy_positions' : {
                    strategy_id: {symbol: float(qty) for symbol, qty in positions.items()}
                    for strategy_id, positions in self.strategy_positions.items()
                },
                'strategy_leg_pnl': {
                    strategy_id: {symbol: float(pnl) for symbol, pnl in leg_pnls.items()}
                    for strategy_id, leg_pnls in self.strategy_leg_pnl.items()
                },
                'strategy_realized_pnl': {
                    strategy_id: {symbol: float(pnl) for symbol, pnl in realized_pnls.items()}
                    for strategy_id, realized_pnls in self.strategy_realized_pnl.items()
                },
                'latest_prices': {symbol: float(price) for symbol, price in self.latest_prices.items()}
            }
            state_file = STATE_PATH / self.mode / "performance_tracker.json"
            state_file.parent.mkdir(parents=True, exist_ok=True)  # Ensure directory exists
            with open(state_file, 'w') as f:
                json.dump(state_data, f, indent=2)
            logger.info(f"Saved performance tracker state to {state_file}")
            return True
        except Exception as e:
            logger.error(f"Failed to save performance tracker state: {e}")
            return False
        
    def load_state(self) -> bool:
        """Loads strategy positions and PnL Data from disk"""
        try:
            state_file = STATE_PATH / self.mode / "performance_tracker.json"
            if not state_file.exists():
                logger.warning(f"No saved state found at {state_file}")
                return False
            with open(state_file, 'r') as f:
                state_data = json.load(f)
            if 'strategy_positions' in state_data:
                self.strategy_positions = {
                    strategy_id : {symbol: Decimal(str(qty)) for symbol, qty in positions.items()} 
                    for strategy_id, positions in state_data['strategy_positions'].items()
                }
            if 'strategy_leg_pnl' in state_data:
                self.strategy_leg_pnl = {
                    strategy_id : {symbol: Decimal(str(pnl)) for symbol, pnl in leg_pnls.items()} 
                    for strategy_id, leg_pnls in state_data['strategy_leg_pnl'].items()
                }
            if 'strategy_realized_pnl' in state_data:
                self.strategy_realized_pnl = {
                    strategy_id : {symbol: Decimal(str(pnl)) for symbol, pnl in realized_pnls.items()} 
                    for strategy_id, realized_pnls in state_data['strategy_realized_pnl'].items()
                }
            if 'latest_prices' in state_data:
                self.latest_prices = {symbol: Decimal(str(price)) for symbol, price in state_data['latest_prices'].items()}
            logger.info(f"Loaded positions for {len(self.strategy_positions)} strategies")
            return True
        except Exception as e:
            logger.error(f"Failed to load performance tracker state: {e}")
            return False
    
    def get_strategy_total_pnl(self, strategy_id: str) -> Decimal:
        """Gets total PnL for a strategy across all symbols"""
        try:
            total_pnl = Decimal('0')
            if strategy_id in self.strategy_leg_pnl:
                for symbol, pnl in self.strategy_leg_pnl[strategy_id].items():
                    total_pnl += pnl
            return total_pnl
        except Exception as e:
            logger.error(f"Error getting total PnL for strategy {strategy_id}: {e}")
            return Decimal('0')
