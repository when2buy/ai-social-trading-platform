"""
Supabase client wrapper for the PAW system
@author: Enrico
"""

import os
import logging
import time
import random
from typing import Dict, List, Optional, Any
from supabase import create_client, Client
import json
from decimal import Decimal
from pathlib import Path
import uuid

import threading
import queue
import heapq

from ..utils.config_loader import load_config
from ..utils.env_path import CONFIG_PATH, LOG_PATH, TRADES_LOG_PATH, INDICATORS_LOG_PATH, RESULTS_LOG_PATH
import csv
import datetime as dt
import pytz

logger = logging.getLogger(__name__)

class DecimalEncoder(json.JSONEncoder):
    """JSON encoder that preserves Decimal precision and handles UUIDs"""
    def default(self, obj):
        if isinstance(obj, Decimal):
            # Preserve precision by converting to string instead of float
            return str(obj)
        elif isinstance(obj, uuid.UUID):
            # Convert UUID to string for JSON serialization
            return str(obj)
        return super().default(obj)

class SupabaseClient:
    """Optimized for PAW engine use, with an emphasis on resilient logging/inserts"""
    
    def __init__(self, supabase_url: str = None, supabase_key: str = None, config_path: Path = None, migration_mode: bool = False):
        # Load configuration from supabase.yaml
        config_path = config_path or CONFIG_PATH
        self.config_path = config_path
        try:
            self.config = load_config(config_path / 'supabase.yaml')
        except Exception as e:
            logger.warning(f"Failed to load supabase.yaml config: {e}, using defaults")
            self.config = {}
        # Connection settings (environment variables take precedence)
        self.url = supabase_url or os.environ.get("SUPABASE_URL")
        self.key = supabase_key or os.environ.get("SUPABASE_KEY")
        if not self.url or not self.key:
            raise ValueError("Supabase URL and key must be provided as parameters or environment variables")
        self.client: Client = None
        self.connected = False
        self.enabled = self.config.get('enabled', True)
        self.migration_mode = migration_mode
        # Instance tracking
        self.instance_identifier = None
        self.session_id = None
        # Load appropriate config based on mode
        if migration_mode:
            migration_config = self.config.get('migration_mode', {})
            self.critical_queue_size = migration_config.get('critical_queue_size', 100000)
            self.analytics_queue_size = migration_config.get('analytics_queue_size', 500000)
            self.analytics_batch_size = migration_config.get('analytics_batch_size', 1000)
            self.critical_batch_size = migration_config.get('critical_batch_size', 100)
        else:
            self.critical_queue_size = self.config.get('critical_queue_size', 1000)
            self.analytics_queue_size = self.config.get('analytics_queue_size', 10000)
            self.analytics_batch_size = self.config.get('analytics_batch_size', 50)
            self.critical_batch_size = 1  # Never batch critical in production
        # Smart retry configuration
        self.max_retry_attempts = self.config.get('max_retry_attempts', 5)
        self.base_delay = self.config.get('base_delay_seconds', 1.0)
        self.max_delay = self.config.get('max_delay_seconds', 60.0)
        # Write queue; we use queue.Queue over deque to be able to responsibly handle spillovers
        self.critical_queue = queue.Queue(maxsize=self.critical_queue_size)    # Trades, equity
        self.analytics_queue = queue.Queue(maxsize=self.analytics_queue_size)   # Indicators, missed_signals
        # Retry queue with heapq for per-item timing and no thread blocking
        self.retry_heap = []  # heapq of (retry_time, priority, table, data, attempts)
        self.retry_lock = threading.Lock() # for thread safety since we are accessing retry_heap frmo background writer thread and main thread(s)
        self._retry_counter = 0  # For heap stability when retry_time is equal
        # Background writer control
        self._stop_writer = False
        self._writer_thread = None
        # Health metrics for monitoring
        self.stats = {
            'critical_queued': 0,
            'analytics_queued': 0, 
            'retries_queued': 0,
            'processed_count': 0,
            'retry_count': 0,
            'dropped_count': 0,
            'csv_fallback_count': 0,
            'queue_full_critical': 0,
            'queue_full_analytics': 0,
            'last_error': None,
            'last_error_time': None
        }
        # Only start if enabled
        if self.enabled:
            if self.connect():
                self._start_background_writer()
                logger.info(f"Supabase client started with priority queues (critical: {self.critical_queue.maxsize}, analytics: {self.analytics_queue.maxsize})")
            else:
                logger.error("Failed to connect to Supabase, disabling client")
                self.enabled = False
        else:
            logger.info("Supabase client disabled in configuration")
    
    def _is_transient_error(self, error) -> bool:
        """Determines if error is worth retrying based on HTTP status codes and error patterns"""
        # Check for HTTP status codes that indicate transient issues
        if hasattr(error, 'status_code'):
            transient_codes = [408, 429, 500, 502, 503, 504]
            # 408 is request timeout
            # 429 is too many requests (this is where jitter is useful)
            # 500 is internal server error 
            # 502 is bad gateway
            # 503 is service unavailable
            # 504 is gateway timeout
            if error.status_code in transient_codes:
                return True
            # 4xx client errors (except 408, 429) are usually permanent
            if 400 <= error.status_code < 500:
                return False
        # Check error message for network/connection patterns
        # https://supabase.com/docs/guides/auth/debugging/error-codes 
        transient_codes = {'request_timeout', 'over_request_rate_limit', 'conflict', 'unexpected_failure'}
        if hasattr(error, 'code'):
            if error.code in transient_codes:
                return True
        # Default to non-retryable (fail fast for unknown errors)
        return False
    
    def _calculate_backoff_delay(self, attempt: int) -> float:
        """Calculates delay with exponential backoff and jitter"""
        # Exponential backoff: base_delay * 2^attempt  
        delay = self.base_delay * (2 ** attempt)
        # Add jitter (±50% randomization) to avoid thundering herd
        jitter = random.uniform(0.5, 1.5)
        delay_with_jitter = delay * jitter
        # Cap the delay at max_delay
        return min(delay_with_jitter, self.max_delay)

    def _start_background_writer(self):
        """Starts the background writer thread with priority queue processing"""
        self._writer_thread = threading.Thread(target=self._background_writer, daemon=True)
        self._writer_thread.start()
        logger.info("Started background Supabase writer with priority queues and smart retries")
        
    def _background_writer(self):
        """Background thread with priority queue processing and smart retries"""
        batch_analytics = []  # For batching indicators, missed signals, etc.
        batch_critical = []  # For batching critical items in migration mode
        batch_size = self.analytics_batch_size
        critical_batch_size = self.critical_batch_size
        last_analytics_flush = time.time()
        last_critical_flush = time.time()
        displayed_health_metric = False
        logger.info(f"Background thread starting with analytics batch size of {batch_size}, migration_mode={self.migration_mode}")
        while not self._stop_writer:
            try:
                work_done = False                
                # 1. CRITICAL QUEUE - Batch in migration mode, immediate in production
                try:
                    table, data = self.critical_queue.get_nowait()
                    if self.migration_mode:
                        batch_critical.append((table, data))
                        if len(batch_critical) >= critical_batch_size:
                            self._process_critical_batch(batch_critical)
                            batch_critical = []
                    else:
                        self._process_record(table, data, is_critical=True)
                    work_done = True
                except queue.Empty:
                    pass
                # 2. RETRY QUEUE - Process items ready for retry
                current_time = time.time()
                with self.retry_lock:
                    while self.retry_heap and self.retry_heap[0][0] <= current_time:
                        retry_time, priority, table, data, attempts = heapq.heappop(self.retry_heap)
                        self._process_retry(table, data, attempts)
                        work_done = True
                # 3. ANALYTICS QUEUE - Batch process for efficiency
                try:
                    table, data = self.analytics_queue.get_nowait()
                    if table in ['indicators', 'missed_signals']:
                        batch_analytics.append((table, data))
                        if len(batch_analytics) >= batch_size:
                            self._process_analytics_batch(batch_analytics)
                            batch_analytics = []
                    else:
                        # Non-batchable analytics data
                        self._process_record(table, data, is_critical=False)
                    work_done = True
                except queue.Empty:
                    pass
                # 4. PERIODIC FLUSH - Don't let data sit too long
                if batch_analytics and (current_time - last_analytics_flush) > 5.0:
                    self._process_analytics_batch(batch_analytics)
                    batch_analytics = []
                    last_analytics_flush = current_time
                if self.migration_mode and batch_critical and (current_time - last_critical_flush) > 2.0:
                    self._process_critical_batch(batch_critical)
                    batch_critical = []
                    last_critical_flush = current_time
                # 5. HEALTH METRICS - Log every 100 processed records
                if self.stats['processed_count'] % 100 == 0 and self.stats['processed_count'] > 0 and not displayed_health_metric:
                    self._log_health_metrics()
                    displayed_health_metric = True
                else:
                    displayed_health_metric = False
                # Sleep if no work to prevent CPU spinning
                if not work_done:
                    time.sleep(0.1)
            except Exception as e:
                self.stats['last_error'] = str(e)
                self.stats['last_error_time'] = time.time()
                time.sleep(1)
        # Final flush on shutdown
        if batch_analytics:
            self._process_analytics_batch(batch_analytics)
        if self.migration_mode and batch_critical:
            self._process_critical_batch(batch_critical)
        logger.info(f"Background writer stopped. Final stats: {self.stats}")
    
    def _process_record(self, table: str, data: Dict[str, Any], is_critical: bool = False):
        """Processes a single record with error handling"""
        try:
            serialized_data = json.loads(json.dumps(data, cls=DecimalEncoder))
            self.client.table(table).insert(serialized_data).execute()
            self.stats['processed_count'] += 1
        except Exception as e:
            self.stats['last_error'] = str(e)
            self.stats['last_error_time'] = time.time()
            if self._is_transient_error(e):
                # Queue for smart retry with per-item timing
                self._queue_for_retry(table, data, 0, is_critical)
                logger.warning(f"Queued {table} record for retry: {e}")
            else:
                # Permanent error - immediate CSV fallback
                logger.warning(f"Permanent error for {table}, writing to CSV: {e}")
                self.stats['dropped_count'] += 1
                self._write_to_csv_fallback(table, data)
                self.stats['csv_fallback_count'] += 1
    
    def _process_retry(self, table: str, data: Dict[str, Any], attempts: int):
        """Processes a retry with exponential backoff tracking"""
        if attempts >= self.max_retry_attempts:
            logger.error(f"Exhausted {attempts} retries for {table}, falling back to CSV")
            self.stats['dropped_count'] += 1
            self._write_to_csv_fallback(table, data) 
            self.stats['csv_fallback_count'] += 1
            return
        try:
            serialized_data = json.loads(json.dumps(data, cls=DecimalEncoder))
            self.client.table(table).insert(serialized_data).execute()
            self.stats['processed_count'] += 1
            self.stats['retry_count'] += 1
            logger.info(f"Retry successful for {table} after {attempts + 1} attempts")
        except Exception as e:
            if self._is_transient_error(e):
                # Re-queue with incremented attempts
                self._queue_for_retry(table, data, attempts + 1, table in ['trades', 'equity'])
                logger.debug(f"Retry {attempts + 1} failed for {table}, re-queuing: {e}")
            else:
                # Permanent error on retry - give up
                logger.warning(f"Retry failed with permanent error for {table}: {e}")
                self.stats['dropped_count'] += 1
                self._write_to_csv_fallback(table, data)
                self.stats['csv_fallback_count'] += 1
    
    def _process_critical_batch(self, batch_data: list):
        """Processes critical data in batches (migration mode only)"""
        if not batch_data:
            return
        # Group by table for batch inserts
        tables_data = {}
        for table, data in batch_data:
            if table not in tables_data:
                tables_data[table] = []
            tables_data[table].append(json.loads(json.dumps(data, cls=DecimalEncoder)))
        # Batch insert each table
        for table, records in tables_data.items():
            try:
                self.client.table(table).insert(records).execute()
                self.stats['processed_count'] += len(records)
                logger.info(f"Batch processed {len(records)} critical {table} records")
            except Exception as e:
                # If batch fails, fall back to individual processing
                logger.warning(f"Critical batch insert failed for {table}, falling back to individual: {e}")
                for data_dict in [d for t, d in batch_data if t == table]:
                    self._process_record(table, data_dict, is_critical=True)
    
    def _process_analytics_batch(self, batch_data: list):
        """Processes analytics data in batches for efficiency"""
        if not batch_data:
            return
        # Group by table for batch inserts
        tables_data = {}
        for table, data in batch_data:
            if table not in tables_data:
                tables_data[table] = []
            tables_data[table].append(json.loads(json.dumps(data, cls=DecimalEncoder)))
        # Batch insert each table
        for table, records in tables_data.items():
            try:
                self.client.table(table).insert(records).execute()
                self.stats['processed_count'] += len(records)
                logger.info(f"Batch processed {len(records)} {table} records")
            except Exception as e:
                # If batch fails, fall back to individual processing
                logger.warning(f"Batch insert failed for {table}, falling back to individual: {e}")
                for i, data_dict in enumerate([batch_data[j][1] for j, (t, _) in enumerate(batch_data) if t == table]):
                    self._process_record(table, data_dict, is_critical=False)
    
    def _queue_for_retry(self, table: str, data: Dict[str, Any], attempts: int, is_critical: bool):
        """Queues record for retry with per-item exponential backoff timing"""
        retry_delay = self._calculate_backoff_delay(attempts)
        retry_time = time.time() + retry_delay
        priority = 0 if is_critical else 1  # Critical items retry first
        with self.retry_lock:
            self._retry_counter += 1  # Ensure heap stability
            heapq.heappush(self.retry_heap, (
                retry_time, 
                priority, 
                table, 
                data, 
                attempts
            ))
            self.stats['retries_queued'] += 1
    
    def _log_health_metrics(self):
        """Logs health metrics for monitoring"""
        critical_size = self.critical_queue.qsize()
        analytics_size = self.analytics_queue.qsize()
        with self.retry_lock:
            retry_size = len(self.retry_heap)
        logger.info(
            f"[SUPABASE HEALTH CHECK] "
            f"Queued(C:{critical_size}/A:{analytics_size}/R:{retry_size}) "
            f"Processed:{self.stats['processed_count']} "
            f"Retries:{self.stats['retry_count']} "
            f"Dropped:{self.stats['dropped_count']} "
            f"CSV:{self.stats['csv_fallback_count']}"
        )
    
    def _write_to_csv_fallback(self, table: str, data: Dict[str, Any]):
        """Writes record to CSV when Supabase retries are exhausted"""
        try:
            if table == 'trades':
                self._write_trade_to_csv(data)
            elif table == 'equity':
                self._write_equity_to_csv(data)
            elif table == 'indicators':
                self._write_indicator_to_csv(data)
            elif table == 'missed_signals':
                self._write_missed_signal_to_csv(data)
            elif table == 'engine_errors':
                self._write_error_to_csv(data)
            elif table == 'session_heartbeats':
                self._write_heartbeat_to_csv(data)
            elif table == 'strategy_configs':
                self._write_strategy_config_to_csv(data)
            else:
                # For unhandled tables, just log
                logger.info(f"CSV fallback not implemented for table '{table}', record logged in console")
                logger.info(f"Data: {json.dumps(data, cls=DecimalEncoder, indent=2)}")
        except Exception as e:
            logger.error(f"Failed to write {table} record to CSV fallback: {e}")
    
    def _get_trading_date(self) -> dt.date:
        """Gets current trading date (SGX time with 5:15 AM rollover)"""
        now = dt.datetime.now()
        if now.time() < dt.time(5, 15, 0):
            return (now - dt.timedelta(days=1)).date()
        return now.date()
    
    def _format_timestamp_for_csv(self, timestamp_str: str) -> str:
        """Converts ISO timestamp to CSV format"""
        try:
            # Parse ISO timestamp and convert to local timezone
            dt_utc = dt.datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            # Use SGX timezone for consistency with existing CSV files
            local_tz = pytz.timezone('Asia/Singapore')
            dt_local = dt_utc.astimezone(local_tz)
            return dt_local.strftime('%Y-%m-%d_%H:%M:%S.%f_%Z')
        except:
            # Fallback to original timestamp if parsing fails
            return timestamp_str
    
    def _write_trade_to_csv(self, data: Dict[str, Any]):
        """Writes trade data to CSV file"""
        trading_date = self._get_trading_date()
        trades_dir = TRADES_LOG_PATH / "paper"  # Assuming paper mode for fallback
        trades_dir.mkdir(parents=True, exist_ok=True)
        trades_file = trades_dir / f"{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not trades_file.exists()
        with open(trades_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'strategy_id', 'strategy_type', 'symbols', 'side', 'symbol', 'quantity', 
                                'price', 'old_position', 'new_position', 'pnl_gross', 'pnl_net', 'slippage', 'signal_price',
                                'order_id', 'broker_order_id', 'metadata'])
            # Write trade row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                data.get('strategy_id', ''),
                data.get('strategy_type', ''),
                data.get('symbols', ''),
                data.get('side', ''),
                data.get('symbol', ''),
                f"{data.get('quantity', 'N/A')}",
                f"{data.get('price', 'N/A')}",
                f"{data.get('old_position', 'N/A')}",
                f"{data.get('new_position', 'N/A')}",
                f"{data.get('pnl_gross', 'N/A')}",
                f"{data.get('pnl_net', 'N/A')}",
                f"{data.get('slippage', 'N/A')}",
                f"{data.get('signal_price', 'N/A')}",
                data.get('order_id', ''),
                data.get('broker_order_id', ''),
                json.dumps(data.get('metadata', {}))
            ])
        logger.info(f"Wrote trade to CSV fallback: {trades_file}")
    
    def _write_equity_to_csv(self, data: Dict[str, Any]):
        """Writes equity data to CSV file"""
        trading_date = self._get_trading_date()
        results_dir = RESULTS_LOG_PATH / "paper"  # Assuming paper mode for fallback  
        results_dir.mkdir(parents=True, exist_ok=True)
        equity_file = results_dir / f"equity_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not equity_file.exists()
        with open(equity_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'strategy_id', 'symbols', 'symbol', 'total_pnl', 
                               'unrealized_pnl', 'realized_pnl', 'position'])
            # Write equity row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                data.get('strategy_id', ''),
                data.get('symbols', ''),
                data.get('symbol', ''),
                f"{data.get('total_pnl', 'N/A')}",
                f"{data.get('unrealized_pnl', 'N/A')}",
                f"{data.get('realized_pnl', 'N/A')}",
                f"{data.get('position', 'N/A')}"
            ])
        logger.info(f"Wrote equity to CSV fallback: {equity_file}")
    
    def _write_indicator_to_csv(self, data: Dict[str, Any]):
        """Writes indicator data to CSV file"""
        trading_date = self._get_trading_date()
        indicators_dir = INDICATORS_LOG_PATH / "paper"  # Assuming paper mode for fallback
        indicators_dir.mkdir(parents=True, exist_ok=True)
        indicators_file = indicators_dir / f"indicators_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not indicators_file.exists()
        with open(indicators_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'strategy_id', 'symbols', 'symbol', 'indicator_name', 'value', 'metadata'])
            # Write indicator row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                data.get('strategy_id', ''),
                data.get('symbols', ''),
                data.get('symbol', ''),
                data.get('indicator_name', ''),
                f"{data.get('value', 'N/A')}",
                json.dumps(data.get('metadata', {}))
            ])
        logger.info(f"Wrote indicator to CSV fallback: {indicators_file}")
    
    def _write_missed_signal_to_csv(self, data: Dict[str, Any]):
        """Writes missed signal data to CSV file"""
        trading_date = self._get_trading_date()
        indicators_dir = INDICATORS_LOG_PATH / "paper"  # Assuming paper mode for fallback
        indicators_dir.mkdir(parents=True, exist_ok=True)
        missed_file = indicators_dir / f"missed_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not missed_file.exists()
        with open(missed_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'strategy_id', 'symbols', 'symbol', 'signal_type', 'reason', 'target_position', 'current_position', 'signal_price', 'metadata'])
            # Write missed signal row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                data.get('strategy_id', ''),
                data.get('symbols', ''),
                data.get('symbol', ''),
                data.get('signal_type', ''),
                data.get('reason', ''),
                f"{data.get('target_position', 'N/A')}",
                f"{data.get('current_position', 'N/A')}",
                f"{data.get('signal_price', 'N/A')}",
                json.dumps(data.get('metadata', {}))
            ])
        logger.info(f"Wrote missed signal to CSV fallback: {missed_file}")
    
    def _write_error_to_csv(self, data: Dict[str, Any]):
        """Writes error data to CSV file"""
        trading_date = self._get_trading_date()
        errors_dir = INDICATORS_LOG_PATH / "paper" / "errors"  # Store errors in subdirectory
        errors_dir.mkdir(parents=True, exist_ok=True)
        errors_file = errors_dir / f"errors_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not errors_file.exists()
        with open(errors_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'error_level', 'error_type', 'error_message', 'filename', 'line_number', 'logger_name', 'function_name', 'module_name', 'exception_traceback', 'metadata'])
            # Write error row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                data.get('error_level', ''),
                data.get('error_type', ''),
                data.get('error_message', ''),
                data.get('filename', ''),
                data.get('line_number', ''),
                data.get('logger_name', ''),
                data.get('function_name', ''),
                data.get('module_name', ''),
                data.get('exception_traceback', ''),
                json.dumps(data.get('metadata', {}))
            ])
        logger.info(f"Wrote error to CSV fallback: {errors_file}")
    
    def _write_heartbeat_to_csv(self, data: Dict[str, Any]):
        """Writes heartbeat data to CSV file"""
        trading_date = self._get_trading_date()
        heartbeat_dir = INDICATORS_LOG_PATH / "paper" / "heartbeats"  # Store heartbeats in subdirectory
        heartbeat_dir.mkdir(parents=True, exist_ok=True)
        heartbeat_file = heartbeat_dir / f"heartbeats_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not heartbeat_file.exists()
        with open(heartbeat_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'cpu_usage_percent', 'memory_usage_mb', 'disk_usage_percent', 'queue_size', 'active_strategies_count', 'pending_orders_count', 'positions_count', 'broker_connection_status', 'market_data_lag_seconds'])
            # Write heartbeat row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('timestamp', '')),
                f"{data.get('cpu_usage_percent', 0):.2f}" if data.get('cpu_usage_percent') else "N/A",
                data.get('memory_usage_mb', 0),
                f"{data.get('disk_usage_percent', 0):.2f}" if data.get('disk_usage_percent') else "N/A",
                data.get('queue_size', 0),
                data.get('active_strategies_count', 0),
                data.get('pending_orders_count', 0),
                data.get('positions_count', 0),
                data.get('broker_connection_status', ''),
                data.get('market_data_lag_seconds', 0)
            ])
        logger.info(f"Wrote heartbeat to CSV fallback: {heartbeat_file}")
    
    def _write_strategy_config_to_csv(self, data: Dict[str, Any]):
        """Writes strategy config data to CSV file"""
        trading_date = self._get_trading_date()
        config_dir = LOG_PATH / "configs" / "paper"  # Store configs in subdirectory
        config_dir.mkdir(parents=True, exist_ok=True)
        config_file = config_dir / f"strategy_configs_{trading_date.strftime('%Y-%m-%d')}.csv"
        # Ensure CSV has headers
        needs_header = not config_file.exists()
        with open(config_file, 'a', newline='') as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(['timestamp', 'strategy_id', 'strategy_type', 'symbols', 'parameters', 'position_size', 'initial_capital', 'market_data_broker', 'data_feed', 'market_data_mode', 'market_data_timeframe', 'execution_broker'])
            # Write strategy config row
            writer.writerow([
                self._format_timestamp_for_csv(data.get('created_at', data.get('timestamp', ''))),
                data.get('strategy_id', ''),
                data.get('strategy_type', ''),
                json.dumps(data.get('symbols', [])),
                json.dumps(data.get('parameters', {})),
                data.get('position_size', ''),
                data.get('initial_capital', ''),
                data.get('market_data_broker', ''),
                data.get('data_feed', ''),
                data.get('market_data_mode', ''),
                data.get('market_data_timeframe', ''),
                data.get('execution_broker', '')
            ])
        logger.info(f"Wrote strategy config to CSV fallback: {config_file}")

    def connect(self) -> bool:
        """Establishes connection to Supabase"""
        try:
            self.client = create_client(self.url, self.key)
            # Test connection with a simple query
            self.client.table('trading_sessions').select('id').limit(1).execute()
            self.connected = True
            logger.info("Successfully connected to Supabase")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Supabase: {e}")
            logger.error(f"Error details: {getattr(e, 'message', 'No message')}")
            logger.error(f"Error code: {getattr(e, 'code', 'No code')}")
            if hasattr(e, 'details'):
                logger.error(f"Error details: {e.details}")
            self.connected = False
            return False
    
    def is_connected(self) -> bool:
        """Checks if client is connected"""
        return self.enabled and self.connected and self.client is not None
    
    def is_enabled(self) -> bool:
        """Checks if Supabase logging is enabled"""
        return self.enabled

    def shutdown(self):
        """Gracefully shutdown the writer thread and drain all queues"""
        if not self.enabled:
            return
        logger.info("Starting Supabase client shutdown...")
        # Log current queue sizes
        critical_size = self.critical_queue.qsize()
        analytics_size = self.analytics_queue.qsize()
        with self.retry_lock:
            retry_size = len(self.retry_heap)
        logger.info(f"Queue sizes at shutdown - Critical: {critical_size}, Analytics: {analytics_size}, Retries: {retry_size}")
        # Give some time for queues to drain naturally
        max_wait = 30  # seconds
        waited = 0
        while waited < max_wait:
            if self.critical_queue.empty() and self.analytics_queue.empty():
                with self.retry_lock:
                    if not self.retry_heap:
                        break
            time.sleep(0.5)
            waited += 0.5
        # Stop the writer thread
        self._stop_writer = True
        if self._writer_thread:
            self._writer_thread.join(timeout=5) 
        # Drain critical queue to CSV
        while not self.critical_queue.empty():
            try:
                table, data = self.critical_queue.get_nowait()
                self._write_to_csv_fallback(table, data)
                logger.info(f"Wrote remaining {table} record to CSV during shutdown")
            except queue.Empty:
                break
        # Drain retry queue to CSV (only critical items)
        with self.retry_lock:
            for retry_time, priority, table, data, attempts in self.retry_heap:
                if table in ['trades', 'equity']:  # Only save critical data
                    self._write_to_csv_fallback(table, data)
                    logger.info(f"Wrote pending retry {table} record to CSV during shutdown")
        # Log final stats
        logger.info(f"Supabase client shutdown complete. Final stats: {self.stats}")
    
    def _ensure_instance_exists(self, instance_identifier: str, session_data: Dict[str, Any]) -> bool:
        """Ensures instance record exists in database, creates if not"""
        try:
            # Check if instance exists
            result = self.client.table('instances').select('*').eq('instance_identifier', instance_identifier).execute()
            
            if result.data and len(result.data) > 0:
                # Instance exists, update last_active
                self.client.table('instances').update({
                    'last_active': dt.datetime.now(dt.timezone.utc).isoformat()
                }).eq('instance_identifier', instance_identifier).execute()
                logger.info(f"Using existing instance: {instance_identifier}")
            else:
                # Create new instance
                instance_data = {
                    'instance_identifier': instance_identifier,
                    'last_active': dt.datetime.now(dt.timezone.utc).isoformat()
                }
                self.client.table('instances').insert(instance_data).execute()
                logger.info(f"Created new instance: {instance_identifier}")
            return True
        except Exception as e:
            logger.error(f"Failed to ensure instance exists: {e}")
            return False
    
    def log_session(self, session_data: Dict[str, Any]) -> Optional[str]:
        """
        Logs a new trading session and returns session ID; fails fast because critical operation
        NOTE: this is done synchronously because it is a simple row insert and so shouldn't fail in normal circumstances
        NOTE: all subsequent inserts need session_id so blocking makes sense
        """
        try:
            # Extract and store instance_identifier
            self.instance_identifier = session_data.get('instance_identifier')
            if not self.instance_identifier:
                raise ValueError("instance_identifier is required in session_data")
            # Ensure instance exists
            if not self._ensure_instance_exists(self.instance_identifier, session_data):
                raise RuntimeError(f"Failed to ensure instance {self.instance_identifier} exists")
            # Determine if this is a continuation session
            # Check for previous sessions for this instance
            prev_sessions = self.client.table('trading_sessions').select('id').eq(
                'instance_identifier', self.instance_identifier
            ).order('session_start', desc=True).limit(1).execute()
            if prev_sessions.data and len(prev_sessions.data) > 0:
                session_data['is_continuation'] = True
                session_data['prior_session_id'] = prev_sessions.data[0]['id']
                # Set restart_reason if not already provided
                if 'restart_reason' not in session_data:
                    session_data['restart_reason'] = 'manual_stop'  # Default reason
            else:
                session_data['is_continuation'] = False
                session_data['restart_reason'] = 'fresh_start'
            serialized_data = json.loads(json.dumps(session_data, cls=DecimalEncoder))
            result = self.client.table('trading_sessions').insert(serialized_data).execute()
            if result.data and len(result.data) > 0:
                self.session_id = result.data[0]['id']
                logger.info(f"Created session {self.session_id} for instance {self.instance_identifier}")
                return self.session_id
            else:
                logger.critical("Session created but no ID returned - shutting down")
                self.shutdown()
                return RuntimeError("Failed to create session - cannot proceed without session tracking")
        except Exception as e:
            logger.error(f"Failed to create session: {e} - shutting down")
            self.shutdown()
            raise RuntimeError(f"Cannot start engine without session tracking")
    
    def log_trade(self, session_id: str, trade_data: Dict[str, Any]) -> bool:
        """Logs a trade execution to critical queue with explicit full-queue handling"""
        trade_data['session_id'] = session_id
        trade_data['instance_identifier'] = self.instance_identifier
        try:
            self.critical_queue.put_nowait(('trades', trade_data))
            self.stats['critical_queued'] += 1
            return True
        except queue.Full:
            # CRITICAL: Never lose trade data!
            self.stats['queue_full_critical'] += 1
            logger.error("CRITICAL QUEUE FULL! Writing trade directly to CSV fallback")
            self._write_to_csv_fallback('trades', trade_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def log_equity_update(self, session_id: str, equity_data: Dict[str, Any]) -> bool:
        """Logs an equity update to critical queue"""
        equity_data['session_id'] = session_id
        equity_data['instance_identifier'] = self.instance_identifier
        try:
            self.critical_queue.put_nowait(('equity', equity_data))
            self.stats['critical_queued'] += 1
            return True
        except queue.Full:
            # CRITICAL: Never lose equity data!
            self.stats['queue_full_critical'] += 1
            logger.error("CRITICAL QUEUE FULL! Writing equity directly to CSV fallback")
            self._write_to_csv_fallback('equity', equity_data)
            self.stats['csv_fallback_count'] += 1
            return True
    
    def log_indicator(self, session_id: str, indicator_data: Dict[str, Any]) -> bool:
        """Logs a strategy indicator to analytics queue"""
        indicator_data['session_id'] = session_id
        indicator_data['instance_identifier'] = self.instance_identifier
        try:
            self.analytics_queue.put_nowait(('indicators', indicator_data))
            self.stats['analytics_queued'] += 1
            return True
        except queue.Full:
            # Analytics queue full - write directly to CSV fallback
            self.stats['queue_full_analytics'] += 1
            logger.warning("Analytics queue full, writing indicator directly to CSV fallback")
            self._write_to_csv_fallback('indicators', indicator_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def log_missed_signal(self, session_id: str, missed_signal_data: Dict[str, Any]) -> bool:
        """Logs a missed signal to analytics queue"""
        missed_signal_data['session_id'] = session_id
        missed_signal_data['instance_identifier'] = self.instance_identifier
        try:
            self.analytics_queue.put_nowait(('missed_signals', missed_signal_data))
            self.stats['analytics_queued'] += 1
            return True
        except queue.Full:
            # Analytics queue full - write directly to CSV fallback
            self.stats['queue_full_analytics'] += 1
            logger.warning("Analytics queue full, writing missed signal directly to CSV fallback")
            self._write_to_csv_fallback('missed_signals', missed_signal_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def log_error(self, session_id: str, error_data: Dict[str, Any]) -> bool:
        """Logs an error to analytics queue"""
        error_data['session_id'] = session_id
        error_data['instance_identifier'] = self.instance_identifier
        try:
            self.analytics_queue.put_nowait(('engine_errors', error_data))
            self.stats['analytics_queued'] += 1
            return True
        except queue.Full:
            # Analytics queue full - write directly to CSV fallback
            self.stats['queue_full_analytics'] += 1
            logger.warning("Analytics queue full, writing error directly to CSV fallback")
            self._write_to_csv_fallback('engine_errors', error_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def log_heartbeat(self, session_id: str, heartbeat_data: Dict[str, Any]) -> bool:
        """Logs a session heartbeat to analytics queue"""
        heartbeat_data['session_id'] = session_id
        heartbeat_data['instance_identifier'] = self.instance_identifier 
        try:
            self.analytics_queue.put_nowait(('session_heartbeats', heartbeat_data))
            self.stats['analytics_queued'] += 1
            return True
        except queue.Full:
            # Analytics queue full - write directly to CSV fallback
            self.stats['queue_full_analytics'] += 1
            logger.warning("Analytics queue full, writing heartbeat directly to CSV fallback")
            self._write_to_csv_fallback('session_heartbeats', heartbeat_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def log_strategy_config(self, session_id: str, config_data: Dict[str, Any]) -> bool:
        """Logs a strategy configuration to analytics queue"""
        config_data['session_id'] = session_id
        config_data['instance_identifier'] = self.instance_identifier
        try:
            self.analytics_queue.put_nowait(('strategy_configs', config_data))
            self.stats['analytics_queued'] += 1
            return True
        except queue.Full:
            # Analytics queue full - write directly to CSV fallback
            self.stats['queue_full_analytics'] += 1
            logger.error("UNUSUAL! Analytics queue full, writing strategy config directly to CSV fallback")
            self._write_to_csv_fallback('strategy_configs', config_data)
            self.stats['csv_fallback_count'] += 1
            return True  # Still return True because data was preserved
    
    def query(self, table: str, select: str = "*", filters: Dict[str, Any] = None) -> List[Dict]:
        """Queries records with optional filters"""
        try:
            query = self.client.table(table).select(select)
            if filters:
                for column, value in filters.items():
                    if isinstance(value, (list, tuple, set)):
                        query = query.in_(column, list(value))
                    else:
                        query = query.eq(column, value)
            result = query.execute()
            return result.data
        except Exception as e:
            logger.error(f"Failed to query {table}: {e}")
            return []
        
    def update_record(self, table: str, record_id: str, data: Dict[str, Any]) -> bool:
        """Updates a record by ID; we will only really need this for updating session status and alert status"""
        try:
            serialized_data = json.loads(json.dumps(data, cls=DecimalEncoder))
            self.client.table(table).update(serialized_data).eq('id', record_id).execute()
            return True
        except Exception as e:
            logger.error(f"Failed to update record {record_id} in {table}: {e}")
            return False
    
    def update_session_status(self, session_id: str, status: str, **kwargs) -> bool:
        """Updates session status and optional additional fields"""
        update_data = {'status': status, **kwargs}
        return self.update_record('trading_sessions', session_id, update_data)
    
    def get_latest_session(self, instance_identifier: str) -> Optional[Dict[str, Any]]:
        """Gets the latest session for an instance"""
        try:
            if not self.is_connected():
                return None
            result = self.client.table('trading_sessions').select('*').eq('instance_identifier', instance_identifier).order('session_start', desc=True).limit(1).execute()
            if result.data:
                return result.data[0]
            return None
        except Exception as e:
            logger.error(f"Failed to get latest session for {instance_identifier}: {e}")
            return None
    
    def get_starting_equities(self, instance_identifier: str) -> List[Dict[str, Any]]:
        """Gets starting equity for all strategies for an instance from the starting_equity view"""
        try:
            if not self.is_connected():
                return []
            result = self.client.table('starting_equity').select('*').eq('instance_identifier', instance_identifier).execute()
            return result.data or []
        except Exception as e:
            logger.error(f"Failed to get starting equities for {instance_identifier}: {e}")
            return []