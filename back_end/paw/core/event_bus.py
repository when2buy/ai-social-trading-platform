"""
Daemon event bus for the PAW system
@author: Enrico
"""

import logging
import queue
import threading
import time
import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from dataclasses import asdict
from typing import Callable, Dict, List, Type, Optional

from .events import Event, EventPriority
from .exceptions import PawEngineError
from ..utils.env_path import EVENTS_LOG_PATH

logger = logging.getLogger(__name__)

class EventBus:
    """
    Pub-sub event bus that manages event flow between components using a priority queue
    """

    def __init__(self, max_queue_size : int = 10000):
        # Core components
        self._queue = queue.PriorityQueue(maxsize=max_queue_size)
        self._subscribers : Dict[Type[Event], List[Callable]] = defaultdict(list) # tracks which components care about which events
        # State
        self._running = False
        self._thread : Optional[threading.Thread] = None
        # Metrics
        self._events_processed = 0
        self._events_failed = 0
        self._last_log_time = time.time()
        # Event logging
        self._current_log_date = None
        self._current_log_file = None
        EVENTS_LOG_PATH.mkdir(parents=True, exist_ok=True)
        logger.info(f"EventBus initialized with max queue size: {max_queue_size}")
        logger.info(f"Event logging enabled to: {EVENTS_LOG_PATH}")

    def subscribe(self, event_type : Type[Event], handler : Callable):
        """Subscribes a handler to an event type"""
        self._subscribers[event_type].append(handler)
        logger.info(f"Subscribed {handler.__name__} to {event_type.__name__}")

    def unsubscribe(self, event_type : Type[Event], handler : Callable):
        """Unsubscribes a handler from an event type"""
        if handler in self._subscribers[event_type]:
            self._subscribers[event_type].remove(handler)
            logger.info(f"Unsubscribed {handler.__name__} from {event_type.__name__}")

    def publish(self, event : Event):
        """Accepts an event and dispatches it to matching subscribers via priority queue"""
        if not self._running:
            raise PawEngineError("EventBus not running")
        self._log_event(event)
        try:
            self._queue.put(event, block=False)
            if event.priority == EventPriority.CRITICAL:
                logger.warning(f"CRITICAL event published: {type(event).__name__} - {event}")
        except queue.Full:
            logger.error(f"Event queue full, dropping {type(event).__name__}")
            raise PawEngineError("Event queue full")
    
    def start(self):
        """Starts event processing thread"""
        if self._running:
            logger.warning("EventBus already running")
            return
        self._running = True
        self._thread = threading.Thread(
            target=self._process_events,
            name="EventBus-Worker",
            daemon=True)
        self._thread.start()
        logger.info("EventBus started")
    
    def stop(self, timeout : float = 5.0):
        """Stops event processing"""
        if not self._running:
            return
        logger.info("Stopping EventBus...")
        self._running = False
        # Process remaining high-priority events
        dropped = []
        try:
            while True:
                event = self._queue.get_nowait()
                if event.priority.value <= EventPriority.HIGH.value:
                    self._process_event(event)
                else:
                    dropped.append(event)
        except queue.Empty:
            pass
        # Log dropped events
        if dropped:
            logger.warning(f"Dropping {len(dropped)} low-priority events on shutdown")
        # Wait for thread to finish
        if self._thread:
            self._thread.join(timeout=timeout)
        self._log_metrics()
        self._cleanup_event_logging()
        logger.info("EventBus stopped")

    def _process_events(self):
        """Main event processing loop"""
        logger.info("Event processing thread started")
        while self._running:
            try:
                event = self._queue.get(timeout=0.1)
                self._process_event(event)
                if time.time() - self._last_log_time > 60:
                    self._log_metrics()
                    self._last_log_time = time.time()
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(f"Unexpected error in event loop: {e}", exc_info=True)
                self._events_failed += 1
    
    def _process_event(self, event : Event):
        """Processes a given event"""
        event_type = type(event)
        handlers = self._subscribers.get(event_type, [])
        if not handlers:
            logger.info(f"No handlers for {event_type.__name__}")
            return
        # Process all handlers
        handlers_processed = 0
        for handler in handlers:
            try:
                handler(event)
                handlers_processed += 1
            except Exception as e:
                logger.error(f"Handler {handler.__name__} failed for "
                             f"{event_type.__name__}: {e}", 
                             exc_info=True)
                self._events_failed += 1
                # Re-raise critical errors
                if event.priority == EventPriority.CRITICAL:
                    raise
        if handlers_processed > 0:
            self._events_processed += 1
            logger.info(f"Processed {handlers_processed} handlers for {event_type.__name__}")
    
    def get_queue_size(self) -> int:
        """Gets current queue size"""
        return self._queue.qsize()
    
    def _log_metrics(self):
        """Logs simple metrics"""
        logger.info(f"EventBus metrics - Processed: {self._events_processed}, "
                    f"Failed: {self._events_failed}, Queue size: {self.get_queue_size()}")
    
    def _log_event(self, event: Event):
        """Logs complete event to daily JSON file for audit trail"""
        try:
            event_date = event.timestamp.strftime('%Y-%m-%d')
            if self._current_log_date != event_date:
                if self._current_log_file:
                    self._current_log_file.close()
                log_file_path = EVENTS_LOG_PATH / f"events_{event_date}.json"
                self._current_log_file = open(log_file_path, 'a', encoding='utf-8')
                self._current_log_date = event_date
            event_dict = asdict(event)
            event_dict['event_type'] = type(event).__name__
            json.dump(event_dict, self._current_log_file, separators=(',', ':'), default=self._json_serializer)
            self._current_log_file.write('\n')
            self._current_log_file.flush()
        except Exception as e:
            logger.error(f"Failed to log event: {e}")
    
    def _json_serializer(self, obj):
        """Custom JSON serializer for non-serializable objects"""
        if isinstance(obj, Decimal):
            return float(obj)
        elif isinstance(obj, datetime):
            return obj.isoformat()
        elif hasattr(obj, 'name'):  # Enums
            return obj.name
        elif hasattr(obj, 'value'):  # Enum fallback
            return obj.value
        return str(obj)
    
    def _cleanup_event_logging(self):
        """Closes event log file"""
        if self._current_log_file:
            self._current_log_file.close()
            self._current_log_file = None