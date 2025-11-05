"""
Creates compact order ID using the format "YYMMDDHHMMSSWWW" with YYMMDDHHMMSS the timestamp 
of the order and WWW an order counter that resets at the start of each trading day
@author: Enrico
"""

import datetime as dt
import threading
from typing import Optional
import logging
logger = logging.getLogger(__name__)

class OrderIDGenerator:
    def __init__(self, broker = None):
        self._counter = 0
        self._last_reset_date = None
        self._lock = threading.Lock()
        self.broker = broker
        self._last_market_open = None

    def set_broker(self, broker):
        """Sets the broker reference for this generator"""
        self.broker = broker

    def generate(self) -> str:
        with self._lock:
            now = dt.datetime.now(dt.timezone.utc)
            # Reset counter when it reaches 999
            if self._counter >= 999:
                self._counter = 0
            # Generate ID
            timestamp = now.strftime('%y%m%d%H%M%S')
            self._counter += 1
            return f"{timestamp}{self._counter:03d}"