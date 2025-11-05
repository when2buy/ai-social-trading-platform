"""
Client for sending commands to MarketDataHub via Redis. Used during engine initialization to set up brokers and
subscribe to market data feeds.
@author: Enrico

Example usage:
    client = MarketDataClient()
    client.add_broker('alpaca', 'sip')
    client.subscribe_symbols(['SPY', 'QQQ'], 'alpaca', 'sip', 'bars+quotes')
"""

import json
import time
import uuid
from typing import List, Dict, Any

import redis

class DataHubError(Exception):
    """Raised when the market data hub returns an error"""
    pass

class DataHubClient:    
    def __init__(self, redis_host: str = 'localhost', redis_port: int = 6379):
        self.redis_client = redis.Redis(
            host=redis_host, 
            port=redis_port, 
            decode_responses=True
        )        
        # Test connection
        try:
            self.redis_client.ping()
        except Exception as e:
            raise ConnectionError(f"Failed to connect to Redis at {redis_host}:{redis_port}: {e}")
    
    def add_broker(self, broker_name: str, data_feed: str) -> Dict[str, Any]:
        """Adds broker using DataHub's own credentials from config"""
        request_id = str(uuid.uuid4())
        command = {
            'request_id': request_id,
            'action': 'add_broker',
            'broker_name': broker_name,
            'data_feed': data_feed
        }  # #UPDATED: Removed API key parameters - DataHub uses its own config
        # Send command
        self.redis_client.publish('hub:commands', json.dumps(command))
        # Wait for response
        return self._wait_for_response(request_id, timeout=15)
    
    def subscribe_symbols(self, symbols: List[str], broker_name: str, data_feed: str, market_data_mode: str) -> Dict[str, Any]:
        request_id = str(uuid.uuid4())
        command = {
            'request_id': request_id,
            'action': 'subscribe',
            'symbols': symbols,
            'broker_name': broker_name,
            'data_feed': data_feed,
            'market_data_mode': market_data_mode
        }
        # Send command
        self.redis_client.publish('hub:commands', json.dumps(command))
        # Wait for response
        return self._wait_for_response(request_id, timeout=10)
    
    def unsubscribe_symbols(self, symbols: List[str], broker_name: str, data_feed: str, market_data_mode: str) -> Dict[str, Any]:
        """DO NOT TOUCH THIS UNLESS YOU ARE SURE NO OTHER ENGINE USES/DEPENDS ON THE CHANNELS ASSOCIATED WITH THE SYMBOLS"""
        request_id = str(uuid.uuid4())
        command = {
            'request_id': request_id,
            'action': 'unsubscribe',
            'symbols': symbols,
            'broker_name': broker_name,
            'data_feed': data_feed,
            'market_data_mode': market_data_mode
        }
        # Send command
        self.redis_client.publish('hub:commands', json.dumps(command))
        # Wait for response
        return self._wait_for_response(request_id, timeout=10)
    
    def get_status(self) -> Dict[str, Any]:
        request_id = str(uuid.uuid4())
        command = {
            'request_id': request_id,
            'action': 'status'
        }
        # Send command
        self.redis_client.publish('hub:commands', json.dumps(command))
        # Wait for response
        return self._wait_for_response(request_id, timeout=5)
    
    def dev_inject_latest_bar(self, broker_name: str, data_feed: str, symbol: str, bar_data: Dict[str, Any]) -> Dict[str, Any]:
        """TESTING ONLY: Inject test bar data into DataHub broker's latest_bars"""
        request_id = str(uuid.uuid4())
        command = {
            'request_id': request_id,
            'action': 'dev_inject_latest_bar',
            'broker_name': broker_name,
            'data_feed': data_feed,
            'symbol': symbol,
            'bar_data': bar_data
        }
        self.redis_client.publish('hub:commands', json.dumps(command))
        return self._wait_for_response(request_id, timeout=5)
    
    def _wait_for_response(self, request_id: str, timeout: int = 10) -> Dict[str, Any]:
        """Waits for a response in hub:responses channel with the given request_id"""
        pubsub = self.redis_client.pubsub()
        pubsub.subscribe('hub:responses')
        start_time = time.time()
        try:
            for message in pubsub.listen():
                if message['type'] == 'message':
                    try:
                        response = json.loads(message['data'])
                        if response.get('request_id') == request_id:
                            if response.get('status') == 'error':
                                raise DataHubError(response.get('error', 'Unknown hub error'))
                            return response.get('result', {})
                    except json.JSONDecodeError as e:
                        continue  # Skip malformed messages
                # Check timeout
                if time.time() - start_time > timeout:
                    raise TimeoutError(f"No response from market data hub after {timeout}s")
        finally:
            pubsub.close()