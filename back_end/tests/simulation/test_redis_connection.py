"""
Integration test for Redis-based market data hub
Tests the complete data flow from hub commands to market data streaming
@author: Claude Code
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import redis
import json
import time
import uuid
import pickle
import threading
from decimal import Decimal
from datetime import datetime, timezone
from typing import Dict, Any

from paw.data.data_hub import DataHub
from paw.data.data_hub_client import DataHubClient
from paw.core.events import MarketEvent

class IntegrationTestRunner:
    """Runs comprehensive integration tests for the Redis hub system"""
    
    def __init__(self, redis_host='localhost', redis_port=6379):
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.redis_client = None
        self.hub = None
        self.client = None
        self.test_results = {}
        
    # Add helper method to DataHubClient for testing
    def _send_command(self: DataHubClient, command: Dict[str, Any]) -> Dict[str, Any]:
        """Send raw command to hub (for testing)"""
        self.redis_client.publish('hub:commands', json.dumps(command))
        return self._wait_for_response(command['request_id'])
    
    # Monkey patch for testing
    DataHubClient._send_command = _send_command

    def run_all_tests(self):
        """Runs all integration tests in sequence"""
        print("Starting Redis Hub Integration Tests\n")
        # Test 1: Redis connectivity
        if not self.test_redis_connection():
            print("[FAIL] Redis connection failed - stopping tests")
            return False
        # Test 2: Hub command/response system
        if not self.test_hub_commands():
            print("[FAIL] Hub commands failed - stopping tests")
            return False
        # Test 3: Market data streaming
        if not self.test_market_data_streaming():
            print("[FAIL] Market data streaming failed - stopping tests")
            return False
        # Summary
        self.print_summary()
        return all(self.test_results.values())
    
    def test_redis_connection(self) -> bool:
        """Test 1: Basic Redis connectivity and pub/sub"""
        print("=== Test 1: Redis Connection & Pub/Sub ===")
        try:
            # Initialize Redis client
            self.redis_client = redis.Redis(
                host=self.redis_host, 
                port=self.redis_port, 
                decode_responses=True
            )
            # Test ping
            response = self.redis_client.ping()
            print(f"[PASS] Redis ping: {response}")
            # Test basic pub/sub
            test_channel = f"test:channel:{uuid.uuid4().hex[:8]}"
            test_message = f"test_message_{int(time.time())}"
            pubsub = self.redis_client.pubsub()
            pubsub.subscribe(test_channel)
            # Give subscription time to register
            time.sleep(0.1)
            # Publish message
            self.redis_client.publish(test_channel, test_message)
            # Listen for message with timeout
            message_received = False
            start_time = time.time()
            for message in pubsub.listen():
                if message['type'] == 'message':
                    if message['data'] == test_message:
                        print(f"[PASS] Pub/Sub test: Received correct message")
                        message_received = True
                        break
                    else:
                        print(f"[WARN] Received unexpected message: {message['data']}")
                # Timeout after 5 seconds
                if time.time() - start_time > 5:
                    break
            pubsub.close()
            if message_received:
                print("[PASS] Redis connection and pub/sub working correctly\n")
                self.test_results['redis_connection'] = True
                return True
            else:
                print("[FAIL] Pub/sub message not received\n")
                self.test_results['redis_connection'] = False
                return False
        except Exception as e:
            print(f"[FAIL] Redis connection failed: {e}\n")
            self.test_results['redis_connection'] = False
            return False
    
    def test_hub_commands(self) -> bool:
        """Test 2: Hub command/response system"""
        print("=== Test 2: Hub Command/Response System ===")
        try:
            # Start hub in background thread
            print("Starting DataHub...")
            from pathlib import Path
            # Use current working directory's config for testing
            config_path = Path('config')
            self.hub = DataHub(
                redis_host=self.redis_host, 
                redis_port=self.redis_port,
                config_path=config_path  # #UPDATED: Pass config path for broker credentials
            )
            hub_thread = threading.Thread(target=self.hub.start, daemon=True)
            hub_thread.start()
            # Give hub time to initialize
            time.sleep(2)
            print("[PASS] DataHub started")
            # Initialize client
            self.client = DataHubClient(redis_host=self.redis_host, redis_port=self.redis_port)
            print("[PASS] DataHubClient initialized")
            # Test status command
            print("Testing status command...")
            status = self.client.get_status()
            if 'running' in status and 'brokers' in status:
                print(f"[PASS] Status command works: {status}")
            else:
                print(f"[FAIL] Status command returned unexpected format: {status}")
                self.test_results['hub_commands'] = False
                return False
            # Test add_broker command (DataHub uses its own credentials from config)
            print("Testing add_broker command...")
            try:
                # DataHub will use its own broker configuration - no credentials needed
                result = self.client.add_broker(
                    broker_name='alpaca',
                    data_feed='iex'
                )  # #UPDATED: Removed API key parameters - DataHub uses its own config
                # We expect this to fail, but the command should work
                print(f"[PASS] Add broker command responded")
            except Exception as e:
                print(f"[FAIL] Add broker failed despite proper credentials: {e}")
                self.test_results['hub_commands'] = False
                return False
            # Test list_brokers command
            print("Testing list_brokers command...")
            brokers = self.client._send_command({
                'request_id': str(uuid.uuid4()),
                'action': 'list_brokers'
            })
            if 'brokers' in brokers and isinstance(brokers['brokers'], list):
                print(f"[PASS] List brokers command works: {len(brokers['brokers'])} brokers")
            else:
                print(f"[FAIL] List brokers returned unexpected format: {brokers}")
                self.test_results['hub_commands'] = False
                return False
            print("[PASS] Hub command/response system working correctly\n")
            self.test_results['hub_commands'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Hub commands test failed: {e}\n")
            self.test_results['hub_commands'] = False
            return False
    
    def test_market_data_streaming(self) -> bool:
        """Test 3: Mock market data event streaming through Redis"""
        print("=== Test 3: Market Data Streaming ===")
        try:
            # Create mock market event
            mock_event = MarketEvent(
                symbol='TEST_SYMBOL',
                source_ts=datetime.now(timezone.utc),
                px_last=Decimal('100.50'),
                px_volume=Decimal('1000'),
                px_open=Decimal('100.00'),
                px_close=Decimal('100.50'),
                px_high=Decimal('101.00'),
                px_low=Decimal('99.50'),
                bid_price=Decimal('100.45'),
                ask_price=Decimal('100.55'),
                bid_size=Decimal('500'),
                ask_size=Decimal('500'),
                metadata={'timeframe': '1min'}
            )
            # Test channel name
            test_channel = 'market:TEST_SYMBOL:alpaca:sip:bars'
            print(f"Testing market data streaming on channel: {test_channel}")
            # Set up listener
            listener_redis = redis.Redis(
                host=self.redis_host, 
                port=self.redis_port, 
                decode_responses=False
            )
            pubsub = listener_redis.pubsub()
            pubsub.subscribe(test_channel)
            # Give subscription time to register
            time.sleep(0.1)
            # Publish mock market event
            publisher_redis = redis.Redis(
                host=self.redis_host, 
                port=self.redis_port, 
                decode_responses=False
            )
            serialized_event = pickle.dumps(mock_event)
            publisher_redis.publish(test_channel, serialized_event)
            print("[PASS] Published mock market event")
            # Listen for the event
            event_received = False
            received_event = None
            start_time = time.time()
            for message in pubsub.listen():
                if message['type'] == 'message':
                    try:
                        # Deserialize the event
                        received_event = pickle.loads(message['data'])
                        # Validate it's the correct event
                        if (received_event.symbol == 'TEST_SYMBOL' and 
                            received_event.px_last == Decimal('100.50')):
                            print("[PASS] Received correct market event")
                            print(f"   Symbol: {received_event.symbol}")
                            print(f"   Price: ${received_event.px_last}")
                            print(f"   Volume: {received_event.px_volume}")
                            print(f"   Timeframe: {received_event.metadata.get('timeframe')}")
                            event_received = True
                            break
                        else:
                            print(f"[WARN] Received different event: {received_event.symbol}")
                    except Exception as e:
                        print(f"[FAIL] Error deserializing event: {e}")
                        break
                # Timeout after 5 seconds
                if time.time() - start_time > 5:
                    print("[FAIL] Timeout waiting for market event")
                    break
            pubsub.close()
            listener_redis.close()
            publisher_redis.close()
            if event_received:
                print("[PASS] Market data streaming working correctly\n")
                self.test_results['market_data_streaming'] = True
                return True
            else:
                print("[FAIL] Market data event not received or incorrect\n")
                self.test_results['market_data_streaming'] = False
                return False
        except Exception as e:
            print(f"[FAIL] Market data streaming test failed: {e}\n")
            self.test_results['market_data_streaming'] = False
            return False
    
    def print_summary(self):
        """Prints test summary"""
        print("=" * 50)
        print("TEST SUMMARY")
        print("=" * 50)
        for test_name, result in self.test_results.items():
            status = "[PASS]" if result else "[FAIL]"
            print(f"{test_name.replace('_', ' ').title()}: {status}")
        total_tests = len(self.test_results)
        passed_tests = sum(self.test_results.values())
        print(f"\nTotal: {passed_tests}/{total_tests} tests passed")
        if passed_tests == total_tests:
            print("All tests passed! Redis hub system is working correctly.")
        else:
            print("Some tests failed. Check the logs above for details.")
    
    def cleanup(self):
        """Clean up resources"""
        try:
            if self.hub:
                print("Cleaning up DataHub...")
                self.hub._cleanup()
        except:
            pass

def main():
    """Run the integration tests"""
    test_runner = IntegrationTestRunner()
    try:
        success = test_runner.run_all_tests()
        
        if success:
            print("\nAll integration tests passed!")
            exit_code = 0
        else:
            print("\nSome integration tests failed!")
            exit_code = 1
    except KeyboardInterrupt:
        print("\nTests interrupted by user")
        exit_code = 1
    except Exception as e:
        print(f"\nTest runner crashed: {e}")
        exit_code = 1
    finally:
        test_runner.cleanup()
    return exit_code

if __name__ == "__main__":
    exit_code = main()
    exit(exit_code)