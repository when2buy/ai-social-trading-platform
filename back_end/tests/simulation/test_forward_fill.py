"""
Forward fill simulation test - minimal setup to validate forward fill mechanism
Tests bare minimum forward fill detection without full engine initialization
Uses DataHubClient + Redis listener to detect synthetic market events
@author: Enrico
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import logging
import time
import pickle
import json
import threading
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from typing import Optional

import redis

from paw.data.data_hub_client import DataHubClient

def setup_logging():
    """Set up logging for the test"""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('logs/test_forward_fill.log', mode='a')
        ]
    )
    logging.getLogger('redis').setLevel(logging.WARNING)

class ForwardFillSimulationTest:
    """Minimal test for forward fill mechanism without full engine setup"""
    
    def __init__(self):
        self.test_results = {}
        self.data_hub_client = None
        self.redis_subscriber = None
        self.redis_publisher = None
        self.received_events = []
        self.listener_thread = None
        self.stop_listening = False
        self.active_pubsub = None
        setup_logging()
        self.logger = logging.getLogger(__name__)
        
    def run_simulation_test(self) -> bool:
        """Runs forward fill simulation test"""
        print("=" * 60)
        print("FORWARD FILL SIMULATION TEST")
        print("=" * 60)
        print("Testing: Forward fill detection with minimal setup")
        print("Architecture: DataHubClient + Redis listener (no full engine)")
        print("Test Symbol: ZNGA | Feed: alpaca:iex:bars")
        print("Flow: Publish stale event → Detect forward-filled synthetic event")
        print()
        try:
            if not self._test_redis_connection():
                return False
            if not self._test_datahub_connectivity():
                return False
            if not self._test_symbol_subscription():
                return False
            if not self._test_inject_test_bar_data():
                return False
            if not self._test_forward_fill_detection():
                return False
            if not self._test_cleanup_subscription():
                return False
            self._print_final_summary()
            return all(self.test_results.values())
        except Exception as e:
            print(f"[FATAL] Forward fill simulation test crashed: {e}")
            self.test_results['system_crash'] = False
            return False
        finally:
            self._cleanup()
    
    def _test_redis_connection(self) -> bool:
        print("=== Test 1: Redis Connection ===")
        try:
            self.redis_subscriber = redis.Redis(host='localhost', port=6379, decode_responses=False)
            self.redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            self.redis_subscriber.ping()
            self.redis_publisher.ping()
            print("[PASS] Redis connections established")
            self.test_results['redis_connection'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Redis connection failed: {e}")
            self.test_results['redis_connection'] = False
            return False
    
    def _test_datahub_connectivity(self) -> bool:
        print("=== Test 2: DataHub Connectivity ===")
        try:
            self.data_hub_client = DataHubClient(redis_host='localhost', redis_port=6379)
            status = self.data_hub_client.get_status()
            if status and 'running' in status:
                print(f"[PASS] DataHub is running with {status.get('subscriptions', 0)} subscriptions")
                self.test_results['datahub_connectivity'] = True
                return True
            else:
                print("[FAIL] DataHub status check failed")
                self.test_results['datahub_connectivity'] = False
                return False
        except Exception as e:
            print(f"[FAIL] DataHub connectivity failed: {e}")
            self.test_results['datahub_connectivity'] = False
            return False
    
    def _test_symbol_subscription(self) -> bool:
        print("=== Test 3: Symbol Subscription ===")
        try:
            result = self.data_hub_client.add_broker('alpaca', 'iex')
            print(f"[INFO] Broker add result: {result.get('status', 'unknown')}")
            result = self.data_hub_client.subscribe_symbols(['ZNGA'], 'alpaca', 'iex', 'bars')
            if 'added' in result and 'ZNGA' in result['added']:
                print("[PASS] Successfully subscribed to ZNGA")
                self.test_results['symbol_subscription'] = True
                return True
            elif 'skipped' in result and 'ZNGA' in result['skipped']:
                print("[PASS] ZNGA already subscribed (from previous test)")
                self.test_results['symbol_subscription'] = True
                return True
            else:
                print(f"[FAIL] ZNGA subscription failed: {result}")
                self.test_results['symbol_subscription'] = False
                return False
        except Exception as e:
            print(f"[FAIL] Symbol subscription failed: {e}")
            self.test_results['symbol_subscription'] = False
            return False
    
    def _test_inject_test_bar_data(self) -> bool:
        print("=== Test 4: Inject Test Bar Data ===")
        try:
            past_timestamp = datetime.now(timezone.utc) - timedelta(minutes=5)
            bar_data = {
                'px_last': '9.50',
                'px_volume': '1000',
                'timestamp': past_timestamp.isoformat()
            }
            result = self.data_hub_client.dev_inject_latest_bar('alpaca', 'iex', 'ZNGA', bar_data)
            if result.get('status') == 'injected':
                print("[PASS] Successfully injected test bar data for ZNGA")
                print(f"[INFO] Injected bar: ${result['bar_data']['px_last']} @ {result['bar_data']['timestamp']}")
                self.test_results['inject_test_bar_data'] = True
                return True
            else:
                print(f"[FAIL] Test bar injection failed: {result}")
                self.test_results['inject_test_bar_data'] = False
                return False
        except Exception as e:
            print(f"[FAIL] Test bar injection failed: {e}")
            self.test_results['inject_test_bar_data'] = False
            return False
    
    def _test_forward_fill_detection(self) -> bool:
        print("=== Test 5: Forward Fill Detection ===")
        try:
            channel = "market:znga:alpaca:iex:bars"
            self.active_pubsub = self.redis_subscriber.pubsub()
            self.active_pubsub.subscribe(channel)
            print(f"[INFO] Subscribed to Redis channel: {channel}")
            self._start_event_listener(self.active_pubsub)
            print("[INFO] Test bar data already injected, now waiting for forward fill mechanism")
            timeout_seconds = 70
            start_time = time.time()
            synthetic_event = None
            print(f"[INFO] Waiting up to {timeout_seconds} seconds for synthetic forward-fill event...")
            while time.time() - start_time < timeout_seconds:
                if self.received_events:
                    for event in self.received_events:
                        if (hasattr(event, 'metadata') and 
                            event.metadata.get('synthetic') == True):
                            synthetic_event = event
                            break
                    if synthetic_event:
                        break
                time.sleep(1)
            if synthetic_event:
                elapsed = time.time() - start_time
                print(f"[PASS] Synthetic event detected after {elapsed:.1f} seconds")
                print(f"[INFO] Synthetic event details:")
                print(f"  - Symbol: {synthetic_event.symbol}")
                print(f"  - Source timestamp: {synthetic_event.source_ts}")
                print(f"  - Price: ${synthetic_event.px_last}")
                print(f"  - Volume: {synthetic_event.px_volume}")
                print(f"  - Metadata: {synthetic_event.metadata}")
                if (synthetic_event.symbol == 'ZNGA' and
                    synthetic_event.px_volume == Decimal('0') and
                    synthetic_event.metadata.get('synthetic') == True):
                    print("[PASS] Synthetic event has correct forward-fill characteristics")
                    self.test_results['forward_fill_detection'] = True
                    return True
                else:
                    print("[FAIL] Synthetic event missing expected forward-fill characteristics")
                    self.test_results['forward_fill_detection'] = False
                    return False
            else:
                print(f"[FAIL] No synthetic event detected within {timeout_seconds} seconds")
                print(f"[INFO] Total events received: {len(self.received_events)}")
                for i, event in enumerate(self.received_events):
                    print(f"  Event {i+1}: {event.symbol} @ {event.source_ts} (synthetic: {event.metadata.get('synthetic', False)})")
                self.test_results['forward_fill_detection'] = False
                return False
        except Exception as e:
            print(f"[FAIL] Forward fill detection failed: {e}")
            self.test_results['forward_fill_detection'] = False
            return False
        finally:
            self._stop_event_listener()
    
    def _test_cleanup_subscription(self) -> bool:
        print("=== Test 6: Cleanup Subscription ===")
        try:
            result = self.data_hub_client.unsubscribe_symbols(['ZNGA'], 'alpaca', 'iex', 'bars')
            if 'removed' in result and 'ZNGA' in result['removed']:
                print("[PASS] Successfully unsubscribed from ZNGA")
                self.test_results['cleanup_subscription'] = True
                return True
            elif 'not_found' in result and 'ZNGA' in result['not_found']:
                print("[PASS] ZNGA subscription already cleaned up")
                self.test_results['cleanup_subscription'] = True
                return True
            else:
                print(f"[WARN] ZNGA unsubscription result: {result}")
                self.test_results['cleanup_subscription'] = True
                return True
        except Exception as e:
            print(f"[FAIL] Cleanup subscription failed: {e}")
            self.test_results['cleanup_subscription'] = False
            return False
    
    def _start_event_listener(self, pubsub):
        """Start background thread to listen for Redis events"""
        self.stop_listening = False
        self.received_events = []
        def listener():
            try:
                for message in pubsub.listen():
                    if self.stop_listening:
                        break
                    if message['type'] == 'message':
                        try:
                            event = pickle.loads(message['data'])
                            self.received_events.append(event)
                            self.logger.info(f"Received event: {event.symbol} @ {event.source_ts} (synthetic: {event.metadata.get('synthetic', False)})")
                        except Exception as e:
                            self.logger.error(f"Failed to deserialize event: {e}")
            except Exception as e:
                self.logger.error(f"Event listener error: {e}")
        self.listener_thread = threading.Thread(target=listener, daemon=True)
        self.listener_thread.start()
    
    def _stop_event_listener(self):
        """Stop the event listener thread"""
        self.stop_listening = True
        if self.listener_thread and self.listener_thread.is_alive():
            self.listener_thread.join(timeout=2)
        if self.active_pubsub:
            try:
                self.active_pubsub.close()
                self.active_pubsub = None
            except:
                pass
    
    def _print_final_summary(self):
        """Print comprehensive test summary"""
        print("=" * 60)
        print("FORWARD FILL SIMULATION TEST SUMMARY")
        print("=" * 60)
        total_tests = len(self.test_results)
        passed_tests = sum(self.test_results.values())
        for test_name, result in self.test_results.items():
            status = "[PASS]" if result else "[FAIL]"
            print(f"{test_name.replace('_', ' ').title()}: {status}")
        print(f"\nResult: {passed_tests}/{total_tests} tests passed")
        if passed_tests == total_tests:
            print("\n" + "=" * 60)
            print("FORWARD FILL MECHANISM VALIDATED")
            print("Synthetic event generation working correctly")
            print("DataHub properly detects and fills missing bars")
            print("Ready for integration test with full engine")
            print("=" * 60)
        else:
            print("\n" + "=" * 60)
            print("FORWARD FILL MECHANISM NOT WORKING")
            print("Fix forward fill logic before integration testing")
            print("=" * 60)
    
    def _cleanup(self):
        """Clean up test resources"""
        try:
            self._stop_event_listener()
            if self.redis_subscriber:
                self.redis_subscriber.close()
            if self.redis_publisher:
                self.redis_publisher.close()
            if self.data_hub_client:
                try:
                    self.data_hub_client.unsubscribe_symbols(['ZNGA'], 'alpaca', 'iex', 'bars')
                except:
                    pass
        except:
            pass

def main():
    """Run forward fill simulation test"""
    try:
        redis_test = redis.Redis(host='localhost', port=6379)
        redis_test.ping()
        redis_test.close()
    except Exception as e:
        print(f"[FATAL] Redis not accessible: {e}")
        print("Start Redis server: redis-server")
        return 1
    print("Note: This test assumes DataHub is already running")
    print("Start DataHub with: python scripts/run_data_hub.py")
    print()
    test_runner = ForwardFillSimulationTest()
    try:
        success = test_runner.run_simulation_test()
        return 0 if success else 1
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
        return 1
    except Exception as e:
        print(f"Forward fill simulation test runner error: {e}")
        return 1

if __name__ == "__main__":
    exit_code = main()
    exit(exit_code)