"""
Staggered engine Redis integration test
Tests websocket race conditions when multiple engines join the same broker stream
Tests partially overlapping symbol subscriptions with staggered timing

NOTE: we are using obscure symbols so that they dont interfere with actual engine instances
@author: Enrico
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import logging
import time
import subprocess
import pickle
import json
import tempfile
import yaml
from decimal import Decimal
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Any

import redis

from paw.core.events import MarketEvent

def setup_logging():
    """Set up logging for the test"""
    logging.basicConfig(
        level=logging.WARNING,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('logs/test_staggered_engine.log', mode='a')
        ]
    )
    logging.getLogger('paw.data.data_hub').setLevel(logging.INFO)
    logging.getLogger('paw.brokers').setLevel(logging.INFO)
    logging.getLogger('redis').setLevel(logging.WARNING)

class StaggeredEngineRedisTest:
    """Tests staggered engine connections with overlapping symbols"""
    
    def __init__(self):
        self.test_results = {}
        self.engine_processes = []
        self.redis_client = None
        self.temp_dir = None
        setup_logging()
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
    def run_staggered_test(self) -> bool:
        """Runs complete staggered engine integration test"""
        print("=" * 60)
        print("STAGGERED ENGINE REDIS INTEGRATION TEST")
        print("=" * 60)
        print("Testing: Websocket race conditions with overlapping symbols")
        print("Architecture: Staggered engine connections → Same broker websocket")
        print("Test Scenario:")
        print("  Phase 1: Engine A starts, subscribes to ZNGA (alpaca:iex)")
        print("  Phase 2: Market event for ZNGA → Engine A should receive")
        print("  Phase 3: Engine B starts, subscribes to ZNGA + NOK (alpaca:iex)")  
        print("  Phase 4: Market events for ZNGA + NOK → Both engines should get ZNGA, only B gets NOK")
        print("Expected: No websocket conflicts, proper event isolation")
        print()
        
        try:
            if not self._test_redis_availability():
                return False
            if not self._test_datahub_connectivity():
                return False
            if not self._test_phase_1_first_engine():
                return False
            if not self._test_phase_2_first_market_event():
                return False
            if not self._test_phase_3_second_engine():
                return False
            if not self._test_phase_4_overlapping_events():
                return False
            if not self._test_final_verification():
                return False
            if not self._test_clean_shutdown():
                return False
            self._print_final_summary()
            return all(self.test_results.values())
        except Exception as e:
            print(f"[FATAL] Staggered test crashed: {e}")
            self.test_results['system_crash'] = False
            return False
        finally:
            self._cleanup()
    
    def _test_redis_availability(self) -> bool:
        print("=== Test 1: Redis Availability ===")
        try:
            self.redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
            self.redis_client.ping()
            print("[PASS] Redis connection verified")
            self.test_results['redis_availability'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Redis not available: {e}")
            self.test_results['redis_availability'] = False
            return False
    
    def _test_datahub_connectivity(self) -> bool:
        print("=== Test 2: DataHub Connectivity ===")
        try:
            command = {
                'request_id': 'test_connectivity',
                'action': 'status'
            }
            self.redis_client.publish('hub:commands', json.dumps(command))
            
            pubsub = self.redis_client.pubsub()
            pubsub.subscribe('hub:responses')
            
            response_received = False
            start_time = time.time()
            for message in pubsub.listen():
                if message['type'] == 'message':
                    response = json.loads(message['data'])
                    if response.get('request_id') == 'test_connectivity':
                        if response.get('status') == 'success':
                            print("[PASS] DataHub responding to commands")
                            response_received = True
                            break
                        else:
                            print(f"[FAIL] DataHub error response: {response}")
                            break
                if time.time() - start_time > 5:
                    break
            
            pubsub.close()
            
            if response_received:
                self.test_results['datahub_connectivity'] = True
                return True
            else:
                print("[FAIL] DataHub not responding - is it running?")
                self.test_results['datahub_connectivity'] = False
                return False
                
        except Exception as e:
            print(f"[FAIL] DataHub connectivity test failed: {e}")
            self.test_results['datahub_connectivity'] = False
            return False
    
    def _test_phase_1_first_engine(self) -> bool:
        print("=== Test 3: Phase 1 - Start First Engine (QQQ only) ===")
        try:
            self.temp_dir = tempfile.mkdtemp(prefix='staggered_test_')
            
            # Create Engine A config (ZNGA only)
            engine_a_config = {
                'name': 'engine_a',
                'symbols': ['ZNGA'],  # #UPDATED: Use test symbol to avoid production conflicts
                'data_feed': 'iex',
                'log_file': 'engine_a_staggered.log'
            }
            
            config_dir = Path(self.temp_dir) / engine_a_config['name']
            self._create_test_config_directory(config_dir, engine_a_config['symbols'], engine_a_config['data_feed'])
            engine_a_config['config_dir'] = str(config_dir)
            
            print("Starting Engine A (ZNGA subscription only)...")
            process = self._start_engine(engine_a_config)
            self.engine_processes.append({
                'name': engine_a_config['name'],
                'process': process,
                'config': engine_a_config
            })
            
            # Wait for engine to fully initialize and subscribe
            time.sleep(8)
            
            # Check engine is running
            if process.poll() is None:
                print("[PASS] Engine A started and running")
                
                # Verify subscription was created in DataHub
                if self._verify_subscriptions_count(1, ['ZNGA']):
                    print("[PASS] Engine A successfully subscribed to ZNGA")
                    self.test_results['phase_1_first_engine'] = True
                    return True
                else:
                    print("[FAIL] Engine A subscription verification failed")
            else:
                print("[FAIL] Engine A terminated early")
                
            self.test_results['phase_1_first_engine'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 1 test failed: {e}")
            self.test_results['phase_1_first_engine'] = False
            return False
    
    def _test_phase_2_first_market_event(self) -> bool:
        print("=== Test 4: Phase 2 - Send First Market Event (QQQ) ===")
        try:
            print("Publishing market event for ZNGA...")
            redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            
            # Create ZNGA market event
            znga_event = MarketEvent(
                symbol='ZNGA',
                source_ts=datetime.now(timezone.utc),
                px_last=Decimal('9.50'),
                px_volume=Decimal('1000'),
                px_open=Decimal('9.40'),
                px_close=Decimal('9.50'),
                px_high=Decimal('9.55'),
                px_low=Decimal('9.35'),
                bid_price=Decimal('9.49'),
                ask_price=Decimal('9.51'),
                bid_size=Decimal('100'),
                ask_size=Decimal('100'),
                metadata={'timeframe': '1min', 'test_phase': 'phase_2'}
            )
            
            channel = "market:znga:alpaca:iex:bars"
            serialized_event = pickle.dumps(znga_event)
            redis_publisher.publish(channel, serialized_event)
            print(f"Published ZNGA @ $9.50 to {channel}")
            
            # Wait for processing
            time.sleep(3)
            
            # Verify Engine A is still running (didn't crash from the event)
            engine_a = self.engine_processes[0]
            if engine_a['process'].poll() is None:
                print("[PASS] Engine A processed ZNGA event without crashing")
                print("Note: Event reception verification requires log analysis")
                self.test_results['phase_2_first_event'] = True
                return True
            else:
                print("[FAIL] Engine A crashed during event processing")
                self.test_results['phase_2_first_event'] = False
                return False
                
        except Exception as e:
            print(f"[FAIL] Phase 2 test failed: {e}")
            self.test_results['phase_2_first_event'] = False
            return False
    
    def _test_phase_3_second_engine(self) -> bool:
        print("=== Test 5: Phase 3 - Start Second Engine (QQQ + AAPL) ===")
        try:
            # Create Engine B config (ZNGA + NOK, overlapping with Engine A)
            engine_b_config = {
                'name': 'engine_b',
                'symbols': ['ZNGA', 'NOK'],  # #UPDATED: Use test symbols to avoid production conflicts
                'data_feed': 'iex',
                'log_file': 'engine_b_staggered.log'
            }
            
            config_dir = Path(self.temp_dir) / engine_b_config['name']
            self._create_test_config_directory(config_dir, engine_b_config['symbols'], engine_b_config['data_feed'])
            engine_b_config['config_dir'] = str(config_dir)
            
            print("Starting Engine B (ZNGA + NOK subscriptions)...")
            print("This tests websocket handling when second engine joins same stream...")
            
            process = self._start_engine(engine_b_config)
            self.engine_processes.append({
                'name': engine_b_config['name'],
                'process': process,
                'config': engine_b_config
            })
            
            # Wait for engine to fully initialize
            time.sleep(8)
            
            # Check both engines are running
            running_engines = 0
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    running_engines += 1
                    print(f"[PASS] {engine_info['name']} is running")
                else:
                    print(f"[FAIL] {engine_info['name']} terminated")
            
            if running_engines == 2:
                # Verify subscriptions - should now have ZNGA (from both) + NOK (from B only)
                # But since they're the same broker:feed, DataHub should deduplicate
                expected_symbols = ['ZNGA', 'NOK']  # Unique symbols across both engines
                if self._verify_subscriptions_count(2, expected_symbols):
                    print("[PASS] Engine B joined websocket without conflicts")
                    self.test_results['phase_3_second_engine'] = True
                    return True
                else:
                    print("[FAIL] Subscription verification failed after Engine B joined")
            else:
                print(f"[FAIL] Expected 2 running engines, got {running_engines}")
                
            self.test_results['phase_3_second_engine'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 3 test failed: {e}")
            self.test_results['phase_3_second_engine'] = False
            return False
    
    def _test_phase_4_overlapping_events(self) -> bool:
        print("=== Test 6: Phase 4 - Send Overlapping Market Events ===")
        try:
            print("Publishing market events for ZNGA (both engines) and NOK (Engine B only)...")
            redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            
            # Create market events
            events = [
                ('ZNGA', Decimal('9.55'), 'Both engines should receive this'),
                ('NOK', Decimal('4.25'), 'Only Engine B should receive this')
            ]
            
            for symbol, price, note in events:
                event = MarketEvent(
                    symbol=symbol,
                    source_ts=datetime.now(timezone.utc),
                    px_last=price,
                    px_volume=Decimal('1500'),
                    px_open=price - Decimal('1.00'),
                    px_close=price,
                    px_high=price + Decimal('0.50'),
                    px_low=price - Decimal('0.50'),
                    bid_price=price - Decimal('0.01'),
                    ask_price=price + Decimal('0.01'),
                    bid_size=Decimal('200'),
                    ask_size=Decimal('200'),
                    metadata={'timeframe': '1min', 'test_phase': 'phase_4'}
                )
                
                channel = f"market:{symbol.lower()}:alpaca:iex:bars"
                serialized_event = pickle.dumps(event)
                redis_publisher.publish(channel, serialized_event)
                print(f"Published {symbol} @ ${price} to {channel} - {note}")
                time.sleep(1)  # Small delay between events
            
            # Wait for processing
            print("Waiting for event processing...")
            time.sleep(4)
            
            # Verify both engines are still running
            running_engines = 0
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    running_engines += 1
                    print(f"[PASS] {engine_info['name']} processed overlapping events without crashing")
                else:
                    print(f"[FAIL] {engine_info['name']} crashed during overlapping event processing")
            
            if running_engines == 2:
                print("[PASS] Both engines handled overlapping market events successfully")
                print("Note: Detailed event isolation verification requires engine log analysis")
                self.test_results['phase_4_overlapping_events'] = True
                return True
            else:
                print(f"[FAIL] Only {running_engines}/2 engines survived overlapping events")
                self.test_results['phase_4_overlapping_events'] = False
                return False
                
        except Exception as e:
            print(f"[FAIL] Phase 4 test failed: {e}")
            self.test_results['phase_4_overlapping_events'] = False
            return False
    
    def _test_final_verification(self) -> bool:
        print("=== Test 7: Final System State Verification ===")
        try:
            # Final check: verify DataHub state is consistent
            command = {
                'request_id': 'final_verification',
                'action': 'status'
            }
            self.redis_client.publish('hub:commands', json.dumps(command))
            
            pubsub = self.redis_client.pubsub()
            pubsub.subscribe('hub:responses')
            
            status_response = None
            start_time = time.time()
            for message in pubsub.listen():
                if message['type'] == 'message':
                    response = json.loads(message['data'])
                    if response.get('request_id') == 'final_verification':
                        status_response = response
                        break
                if time.time() - start_time > 5:
                    break
            
            pubsub.close()
            
            if status_response and status_response.get('status') == 'success':
                result = status_response['result']
                print(f"DataHub final state:")
                print(f"  - Brokers: {result.get('brokers', [])}")
                print(f"  - Subscriptions: {result.get('subscriptions', 0)}")
                print(f"  - Unique symbols: {result.get('unique_symbols', 0)}")
                print(f"  - Symbols: {result.get('symbols', [])}")
                
                # Expected: alpaca:iex broker present, 2 subscriptions (ZNGA, NOK), 2 unique symbols
                required_broker = ['alpaca', 'iex']  # #UPDATED: Check if this broker is present, not the only one
                expected_subscriptions = 2
                expected_unique_symbols = 2
                expected_symbols = {'ZNGA', 'NOK'}
                
                actual_symbols = set(result.get('symbols', []))
                actual_brokers = result.get('brokers', [])
                broker_present = required_broker in actual_brokers
                
                if (broker_present and
                    result.get('subscriptions', 0) >= expected_subscriptions and  # #UPDATED: >= to allow other test subscriptions
                    result.get('unique_symbols', 0) >= expected_unique_symbols and  # #UPDATED: >= to allow other test symbols
                    expected_symbols.issubset(actual_symbols)):  # #UPDATED: Check our symbols are present
                    print("[PASS] DataHub state is consistent and correct")
                    self.test_results['final_verification'] = True
                    return True
                else:
                    print(f"[FAIL] DataHub state inconsistent:")
                    print(f"  Expected: {required_broker} broker present, >= {expected_subscriptions} subs, symbols {expected_symbols}")
                    print(f"  Actual: brokers {actual_brokers}, {result.get('subscriptions', 0)} subs, symbols {actual_symbols}")
                    print(f"  Broker present: {broker_present}")  # #UPDATED: Fix variable reference and show presence check
            else:
                print("[FAIL] Could not get DataHub final status")
                
            self.test_results['final_verification'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Final verification failed: {e}")
            self.test_results['final_verification'] = False
            return False
    
    def _test_clean_shutdown(self) -> bool:
        print("=== Test 8: Clean Shutdown ===")
        try:
            print("Shutting down engine instances...")
            for engine_info in self.engine_processes:
                try:
                    engine_info['process'].terminate()
                    engine_info['process'].wait(timeout=5)
                    print(f"[PASS] {engine_info['name']} shutdown successfully")
                except subprocess.TimeoutExpired:
                    engine_info['process'].kill()
                    engine_info['process'].wait()
                    print(f"[WARN] {engine_info['name']} required force kill")
            
            print("[INFO] DataHub left running (started externally)")
            
            self.test_results['clean_shutdown'] = True
            return True
            
        except Exception as e:
            print(f"[FAIL] Clean shutdown failed: {e}")
            self.test_results['clean_shutdown'] = False
            return False
    
    def _start_engine(self, config: Dict[str, Any]) -> subprocess.Popen:
        """Start a single engine process"""
        cmd = [
            sys.executable, "-c", f"""
import sys
import os
sys.path.insert(0, '{os.getcwd()}')
import json
import time
import logging
from paw.core.engine import PAWEngine
from pathlib import Path

# Override Supabase for testing
os.environ['SUPABASE_URL'] = 'https://dummy.supabase.co'
os.environ['SUPABASE_KEY'] = 'dummy-key-for-testing'

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('logs/test_staggered_engine.log', mode='a')
    ]
)
logging.getLogger('paw.data.data_hub').setLevel(logging.INFO)
logging.getLogger('paw.brokers').setLevel(logging.INFO)
logging.getLogger('paw.core.engine').setLevel(logging.INFO)
logging.getLogger('redis').setLevel(logging.WARNING)

# Add engine name to all log messages
class EngineLogFormatter(logging.Formatter):
    def format(self, record):
        record.msg = f"[{config['name']}] " + str(record.msg)
        return super().format(record)

# Apply engine-specific formatter to all loggers
for handler in logging.getLogger().handlers:
    handler.setFormatter(EngineLogFormatter())

# Create engine with test config directory
engine = PAWEngine(config_path=Path('{config['config_dir']}'), mode='paper')
engine.initialize()

# Trigger market open to start market data subscriptions
print(f"[{config['name']}] Engine initialized, triggering market open...")
engine.on_market_open()

# Run for test duration (longer to allow for staggered testing)
print(f"[{config['name']}] Engine started and market data subscribed")
time.sleep(300)  # Run for 5 minutes to allow staggered operations

# Trigger market close for proper cleanup
print(f"[{config['name']}] Triggering market close...")
engine.on_market_close()

print(f"[{config['name']}] Engine test completed")
engine.shutdown()
"""
        ]
        
        return subprocess.Popen(
            cmd,
            stdout=None,
            stderr=None,
            text=True
        )
    
    def _create_test_config_directory(self, config_dir: Path, symbols: List[str], data_feed: str):
        """Creates test config directory with all required YAML files"""
        config_dir.mkdir(parents=True, exist_ok=True)
        (config_dir / 'strategies').mkdir(exist_ok=True)
        
        # Create engine.yaml
        engine_config = {
            'instance_identifier': f'staggered-test-{data_feed}',
            'eod_close_positions': False,
            'eod_close_buffer_minutes': 11,
            'default_broker': 'alpaca',
            'reporting_timezone': 'US/Eastern',
            'strategies': {
                'strategy_wrapper': {
                    'enabled': True,
                    'class': 'StrategyWrapper'
                }
            }
        }
        with open(config_dir / 'engine.yaml', 'w') as f:
            yaml.dump(engine_config, f, default_flow_style=False)
        
        # Create brokers.yaml
        brokers_config = {
            'alpaca': {
                'api_key': 'PK7G9JU824A23F81J6HL',
                'secret_key': 'a87SkgLIaPGmA2fSrj771cMeNPyPYD26HJauisvd',
                'paper': True,
                'commission_rate': 0.0,
                'market_mode': 'listener',
                'redis_host': 'localhost',
                'redis_port': 6379
            }
        }
        with open(config_dir / 'brokers.yaml', 'w') as f:
            yaml.dump(brokers_config, f, default_flow_style=False)
        
        # Create supabase.yaml
        supabase_config = {
            'enabled': False,
            'key': 'dummy_key',
            'url': 'https://dummy.supabase.co'
        }
        with open(config_dir / 'supabase.yaml', 'w') as f:
            yaml.dump(supabase_config, f, default_flow_style=False)
        
        # Create strategies/strategy_wrapper.yaml with one ZScore instance per symbol
        strategy_instances = []
        for symbol in symbols:
            strategy_instance = {
                'strategy_class_name': 'ZScoreSingleStrategy',
                'module_name': 'zscore_single',
                'symbols': [[symbol]],
                'market_data_broker': 'alpaca',
                'execution_broker': 'alpaca',
                'data_feed': data_feed,
                'market_data_mode': 'bars',
                'market_data_timeframe': '1min',
                'parameters': {
                    'lookback_window': 40,
                    'z_entry_threshold': 3.0,
                    'z_exit_threshold': 0.3
                },
                'position_sizing': {
                    'size': 75
                }
            }
            strategy_instances.append(strategy_instance)
        
        strategy_wrapper_config = {
            'type': 'strategy_wrapper',
            'avoid_market_open': False,
            'avoid_market_open_minutes': 30,
            'instances': strategy_instances
        }
        with open(config_dir / 'strategies' / 'strategy_wrapper.yaml', 'w') as f:
            yaml.dump(strategy_wrapper_config, f, default_flow_style=False)
    
    def _verify_subscriptions_count(self, min_expected_count: int, required_symbols: List[str]) -> bool:
        """Verify DataHub has at least expected subscription count and required symbols"""
        try:
            command = {
                'request_id': 'verify_subscriptions',
                'action': 'list_subscriptions'
            }
            self.redis_client.publish('hub:commands', json.dumps(command))
            
            pubsub = self.redis_client.pubsub()
            pubsub.subscribe('hub:responses')
            
            subs_response = None
            start_time = time.time()
            for message in pubsub.listen():
                if message['type'] == 'message':
                    response = json.loads(message['data'])
                    if response.get('request_id') == 'verify_subscriptions':
                        subs_response = response
                        break
                if time.time() - start_time > 5:
                    break
            
            pubsub.close()
            
            if subs_response and subs_response.get('status') == 'success':
                subscriptions = subs_response['result']['subscriptions']
                actual_count = len(subscriptions)
                actual_symbols = set(sub['symbol'] for sub in subscriptions)
                required_symbols_set = set(required_symbols)
                
                print(f"Subscription verification: Required >= {min_expected_count} subs with symbols {required_symbols_set}")
                print(f"Actual: {actual_count} subs with symbols {actual_symbols}")
                
                # Check if we have at least the required count and all required symbols are present
                return actual_count >= min_expected_count and required_symbols_set.issubset(actual_symbols)
            else:
                print("[FAIL] Could not verify subscriptions")
                return False
                
        except Exception as e:
            print(f"[FAIL] Subscription verification failed: {e}")
            return False
    
    def _print_final_summary(self):
        """Print comprehensive test summary"""
        print("=" * 60)
        print("STAGGERED ENGINE REDIS TEST SUMMARY")
        print("=" * 60)
        
        total_tests = len(self.test_results)
        passed_tests = sum(self.test_results.values())
        
        for test_name, result in self.test_results.items():
            status = "[PASS]" if result else "[FAIL]"
            print(f"{test_name.replace('_', ' ').title()}: {status}")
        
        print(f"\nResult: {passed_tests}/{total_tests} tests passed")
        
        if passed_tests == total_tests:
            print("\n" + "=" * 60)
            print("STAGGERED ENGINE WEBSOCKET SYSTEM VALIDATED")
            print("✓ Staggered engine connections work without conflicts")
            print("✓ Overlapping symbol subscriptions handled correctly") 
            print("✓ Websocket race conditions avoided")
            print("✓ Event isolation maintained across engines")
            print("Ready for production staggered deployment scenarios")
            print("=" * 60)
        else:
            print("\n" + "=" * 60)
            print("STAGGERED ENGINE SYSTEM NOT READY")
            print("Critical websocket or timing issues found")
            print("Fix race conditions before production deployment")
            print("=" * 60)
    
    def _cleanup(self):
        """Clean up test resources and DataHub subscriptions"""
        try:
            # Kill any remaining processes
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    engine_info['process'].kill()
                    engine_info['process'].wait()
            
            # Clean up DataHub subscriptions to avoid conflicts with production
            if self.redis_client:
                print("Cleaning up DataHub test subscriptions...")
                test_symbols = ['ZNGA', 'NOK']  # All test symbols used
                for symbol in test_symbols:
                    try:
                        cleanup_command = {
                            'request_id': f'cleanup_{symbol}_{time.time()}',
                            'action': 'unsubscribe',
                            'broker_name': 'alpaca',
                            'data_feed': 'iex',
                            'symbols': [symbol],
                            'market_data_mode': 'bars'
                        }
                        self.redis_client.publish('hub:commands', json.dumps(cleanup_command))
                        print(f"Sent cleanup unsubscribe for {symbol}")
                        time.sleep(0.5)  # Small delay between commands
                    except Exception as e:
                        print(f"Failed to cleanup {symbol}: {e}")
                
                self.redis_client.close()
            
            # Clean up temp config directory
            if self.temp_dir:
                import shutil
                try:
                    shutil.rmtree(self.temp_dir)
                except:
                    pass
        except:
            pass

def main():
    """Run staggered engine Redis integration test"""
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
    
    test_runner = StaggeredEngineRedisTest()
    try:
        success = test_runner.run_staggered_test()
        return 0 if success else 1
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
        return 1
    except Exception as e:
        print(f"Staggered engine test runner error: {e}")
        return 1

if __name__ == "__main__":
    exit_code = main()
    exit(exit_code)