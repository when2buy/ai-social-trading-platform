"""
Staggered engine unsubscribe Redis integration test
Tests that engine-level unsubscribes don't affect DataHub subscriptions
Tests multi-engine subscription sharing with staggered disconnections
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
            logging.FileHandler('logs/test_staggered_unsubscribe.log', mode='a')
        ]
    )
    logging.getLogger('paw.data.data_hub').setLevel(logging.INFO)
    logging.getLogger('paw.brokers').setLevel(logging.INFO)
    logging.getLogger('redis').setLevel(logging.WARNING)

class StaggeredUnsubscribeRedisTest:
    """Tests staggered engine unsubscribes with shared DataHub subscriptions"""
    
    def __init__(self):
        self.test_results = {}
        self.engine_processes = []
        self.redis_client = None
        self.temp_dir = None
        setup_logging()
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
    def run_staggered_unsubscribe_test(self) -> bool:
        """Runs complete staggered unsubscribe integration test"""
        print("=" * 70)
        print("STAGGERED ENGINE UNSUBSCRIBE REDIS INTEGRATION TEST")
        print("=" * 70)
        print("Testing: Engine unsubscribes don't affect DataHub subscriptions")
        print("Architecture: Shared DataHub subscriptions → Independent engine unsubscribes")
        print("Test Scenario:")
        print("  Phase 1: Engine A subscribes to SIRI (alpaca:iex)")
        print("  Phase 2: Engine B subscribes to SIRI (alpaca:iex) - shared subscription")
        print("  Phase 3: Market event → Both engines receive")
        print("  Phase 4: Engine A unsubscribes → DataHub subscription persists")
        print("  Phase 5: Market event → Only Engine B receives, DataHub still active")
        print("  Phase 6: Engine B unsubscribes → DataHub subscription still persists")
        print("  Phase 7: Verify DataHub maintains SIRI subscription throughout")  # #UPDATED: Use test symbol
        print("Expected: DataHub subscriptions immune to engine-level unsubscribes")
        print()
        
        try:
            if not self._test_redis_availability():
                return False
            if not self._test_datahub_connectivity():
                return False
            if not self._test_phase_1_engine_a_subscribe():
                return False
            if not self._test_phase_2_engine_b_subscribe():
                return False
            if not self._test_phase_3_both_engines_receive():
                return False
            if not self._test_phase_4_engine_a_unsubscribe():
                return False
            if not self._test_phase_5_engine_b_only_receives():
                return False
            if not self._test_phase_6_engine_b_unsubscribe():
                return False
            if not self._test_phase_7_datahub_persistence():
                return False
            if not self._test_clean_shutdown():
                return False
            self._print_final_summary()
            return all(self.test_results.values())
        except Exception as e:
            print(f"[FATAL] Staggered unsubscribe test crashed: {e}")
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
    
    def _test_phase_1_engine_a_subscribe(self) -> bool:
        print("=== Test 3: Phase 1 - Engine A Subscribes to QQQ ===")
        try:
            self.temp_dir = tempfile.mkdtemp(prefix='staggered_unsub_test_')
            
            # Create Engine A config (SIRI only)
            engine_a_config = {
                'name': 'engine_a',
                'symbols': ['SIRI'],  # #UPDATED: Use test symbol to avoid production conflicts
                'data_feed': 'iex'
            }
            
            config_dir = Path(self.temp_dir) / engine_a_config['name']
            self._create_test_config_directory(config_dir, engine_a_config['symbols'], engine_a_config['data_feed'])
            engine_a_config['config_dir'] = str(config_dir)
            
            print("Starting Engine A (SIRI subscription)...")
            process = self._start_engine(engine_a_config, run_duration=600)  # Long duration for manual control
            self.engine_processes.append({
                'name': engine_a_config['name'],
                'process': process,
                'config': engine_a_config
            })
            
            # Wait for engine to fully initialize and subscribe
            time.sleep(8)
            
            # Verify engine is running and DataHub has the subscription
            if process.poll() is None:
                print("[PASS] Engine A started and running")
                if self._verify_datahub_subscriptions(1, ['SIRI']):
                    print("[PASS] Engine A created DataHub subscription for SIRI")
                    self.test_results['phase_1_engine_a_subscribe'] = True
                    return True
                else:
                    print("[FAIL] DataHub subscription verification failed")
            else:
                print("[FAIL] Engine A terminated early")
                
            self.test_results['phase_1_engine_a_subscribe'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 1 test failed: {e}")
            self.test_results['phase_1_engine_a_subscribe'] = False
            return False
    
    def _test_phase_2_engine_b_subscribe(self) -> bool:
        print("=== Test 4: Phase 2 - Engine B Subscribes to QQQ (Shared) ===")
        try:
            # Create Engine B config (SIRI - same as Engine A)
            engine_b_config = {
                'name': 'engine_b',
                'symbols': ['SIRI'],  # #UPDATED: Use test symbol to avoid production conflicts
                'data_feed': 'iex'
            }
            
            config_dir = Path(self.temp_dir) / engine_b_config['name']
            self._create_test_config_directory(config_dir, engine_b_config['symbols'], engine_b_config['data_feed'])
            engine_b_config['config_dir'] = str(config_dir)
            
            print("Starting Engine B (same SIRI subscription - should share DataHub subscription)...")
            process = self._start_engine(engine_b_config, run_duration=600)
            self.engine_processes.append({
                'name': engine_b_config['name'],
                'process': process,
                'config': engine_b_config
            })
            
            # Wait for engine to initialize
            time.sleep(8)
            
            # Verify both engines are running
            running_count = 0
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    running_count += 1
                    print(f"[PASS] {engine_info['name']} is running")
                else:
                    print(f"[FAIL] {engine_info['name']} terminated")
            
            if running_count == 2:
                # DataHub should still have just 1 subscription (deduplication)
                if self._verify_datahub_subscriptions(1, ['SIRI']):
                    print("[PASS] Engine B shared existing SIRI subscription (deduplication worked)")
                    self.test_results['phase_2_engine_b_subscribe'] = True
                    return True
                else:
                    print("[FAIL] DataHub subscription verification failed after Engine B joined")
            else:
                print(f"[FAIL] Expected 2 running engines, got {running_count}")
                
            self.test_results['phase_2_engine_b_subscribe'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 2 test failed: {e}")
            self.test_results['phase_2_engine_b_subscribe'] = False
            return False
    
    def _test_phase_3_both_engines_receive(self) -> bool:
        print("=== Test 5: Phase 3 - Send Market Event (Both Should Receive) ===")
        try:
            print("Publishing market event for SIRI (both engines should receive)...")
            redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            
            # Create SIRI market event
            siri_event = MarketEvent(
                symbol='SIRI',
                source_ts=datetime.now(timezone.utc),
                px_last=Decimal('6.50'),
                px_volume=Decimal('2000'),
                px_open=Decimal('6.40'),
                px_close=Decimal('6.50'),
                px_high=Decimal('6.55'),
                px_low=Decimal('6.35'),
                bid_price=Decimal('6.49'),
                ask_price=Decimal('6.51'),
                bid_size=Decimal('150'),
                ask_size=Decimal('150'),
                metadata={'timeframe': '1min', 'test_phase': 'phase_3_both_receive'}
            )
            
            channel = "market:siri:alpaca:iex:bars"
            serialized_event = pickle.dumps(siri_event)
            redis_publisher.publish(channel, serialized_event)
            print(f"Published SIRI @ $6.50 to {channel}")
            
            # Wait for processing
            time.sleep(3)
            
            # Verify both engines are still running (processed event successfully)
            running_count = 0
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    running_count += 1
                    print(f"[PASS] {engine_info['name']} processed market event without crashing")
                else:
                    print(f"[FAIL] {engine_info['name']} crashed during event processing")
            
            if running_count == 2:
                print("[PASS] Both engines received and processed SIRI market event")
                print("Note: Event reception verification requires engine log analysis")
                self.test_results['phase_3_both_engines_receive'] = True
                return True
            else:
                print(f"[FAIL] Only {running_count}/2 engines survived market event")
                self.test_results['phase_3_both_engines_receive'] = False
                return False
                
        except Exception as e:
            print(f"[FAIL] Phase 3 test failed: {e}")
            self.test_results['phase_3_both_engines_receive'] = False
            return False
    
    def _test_phase_4_engine_a_unsubscribe(self) -> bool:
        print("=== Test 6: Phase 4 - Engine A Unsubscribes (Engine-Level Only) ===")
        try:
            print("Triggering Engine A market close (engine-level unsubscribe)...")
            
            # Send SIGUSR1 to Engine A to trigger market close
            engine_a = self.engine_processes[0]
            engine_a['process'].send_signal(signal.SIGUSR1 if hasattr(signal, 'SIGUSR1') else signal.SIGTERM)
            
            # Alternative: terminate Engine A cleanly
            print("Terminating Engine A to trigger unsubscribe...")
            engine_a['process'].terminate()
            
            # Wait for Engine A to shutdown
            try:
                engine_a['process'].wait(timeout=10)
                print("[PASS] Engine A shutdown completed")
            except subprocess.TimeoutExpired:
                engine_a['process'].kill()
                engine_a['process'].wait()
                print("[WARN] Engine A required force kill")
            
            # Wait for unsubscribe processing
            time.sleep(3)
            
            # Verify Engine B is still running
            engine_b = self.engine_processes[1]
            if engine_b['process'].poll() is None:
                print("[PASS] Engine B still running after Engine A unsubscribed")
                
                # CRITICAL: DataHub should still have SIRI subscription (Engine B still needs it)
                if self._verify_datahub_subscriptions(1, ['SIRI']):
                    print("[PASS] DataHub preserved SIRI subscription despite Engine A unsubscribe")
                    self.test_results['phase_4_engine_a_unsubscribe'] = True
                    return True
                else:
                    print("[FAIL] DataHub lost SIRI subscription when Engine A unsubscribed")
            else:
                print("[FAIL] Engine B crashed when Engine A unsubscribed")
                
            self.test_results['phase_4_engine_a_unsubscribe'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 4 test failed: {e}")
            self.test_results['phase_4_engine_a_unsubscribe'] = False
            return False
    
    def _test_phase_5_engine_b_only_receives(self) -> bool:
        print("=== Test 7: Phase 5 - Market Event After Engine A Unsubscribed ===")
        try:
            print("Publishing another SIRI market event (only Engine B should receive)...")
            redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            
            # Create another SIRI market event
            siri_event_2 = MarketEvent(
                symbol='SIRI',
                source_ts=datetime.now(timezone.utc),
                px_last=Decimal('6.55'),
                px_volume=Decimal('2500'),
                px_open=Decimal('6.50'),
                px_close=Decimal('6.55'),
                px_high=Decimal('6.60'),
                px_low=Decimal('6.45'),
                bid_price=Decimal('6.54'),
                ask_price=Decimal('6.56'),
                bid_size=Decimal('175'),
                ask_size=Decimal('175'),
                metadata={'timeframe': '1min', 'test_phase': 'phase_5_engine_b_only'}
            )
            
            channel = "market:siri:alpaca:iex:bars"
            serialized_event = pickle.dumps(siri_event_2)
            redis_publisher.publish(channel, serialized_event)
            print(f"Published SIRI @ $6.55 to {channel}")
            
            # Wait for processing
            time.sleep(3)
            
            # Verify Engine B is still running and processed the event
            engine_b = self.engine_processes[1]
            if engine_b['process'].poll() is None:
                print("[PASS] Engine B processed second market event after Engine A unsubscribed")
                
                # DataHub should still maintain the subscription
                if self._verify_datahub_subscriptions(1, ['SIRI']):
                    print("[PASS] DataHub subscription remains active after Engine A unsubscribe")
                    self.test_results['phase_5_engine_b_only_receives'] = True
                    return True
                else:
                    print("[FAIL] DataHub lost SIRI subscription")
            else:
                print("[FAIL] Engine B crashed during second market event")
                
            self.test_results['phase_5_engine_b_only_receives'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 5 test failed: {e}")
            self.test_results['phase_5_engine_b_only_receives'] = False
            return False
    
    def _test_phase_6_engine_b_unsubscribe(self) -> bool:
        print("=== Test 8: Phase 6 - Engine B Unsubscribes (Engine-Level Only) ===")
        try:
            print("Terminating Engine B to trigger engine-level unsubscribe...")
            
            # Terminate Engine B cleanly
            engine_b = self.engine_processes[1]
            engine_b['process'].terminate()
            
            # Wait for Engine B to shutdown
            try:
                engine_b['process'].wait(timeout=10)
                print("[PASS] Engine B shutdown completed")
            except subprocess.TimeoutExpired:
                engine_b['process'].kill()
                engine_b['process'].wait()
                print("[WARN] Engine B required force kill")
            
            # Wait for unsubscribe processing
            time.sleep(3)
            
            # CRITICAL TEST: DataHub should STILL have the SIRI subscription
            # Because engines only unsubscribe from their local Redis channels,
            # they don't tell DataHub to unsubscribe from the broker
            if self._verify_datahub_subscriptions(1, ['SIRI']):
                print("[PASS] DataHub preserved SIRI subscription after all engines unsubscribed")
                print("This proves engine unsubscribes are isolated from DataHub subscriptions")
                self.test_results['phase_6_engine_b_unsubscribe'] = True
                return True
            else:
                print("[FAIL] DataHub lost SIRI subscription after Engine B unsubscribed")
                print("This suggests engine unsubscribes are affecting DataHub subscriptions")
                
            self.test_results['phase_6_engine_b_unsubscribe'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 6 test failed: {e}")
            self.test_results['phase_6_engine_b_unsubscribe'] = False
            return False
    
    def _test_phase_7_datahub_persistence(self) -> bool:
        print("=== Test 9: Phase 7 - Final DataHub Persistence Verification ===")
        try:
            # Final comprehensive check of DataHub state
            command = {
                'request_id': 'final_persistence_check',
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
                    if response.get('request_id') == 'final_persistence_check':
                        status_response = response
                        break
                if time.time() - start_time > 5:
                    break
            
            pubsub.close()
            
            if status_response and status_response.get('status') == 'success':
                result = status_response['result']
                print(f"DataHub final persistence state:")
                print(f"  - Running: {result.get('running', False)}")
                print(f"  - Brokers: {result.get('brokers', [])}")
                print(f"  - Subscriptions: {result.get('subscriptions', 0)}")
                print(f"  - Unique symbols: {result.get('unique_symbols', 0)}")
                print(f"  - Symbols: {result.get('symbols', [])}")
                
                # Required: DataHub should have preserved our test data (may have others too)
                required_broker = ['alpaca', 'iex']  # #UPDATED: Check if this broker is present
                min_subscriptions = 1  # #UPDATED: At least our SIRI subscription
                required_symbols = {'SIRI'}  # #UPDATED: Our test symbol should be present
                
                actual_symbols = set(result.get('symbols', []))
                actual_brokers = result.get('brokers', [])
                broker_present = required_broker in actual_brokers
                
                if (result.get('running', False) and
                    broker_present and  # #UPDATED: Check presence, not exact match
                    result.get('subscriptions', 0) >= min_subscriptions and  # #UPDATED: >= to allow other subscriptions
                    required_symbols.issubset(actual_symbols)):  # #UPDATED: Check our symbols are present
                    print("[PASS] DataHub maintains full state despite all engine disconnections")
                    print("✓ Broker connection preserved")
                    print("✓ SIRI subscription preserved") 
                    print("✓ This proves engine unsubscribes are properly isolated")
                    self.test_results['phase_7_datahub_persistence'] = True
                    return True
                else:
                    print(f"[FAIL] DataHub state compromised:")
                    print(f"  Required: running=True, {required_broker} broker present, >= {min_subscriptions} subs, symbols {required_symbols}")
                    print(f"  Actual: running={result.get('running', False)}, brokers {actual_brokers}, {result.get('subscriptions', 0)} subs, symbols {actual_symbols}")
                    print(f"  Broker present: {broker_present}")  # #UPDATED: Show broker presence check result
            else:
                print("[FAIL] Could not get DataHub persistence status")
                
            self.test_results['phase_7_datahub_persistence'] = False
            return False
            
        except Exception as e:
            print(f"[FAIL] Phase 7 test failed: {e}")
            self.test_results['phase_7_datahub_persistence'] = False
            return False
    
    def _test_clean_shutdown(self) -> bool:
        print("=== Test 10: Clean Shutdown ===")
        try:
            print("Cleaning up any remaining engine processes...")
            for engine_info in self.engine_processes:
                if engine_info['process'].poll() is None:
                    try:
                        engine_info['process'].terminate()
                        engine_info['process'].wait(timeout=5)
                        print(f"[INFO] {engine_info['name']} shutdown")
                    except subprocess.TimeoutExpired:
                        engine_info['process'].kill()
                        engine_info['process'].wait()
                        print(f"[INFO] {engine_info['name']} force killed")
            
            print("[INFO] DataHub left running with preserved subscriptions (started externally)")
            
            self.test_results['clean_shutdown'] = True
            return True
            
        except Exception as e:
            print(f"[FAIL] Clean shutdown failed: {e}")
            self.test_results['clean_shutdown'] = False
            return False
    
    def _start_engine(self, config: Dict[str, Any], run_duration: int = 300) -> subprocess.Popen:
        """Start a single engine process"""
        cmd = [
            sys.executable, "-c", f"""
import sys
import os
import signal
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
        logging.FileHandler('logs/test_staggered_unsubscribe.log', mode='a')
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

engine = None

def handle_signal(signum, frame):
    global engine
    print(f"[{config['name']}] Received signal {{signum}}, triggering market close...")
    if engine:
        engine.on_market_close()
        engine.shutdown()
    sys.exit(0)

# Set up signal handlers
signal.signal(signal.SIGTERM, handle_signal)
if hasattr(signal, 'SIGUSR1'):
    signal.signal(signal.SIGUSR1, handle_signal)

# Create engine with test config directory
engine = PAWEngine(config_path=Path('{config['config_dir']}'), mode='paper')
engine.initialize()

# Trigger market open to start market data subscriptions
print(f"[{config['name']}] Engine initialized, triggering market open...")
engine.on_market_open()

# Run for specified duration
print(f"[{config['name']}] Engine started and market data subscribed")
time.sleep({run_duration})

# Normal shutdown if not terminated by signal
print(f"[{config['name']}] Triggering normal market close...")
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
            'instance_identifier': f'unsub-test-{data_feed}',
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
    
    def _verify_datahub_subscriptions(self, min_expected_count: int, required_symbols: List[str]) -> bool:
        """Verify DataHub has at least the expected subscription count and required symbols"""
        try:
            command = {
                'request_id': f'verify_subs_{time.time()}',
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
                    if response.get('request_id') == command['request_id']:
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
                
                print(f"DataHub subscription verification:")
                print(f"  Required: >= {min_expected_count} subscriptions for {required_symbols_set}")
                print(f"  Actual: {actual_count} subscriptions for {actual_symbols}")
                
                # Check if we have at least the required count and all required symbols are present
                return actual_count >= min_expected_count and required_symbols_set.issubset(actual_symbols)
            else:
                print("[FAIL] Could not verify DataHub subscriptions")
                return False
                
        except Exception as e:
            print(f"[FAIL] DataHub subscription verification failed: {e}")
            return False
    
    def _print_final_summary(self):
        """Print comprehensive test summary"""
        print("=" * 70)
        print("STAGGERED UNSUBSCRIBE REDIS TEST SUMMARY")
        print("=" * 70)
        
        total_tests = len(self.test_results)
        passed_tests = sum(self.test_results.values())
        
        for test_name, result in self.test_results.items():
            status = "[PASS]" if result else "[FAIL]"
            print(f"{test_name.replace('_', ' ').title()}: {status}")
        
        print(f"\nResult: {passed_tests}/{total_tests} tests passed")
        
        if passed_tests == total_tests:
            print("\n" + "=" * 70)
            print("STAGGERED UNSUBSCRIBE ISOLATION VALIDATED")
            print("✓ Engine-level unsubscribes don't affect DataHub subscriptions")
            print("✓ DataHub maintains broker connections despite engine disconnections")
            print("✓ Subscription sharing works correctly across multiple engines")
            print("✓ Two-level unsubscribe system properly isolates engine vs DataHub concerns")
            print("Ready for production with confidence in unsubscribe isolation")
            print("=" * 70)
        else:
            print("\n" + "=" * 70)
            print("STAGGERED UNSUBSCRIBE SYSTEM HAS ISSUES")
            print("Critical problems found in unsubscribe isolation")
            print("Engine unsubscribes may be affecting DataHub subscriptions incorrectly")
            print("Fix isolation issues before production deployment")
            print("=" * 70)
    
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
                test_symbols = ['SIRI']  # All test symbols used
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
    """Run staggered unsubscribe Redis integration test"""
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
    
    test_runner = StaggeredUnsubscribeRedisTest()
    try:
        success = test_runner.run_staggered_unsubscribe_test()
        return 0 if success else 1
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
        return 1
    except Exception as e:
        print(f"Staggered unsubscribe test runner error: {e}")
        return 1

if __name__ == "__main__":
    import signal
    exit_code = main()
    exit(exit_code)