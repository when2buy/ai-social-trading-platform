"""
Production deployment test using standalone DataHub service
Tests complete end-to-end workflow with separate DataHub and Engine processes
@author: Enrico
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import logging
import time
import subprocess
import signal
import pickle
import json  # #UPDATED: Add json import for cleanup commands
import tempfile  # #UPDATED: Add tempfile for test configs
import yaml  # #UPDATED: Add yaml for config creation
from decimal import Decimal
from datetime import datetime, timezone
from pathlib import Path

import redis

from paw.core.engine import PAWEngine
from paw.core.events import MarketEvent

def setup_logging():
    """Set up logging for the data hub script"""
    logging.basicConfig(
        level=logging.WARNING,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler('logs/data_hub.log', mode='a')
        ]
    )
    # Set specific loggers
    logging.getLogger('paw.data.data_hub').setLevel(logging.WARNING)
    logging.getLogger('paw.brokers').setLevel(logging.WARNING)
    logging.getLogger('redis').setLevel(logging.WARNING)  # Reduce Redis noise

class ProductionDeploymentTest:
    """Tests production deployment workflow with standalone DataHub service"""
    
    def __init__(self):
        self.test_results = {}
        self.engine = None
        self.data_hub_process = None
        self.redis_client = None
        self.config_path = None  # Will be set to temp directory
        self.temp_dir = None
        setup_logging()
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.WARNING)
        
    def run_production_test(self) -> bool:
        """Runs production deployment test with standalone DataHub"""
        print("=" * 60)
        print("PRODUCTION DEPLOYMENT TEST")
        print("=" * 60)
        print("Testing: Standalone DataHub + Engine integration")
        print("Architecture: DataHub service → Redis → Engine listener")
        print("Market Data: ZNGA, NOK | iex feed | ZScore via StrategyWrapper")  # #UPDATED: Use test symbols
        print("Supabase: Disabled for testing")
        print()
        try:
            # Setup: Create temporary config directory
            if not self._setup_test_config():
                return False
            # Test 1: Start DataHub Service
            if not self._test_datahub_service_startup():
                return False
            # Test 2: Start Engine in Listener Mode
            if not self._test_engine_listener_startup():
                return False
            # Test 3: Validate System Integration
            if not self._test_system_integration():
                return False
            # Test 4: Test Market Data Flow
            if not self._test_production_data_flow():
                return False
            # Test 5: Test Engine Functionality
            if not self._test_engine_functionality():
                return False
            # Test 6: Clean Shutdown
            if not self._test_clean_shutdown():
                return False
            self._print_final_summary()
            return all(self.test_results.values())
        except Exception as e:
            print(f"[FATAL] Production test crashed: {e}")
            self.test_results['system_crash'] = False
            return False
        finally:
            self._cleanup()
    
    def _setup_test_config(self) -> bool:
        """Create temporary config directory for testing"""
        print("=== Setup: Creating Test Configuration ===")
        try:
            # Create temporary directory
            self.temp_dir = tempfile.mkdtemp(prefix='production_test_')
            self.config_path = Path(self.temp_dir)
            (self.config_path / 'strategies').mkdir(exist_ok=True)
            
            # Create engine.yaml
            engine_config = {
                'instance_identifier': 'production-test-engine',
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
            with open(self.config_path / 'engine.yaml', 'w') as f:
                yaml.dump(engine_config, f, default_flow_style=False)
            
            # Create brokers.yaml  
            brokers_config = {
                'alpaca': {
                    'api_key': 'PK7G9JU824A23F81J6HL',
                    'secret_key': 'a87SkgLIaPGmA2fSrj771cMeNPyPYD26HJauisvd',
                    'paper': True,
                    'commission_rate': 0.0,
                    'market_mode': 'listener',  # #UPDATED: Use listener mode for DataHub integration
                    'redis_host': 'localhost',
                    'redis_port': 6379
                }
            }
            with open(self.config_path / 'brokers.yaml', 'w') as f:
                yaml.dump(brokers_config, f, default_flow_style=False)
            
            # Create supabase.yaml
            supabase_config = {
                'enabled': False,
                'key': 'dummy_key',
                'url': 'https://dummy.supabase.co'
            }
            with open(self.config_path / 'supabase.yaml', 'w') as f:
                yaml.dump(supabase_config, f, default_flow_style=False)
            
            # Create strategies/strategy_wrapper.yaml with test symbols
            strategy_instances = []
            for symbol in ['ZNGA', 'NOK']:  # #UPDATED: Use test symbols  
                strategy_instance = {
                    'strategy_class_name': 'ZScoreSingleStrategy',
                    'module_name': 'zscore_single',
                    'symbols': [[symbol]],
                    'market_data_broker': 'alpaca',
                    'execution_broker': 'alpaca',
                    'data_feed': 'iex',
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
            with open(self.config_path / 'strategies' / 'strategy_wrapper.yaml', 'w') as f:
                yaml.dump(strategy_wrapper_config, f, default_flow_style=False)
            
            print(f"[PASS] Test config created in {self.temp_dir}")
            return True
            
        except Exception as e:
            print(f"[FAIL] Test config setup failed: {e}")
            return False
    
    def _test_datahub_service_startup(self) -> bool:
        print("=== Test 1: DataHub Service Startup ===")
        try:
            # Check Redis is available
            self.redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
            self.redis_client.ping()
            print("[PASS] Redis connection verified")
            # Start DataHub service as subprocess
            print("Starting DataHub service...")
            cmd = [sys.executable, "scripts/run_data_hub.py"]
            # Start DataHub in background
            self.data_hub_process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                universal_newlines=True
            )
            # Give DataHub time to start and check if it's running
            time.sleep(3)
            if self.data_hub_process.poll() is not None:
                # Process has terminated
                output, _ = self.data_hub_process.communicate()
                print(f"[FAIL] DataHub process terminated: {output}")
                self.test_results['datahub_service_startup'] = False
                return False
            print("[PASS] DataHub service started successfully")
            print("[PASS] DataHub running as standalone service")
            self.test_results['datahub_service_startup'] = True
            return True
        except Exception as e:
            print(f"[FAIL] DataHub service startup failed: {e}")
            self.test_results['datahub_service_startup'] = False
            return False
    
    def _test_engine_listener_startup(self) -> bool:
        print("=== Test 2: Engine Startup (Listener Mode) ===")
        try:
            # Set up environment for testing
            os.environ['SUPABASE_URL'] = 'https://dummy.supabase.co'
            os.environ['SUPABASE_KEY'] = 'dummy-key-for-testing'
            print("Initializing PAW Engine in listener mode...")
            self.engine = PAWEngine(config_path=self.config_path, mode='paper')
            # Initialize engine normally - it will use the DataHubClient
            self.engine.initialize()
            print("[PASS] Engine initialized with DataHub client integration")
            # Validate components
            if not self.engine.brokers:
                print("[FAIL] No brokers initialized")
                self.test_results['engine_listener_startup'] = False
                return False
            print(f"[PASS] Broker pool: {list(self.engine.brokers.keys())}")
            if not self.engine.strategies:
                print("[FAIL] No strategies initialized")
                self.test_results['engine_listener_startup'] = False
                return False
            print(f"[PASS] Strategies: {list(self.engine.strategies.keys())}")
            # Validate StrategyWrapper
            if 'strategy_wrapper' in self.engine.strategies:
                wrapper = self.engine.strategies['strategy_wrapper']
                print(f"[PASS] StrategyWrapper: {len(wrapper.child_strategies)} children")
            if not self.engine.portfolio:
                print("[FAIL] Portfolio manager not initialized")
                self.test_results['engine_listener_startup'] = False
                return False
            print("[PASS] Portfolio manager initialized")
            print("[PASS] Engine startup successful")
            self.test_results['engine_listener_startup'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Engine startup failed: {e}")
            self.test_results['engine_listener_startup'] = False
            return False
    
    def _test_system_integration(self) -> bool:
        print("=== Test 3: System Integration Validation ===")
        try:
            # Test DataHub client integration
            if not self.engine.data_hub_client:
                print("[FAIL] Engine has no DataHub client")
                self.test_results['system_integration'] = False
                return False
            print("[PASS] Engine has DataHub client")
            # Test broker connections
            for broker_name, broker in self.engine.brokers.items():
                if not broker.is_connected():
                    print(f"[FAIL] Broker {broker_name} not connected")
                    self.test_results['system_integration'] = False
                    return False
                print(f"[PASS] Broker {broker_name} connected")
            # Test strategy-broker assignments
            wrapper = self.engine.strategies['strategy_wrapper']
            for child_id, child_strategy in wrapper.child_strategies.items():
                if not child_strategy.broker:
                    print(f"[FAIL] Child {child_id} has no broker")
                    self.test_results['system_integration'] = False
                    return False
                print(f"[PASS] Child {child_id} has broker")
            # Test event bus
            if not self.engine.event_bus._running:
                print("[FAIL] Event bus not running")
                self.test_results['system_integration'] = False
                return False
            print("[PASS] Event bus running")
            print("[PASS] System integration successful")
            self.test_results['system_integration'] = True
            return True
        except Exception as e:
            print(f"[FAIL] System integration failed: {e}")
            self.test_results['system_integration'] = False
            return False
    
    def _test_production_data_flow(self) -> bool:
        print("=== Test 4: Production Market Data Flow ===")
        try:
            # Trigger on market open
            try:
                self.engine.on_market_open()
            except Exception as e:
                print("[FAIL] On market open didn't work")
                self.test_results['production_data_flow'] = False
                return False
            print("[PASS] On market open successful")
            time.sleep(1)
            # Since market is closed, inject mock events to test the pipeline
            print("Injecting mock market events...")
            # Create mock events
            mock_events = []
            for symbol in ['ZNGA', 'NOK']:  # #UPDATED: Use test symbols
                event = MarketEvent(
                    symbol=symbol,
                    source_ts=datetime.now(timezone.utc),
                    px_last=Decimal('150.00'),
                    px_volume=Decimal('1000'),
                    px_open=Decimal('149.50'),
                    px_close=Decimal('150.00'),
                    px_high=Decimal('150.25'),
                    px_low=Decimal('149.25'),
                    bid_price=Decimal('149.98'),
                    ask_price=Decimal('150.02'),
                    bid_size=Decimal('100'),
                    ask_size=Decimal('100'),
                    metadata={'timeframe': '1min'}
                )
                mock_events.append(event)
            # Publish to Redis channels (simulating DataHub)
            redis_publisher = redis.Redis(host='localhost', port=6379, decode_responses=False)
            initial_events_processed = getattr(self.engine.event_bus, '_events_processed', 0)
            for event in mock_events:
                channel = f"market:{event.symbol.lower()}:alpaca:iex:bars"
                serialized_event = pickle.dumps(event)
                redis_publisher.publish(channel, serialized_event)
                print(f"[PASS] Published mock event for {event.symbol} in channel {channel}")
            # Wait for processing
            print("Waiting for event processing...")
            time.sleep(3)
            # Check if events were processed
            final_events_processed = getattr(self.engine.event_bus, '_events_processed', 0)
            events_processed = final_events_processed - initial_events_processed
            if events_processed > 0:
                print(f"[PASS] Event bus processed {events_processed} events")
            else:
                print("[FAIL] No events processed")
                self.test_results['production_data_flow'] = False
                return False
            # Trigger on market close
            try:
                self.engine.on_market_close()
            except Exception as e:
                print("[FAIL] On market close didn't work")
                self.test_results['production_data_flow'] = False
                return False
            print("[PASS] On market close successful")
            time.sleep(1)
            print("[PASS] Production data flow test completed")
            self.test_results['production_data_flow'] = True
            time.sleep(1)
            return True
        except Exception as e:
            print(f"[FAIL] Production data flow test failed: {e}")
            self.test_results['production_data_flow'] = False
            return False
    
    def _test_engine_functionality(self) -> bool:
        print("=== Test 5: Engine Functionality ===")
        try:
            # Test position queries
            wrapper = self.engine.strategies['strategy_wrapper']
            for child_id, child_strategy in wrapper.child_strategies.items():
                try:
                    positions = child_strategy.broker.get_positions()
                    print(f"[PASS] Child {child_id} can query positions: {len(positions)} positions")
                except Exception as e:
                    print(f"[FAIL] Child {child_id} position query failed: {e}")
                    self.test_results['engine_functionality'] = False
                    return False
            # Test portfolio manager
            try:
                portfolio_positions = self.engine.portfolio.get_positions()
                print(f"[PASS] Portfolio manager tracking {portfolio_positions}")
            except Exception as e:
                print(f"[FAIL] Portfolio manager error: {e}")
                self.test_results['engine_functionality'] = False
                return False
            print("[PASS] Engine functionality test successful")
            self.test_results['engine_functionality'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Engine functionality test failed: {e}")
            self.test_results['engine_functionality'] = False
            return False

    def _test_clean_shutdown(self) -> bool:
        print("=== Test 6: Clean Shutdown ===")
        try:
            # Shutdown engine
            if self.engine:
                print("Shutting down engine...")
                self.engine.shutdown()
                print("[PASS] Engine shutdown completed")
            # Shutdown DataHub service
            if self.data_hub_process:
                print("Shutting down DataHub service...")
                self.data_hub_process.send_signal(signal.SIGINT)
                try:
                    self.data_hub_process.wait(timeout=10)
                    print("[PASS] DataHub service shutdown completed")
                except subprocess.TimeoutExpired:
                    print("[WARN] DataHub service shutdown timeout - killing")
                    self.data_hub_process.kill()
                    self.data_hub_process.wait()
            print("[PASS] Clean shutdown successful")
            self.test_results['clean_shutdown'] = True
            return True
        except Exception as e:
            print(f"[FAIL] Clean shutdown failed: {e}")
            self.test_results['clean_shutdown'] = False
            return False
    
    def _print_final_summary(self):
        """Print comprehensive test summary"""
        print("=" * 60)
        print("PRODUCTION DEPLOYMENT TEST SUMMARY")
        print("=" * 60)

        total_tests = len(self.test_results)
        passed_tests = sum(self.test_results.values())        
        for test_name, result in self.test_results.items():
            status = "[PASS]" if result else "[FAIL]"
            print(f"{test_name.replace('_', ' ').title()}: {status}")
        
        print(f"\nResult: {passed_tests}/{total_tests} tests passed")
        if passed_tests == total_tests:
            print("\n" + "=" * 60)
            print("PRODUCTION DEPLOYMENT READY")
            print("System validated with standalone DataHub service")
            print("Ready for production paper trading deployment")
            print("Architecture: DataHub service → Redis → Engine instances")
            print("=" * 60)
        else:
            print("\n" + "=" * 60)
            print("PRODUCTION DEPLOYMENT NOT READY")
            print("Critical issues found - fix before deployment")
            print("=" * 60)
    
    def _cleanup(self):
        """Clean up test resources and DataHub subscriptions"""
        try:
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
            
            # Kill DataHub process if still running
            if self.data_hub_process and self.data_hub_process.poll() is None:
                self.data_hub_process.kill()
                self.data_hub_process.wait()
            # Close Redis connection
            if self.redis_client:
                self.redis_client.close()
            
            # Clean up temp config directory
            if self.temp_dir:
                import shutil
                try:
                    shutil.rmtree(self.temp_dir)
                    print(f"Cleaned up temp config directory: {self.temp_dir}")
                except Exception as e:
                    print(f"Failed to clean up temp directory: {e}")
        except:
            pass

def main():
    """Run production deployment test"""
    # Ensure Redis is running
    try:
        redis_test = redis.Redis(host='localhost', port=6379)
        redis_test.ping()
        redis_test.close()
    except Exception as e:
        print(f"[FATAL] Redis not accessible: {e}")
        print("Start Redis server: redis-server")
        return 1
    # Run the test
    test_runner = ProductionDeploymentTest()
    try:
        success = test_runner.run_production_test()
        return 0 if success else 1
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
        return 1
    except Exception as e:
        print(f"Production test runner error: {e}")
        return 1

if __name__ == "__main__":
    exit_code = main()
    exit(exit_code)