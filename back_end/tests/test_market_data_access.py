#!/usr/bin/env python3
"""
Test script to verify market data access permissions
This script tests whether the configured API keys have access to the specified data feeds
"""

import sys
import asyncio
from pathlib import Path

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from paw.utils.env_path import CONFIG_PATH
from paw.utils.config_loader import load_config
from paw.supabase.session_manager import create_strategy_configs_data

async def test_alpaca_data_feed_access(broker_config, data_feed_type):
    """Test access to Alpaca data feed"""
    test_stream = None
    try:
        from alpaca.data.live.stock import StockDataStream
        from alpaca.data.enums import DataFeed
        
        if data_feed_type == 'SIP':
            test_stream = StockDataStream(broker_config['api_key'], broker_config['secret_key'], feed=DataFeed.SIP)
        elif data_feed_type == 'IEX':
            test_stream = StockDataStream(broker_config['api_key'], broker_config['secret_key'], feed=DataFeed.IEX)
        else:
            return f"Unknown data feed type: {data_feed_type}"
            
        # Try to subscribe to a test symbol to validate permissions
        async def on_bar(_bar):
            pass  # Just a dummy handler
            
        # This will fail if we don't have access to the data feed
        test_stream.subscribe_bars(on_bar, 'AAPL')
        await test_stream._start_ws()       # open websocket, perform auth
        await asyncio.sleep(1.0)     # give server a moment to reject if unauthorized
        await test_stream.stop_ws()          # cleanly close
        
        return None  # Success
        
    except Exception as e:
        return f"Cannot access {data_feed_type} data feed: {e}"
        
    finally:
        # Clean up the stream
        if test_stream:
            try:
                await test_stream.close()
            except:
                pass  # Ignore cleanup errors

def main():
    """Test market data access for all configured strategies"""
    print("Testing market data access permissions...")
    print("=" * 50)
    
    try:
        # Load configs
        config = {}
        config['broker'] = load_config(CONFIG_PATH / "brokers.yaml")
        config['engine'] = load_config(CONFIG_PATH / "engine.yaml")
        config['supabase'] = load_config(CONFIG_PATH / "supabase.yaml")
        
        enabled_strategies = {name for name, info in config['engine']['strategies'].items() if info['enabled']}
        strategies_dir = CONFIG_PATH / 'strategies'
        config['strategies'] = {}
        
        for strategy_file in strategies_dir.glob('*.yaml'):
            strategy_name = strategy_file.stem
            if strategy_name in enabled_strategies:
                config['strategies'][strategy_name] = load_config(strategy_file)
        
        strategy_configs = create_strategy_configs_data(all_configs=config)
        
        # Test each unique combination of broker + data feed
        tested_combinations = set()
        errors = []
        
        for strategy_config in strategy_configs:
            market_data_broker = strategy_config['market_data_broker']
            data_feed = strategy_config['data_feed']
            strategy_id = strategy_config['strategy_id']
            
            combo_key = (market_data_broker, data_feed)
            
            if combo_key in tested_combinations:
                print(f"✓ {strategy_id}: Using already tested {market_data_broker}/{data_feed}")
                continue
                
            tested_combinations.add(combo_key)
            
            print(f"Testing {strategy_id}: {market_data_broker} broker with {data_feed} data feed...")
            
            if market_data_broker == 'alpaca':
                try:
                    broker_config = config['broker']['alpaca']
                    error_msg = asyncio.run(test_alpaca_data_feed_access(broker_config, data_feed.upper()))
                    
                    if error_msg:
                        print(f"✗ FAILED: {error_msg}")
                        errors.append(f"{strategy_id}: {error_msg}")
                    else:
                        print(f"✓ SUCCESS: {data_feed} data feed access confirmed")
                        
                except Exception as e:
                    error_msg = f"Test failed with exception: {e}"
                    print(f"✗ ERROR: {error_msg}")
                    errors.append(f"{strategy_id}: {error_msg}")
            else:
                print(f"? SKIPPED: No test implementation for {market_data_broker} broker")
        
        print("\n" + "=" * 50)
        print("SUMMARY:")
        
        if errors:
            print(f"❌ {len(errors)} error(s) found:")
            for error in errors:
                print(f"   - {error}")
            return 1
        else:
            print("✅ All market data access tests passed!")
            return 0
            
    except Exception as e:
        print(f"❌ Test script failed: {e}")
        return 1

if __name__ == "__main__":
    sys.exit(main())