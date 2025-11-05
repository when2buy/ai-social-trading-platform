import os
import asyncio
import time
import uuid
from dotenv import load_dotenv
from supabase import acreate_client, AsyncClient

load_dotenv()
url: str = os.environ.get("SUPABASE_URL")
key: str = os.environ.get("SUPABASE_KEY")

async def create_supabase():
    supabase: AsyncClient = await acreate_client(url, key)
    return supabase

def handle_insert(payload):
    print(f"INSERT detected: {payload}")

def handle_dashboard_notify(payload):
    print(f"Dashboard notification: {payload}")

async def test_realtime():
    print("Starting realtime test...")
    supabase = await create_supabase()
    
    # Subscribe to trades table directly
    trades_channel = supabase.channel("trades_channel")
    await trades_channel.on_postgres_changes(
        "INSERT",
        schema="public", 
        table="trades",
        callback=handle_insert
    ).subscribe()
    print("Subscribed to trades table")
    
    # Subscribe to our custom dashboard_updates channel from triggers
    dashboard_channel = supabase.channel("dashboard_updates")
    await dashboard_channel.on_broadcast(
        "dashboard_updates",
        callback=handle_dashboard_notify
    ).subscribe()
    print("Subscribed to dashboard_updates channel")
    # Wait a moment for subscription to be active
    await asyncio.sleep(2)
    # Cleanup any existing test data
    print("Cleaning up existing test data...")
    await supabase.table('trades').delete().eq('instance_identifier', 'test-instance').execute()
    await supabase.table('trading_sessions').delete().eq('instance_identifier', 'test-instance').execute()
    await supabase.table('instances').delete().eq('instance_identifier', 'test-instance').execute()
    # Create test instance first
    print("Creating test instance...")
    test_instance = {
        "instance_identifier": "test-instance",
        "branch_name": "supabase-wip",
        "deployment_mode": "paper"
    }
    await supabase.table('instances').insert(test_instance).execute()
    print("Test instance created")
    # Create a test session 
    print("Creating test session...")
    test_session = {
        "instance_identifier": "test-instance",
        "branch_name": "supabase-wip", 
        "deployment_mode": "paper",
        "broker_name": "alpaca",
        "session_start": "2025-08-12T12:45:00+00:00"
    }
    session_result = await supabase.table('trading_sessions').insert(test_session).execute()
    session_id = session_result.data[0]['id']
    print(f"Test session created: {session_id}")
    # Insert a test record
    print("Inserting test trade...")
    test_trade = {
        "timestamp": "2025-08-12T12:45:00+00:00",
        "strategy_id": "test_strategy",
        "strategy_type": "test",
        "symbols": ["AAPL"],
        "symbol": "AAPL",
        "side": "BUY",
        "quantity": "100",
        "price": "150.00",
        "session_id": session_id,
        "instance_identifier": "test-instance",
        "old_position": "0",
        "new_position": "100",
        "pnl_gross": "0",
        "pnl_net": "0"
    }
    await supabase.table('trades').insert(test_trade).execute()
    print("Test trade inserted")
    # Listen for a few seconds
    print("Listening for notifications...")
    for i in range(5):
        await asyncio.sleep(1)
        print(f"Waiting... {10-i} seconds left")
    print("Test complete")

if __name__ == "__main__":
    asyncio.run(test_realtime())
