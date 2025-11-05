"""
Migration script to backfill instance_identifier for existing data
This script adds instance_identifier to existing records based on session data
@author: Claude (with PAW Engine architecture)
"""

import os
import sys
from pathlib import Path
import logging
from dotenv import load_dotenv

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).parent.parent.parent
load_dotenv(PROJECT_ROOT / '.env')
sys.path.append(str(PROJECT_ROOT))

from paw.supabase.client import SupabaseClient

def backfill_instance_identifier():
    """
    Backfill instance_identifier in all trading tables based on existing session data
    """
    logger.info("Starting instance_identifier backfill migration")
    
    # Initialize Supabase client
    try:
        client = SupabaseClient(migration_mode=True)
        if not client.connect():
            logger.error("Failed to connect to Supabase")
            return False
        logger.info("Connected to Supabase")
    except Exception as e:
        logger.error(f"Failed to initialize Supabase client: {e}")
        return False
    
    try:
        # Step 1: Ensure all sessions have instance_identifier
        logger.info("Step 1: Checking trading_sessions for missing instance_identifier...")
        sessions_result = client.client.table('trading_sessions').select('id, instance_identifier, branch_name').is_('instance_identifier', 'null').execute()
        
        if sessions_result.data:
            logger.info(f"Found {len(sessions_result.data)} sessions missing instance_identifier")
            for session in sessions_result.data:
                # Use branch_name as fallback instance_identifier
                fallback_instance = session['branch_name'] or 'unknown'
                client.client.table('trading_sessions').update({
                    'instance_identifier': fallback_instance
                }).eq('id', session['id']).execute()
                logger.info(f"Updated session {session['id']} with instance_identifier: {fallback_instance}")
        else:
            logger.info("All trading_sessions have instance_identifier")
        
        # Step 2: Get session -> instance_identifier mapping
        logger.info("Step 2: Building session to instance_identifier mapping...")
        all_sessions = client.client.table('trading_sessions').select('id, instance_identifier').execute()
        session_to_instance = {session['id']: session['instance_identifier'] for session in all_sessions.data}
        logger.info(f"Built mapping for {len(session_to_instance)} sessions")
        
        # Step 3: Create instances table entries for all unique instance_identifiers
        logger.info("Step 3: Ensuring all instances exist in instances table...")
        unique_instances = set(session_to_instance.values())
        
        for instance_id in unique_instances:
            # Check if instance already exists
            existing = client.client.table('instances').select('instance_identifier').eq('instance_identifier', instance_id).execute()
            
            if not existing.data:
                # Get first session for this instance to extract metadata
                first_session = client.client.table('trading_sessions').select('*').eq(
                    'instance_identifier', instance_id
                ).order('session_start').limit(1).execute()
                
                if first_session.data:
                    session_data = first_session.data[0]
                    instance_data = {
                        'instance_identifier': instance_id,
                        'created_at': session_data.get('session_start'),
                        'last_active': session_data.get('session_start')  # Use session_start as last_active for migrated instances
                    }
                    client.client.table('instances').insert(instance_data).execute()
                    logger.info(f"Created instance record for: {instance_id}")
        
        # Step 4: Backfill trades table
        logger.info("Step 4: Backfilling trades table...")
        trades_without_instance = client.client.table('trades').select('id, session_id').is_('instance_identifier', 'null').execute()
        
        if trades_without_instance.data:
            logger.info(f"Found {len(trades_without_instance.data)} trades missing instance_identifier")
            for trade in trades_without_instance.data:
                session_id = trade['session_id']
                instance_id = session_to_instance.get(session_id)
                if instance_id:
                    client.client.table('trades').update({
                        'instance_identifier': instance_id
                    }).eq('id', trade['id']).execute()
            logger.info(f"Updated {len(trades_without_instance.data)} trades with instance_identifier")
        else:
            logger.info("All trades have instance_identifier")
        
        # Step 5: Backfill equity table
        logger.info("Step 5: Backfilling equity table...")
        equity_without_instance = client.client.table('equity').select('id, session_id').is_('instance_identifier', 'null').execute()
        
        if equity_without_instance.data:
            logger.info(f"Found {len(equity_without_instance.data)} equity records missing instance_identifier")
            for equity in equity_without_instance.data:
                session_id = equity['session_id']
                instance_id = session_to_instance.get(session_id)
                if instance_id:
                    client.client.table('equity').update({
                        'instance_identifier': instance_id
                    }).eq('id', equity['id']).execute()
            logger.info(f"Updated {len(equity_without_instance.data)} equity records with instance_identifier")
        else:
            logger.info("All equity records have instance_identifier")
        
        # Step 6: Backfill indicators table
        logger.info("Step 6: Backfilling indicators table...")
        indicators_without_instance = client.client.table('indicators').select('id, session_id').is_('instance_identifier', 'null').execute()
        
        if indicators_without_instance.data:
            logger.info(f"Found {len(indicators_without_instance.data)} indicators missing instance_identifier")
            for indicator in indicators_without_instance.data:
                session_id = indicator['session_id']
                instance_id = session_to_instance.get(session_id)
                if instance_id:
                    client.client.table('indicators').update({
                        'instance_identifier': instance_id
                    }).eq('id', indicator['id']).execute()
            logger.info(f"Updated {len(indicators_without_instance.data)} indicators with instance_identifier")
        else:
            logger.info("All indicators have instance_identifier")
        
        # Step 7: Backfill missed_signals table
        logger.info("Step 7: Backfilling missed_signals table...")
        missed_without_instance = client.client.table('missed_signals').select('id, session_id').is_('instance_identifier', 'null').execute()
        
        if missed_without_instance.data:
            logger.info(f"Found {len(missed_without_instance.data)} missed signals missing instance_identifier")
            for missed in missed_without_instance.data:
                session_id = missed['session_id']
                instance_id = session_to_instance.get(session_id)
                if instance_id:
                    client.client.table('missed_signals').update({
                        'instance_identifier': instance_id
                    }).eq('id', missed['id']).execute()
            logger.info(f"Updated {len(missed_without_instance.data)} missed signals with instance_identifier")
        else:
            logger.info("All missed signals have instance_identifier")
        
        # Step 8: Refresh materialized views
        logger.info("Step 8: Refreshing materialized views...")
        try:
            # Note: This requires proper permissions - may need to be done manually
            client.client.rpc('refresh_materialized_view', {'view_name': 'trades_agg_mv'}).execute()
            client.client.rpc('refresh_materialized_view', {'view_name': 'starting_equity_mv'}).execute()
            client.client.rpc('refresh_materialized_view', {'view_name': 'processed_equity_mv'}).execute()
            client.client.rpc('refresh_materialized_view', {'view_name': 'metrics_mv'}).execute()
            logger.info("Materialized views refreshed successfully")
        except Exception as e:
            logger.warning(f"Failed to refresh materialized views automatically: {e}")
            logger.warning("Please refresh them manually: REFRESH MATERIALIZED VIEW trades_agg_mv; etc.")
        
        logger.info("Migration completed successfully!")
        return True
        
    except Exception as e:
        logger.error(f"Migration failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.shutdown()

def verify_migration():
    """Verify the migration was successful"""
    logger.info("Verifying migration...")
    
    try:
        client = SupabaseClient()
        if not client.connect():
            logger.error("Failed to connect to Supabase for verification")
            return False
        
        # Check for any records missing instance_identifier
        tables_to_check = ['trades', 'equity', 'indicators', 'missed_signals', 'trading_sessions']
        
        for table in tables_to_check:
            missing = client.client.table(table).select('id').is_('instance_identifier', 'null').limit(1).execute()
            if missing.data:
                logger.error(f"Table {table} still has records missing instance_identifier")
                return False
            logger.info(f"Table {table}: All records have instance_identifier")
        
        # Check instance counts
        instances = client.client.table('instances').select('instance_identifier').execute()
        sessions = client.client.table('trading_sessions').select('instance_identifier').execute()
        
        unique_session_instances = set(s['instance_identifier'] for s in sessions.data)
        instance_records = set(i['instance_identifier'] for i in instances.data)
        
        if unique_session_instances != instance_records:
            missing_instances = unique_session_instances - instance_records
            logger.error(f"Missing instance records for: {missing_instances}")
            return False
        
        logger.info(f"Verification passed! Found {len(instance_records)} instances with complete data")
        return True
        
    except Exception as e:
        logger.error(f"Verification failed: {e}")
        return False
    finally:
        client.shutdown()

if __name__ == "__main__":
    success = backfill_instance_identifier()
    if success:
        verify_success = verify_migration()
        sys.exit(0 if verify_success else 1)
    else:
        sys.exit(1)