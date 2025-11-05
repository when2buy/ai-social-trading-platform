import psycopg2
from dotenv import load_dotenv
import os

load_dotenv()

USER = os.getenv("SUPABASE_DB_USER")
PASSWORD = os.getenv("SUPABASE_DB_PASSWORD")
HOST = os.getenv("SUPABASE_DB_HOST")
PORT = os.getenv("SUPABASE_DB_PORT")
DBNAME = os.getenv("SUPABASE_DB_NAME")

try:
    conn = psycopg2.connect(
        user=USER,
        password=PASSWORD,
        host=HOST,
        port=PORT,
        dbname=DBNAME,
        sslmode='require'
    )
    print("Connection successful!")
    # Create a cursor to execute SQL queries
    cursor = conn.cursor()
    # Example query
    cursor.execute("SELECT NOW();")
    result = cursor.fetchone()
    print("Current Time:", result)
    # Test if LISTEN/NOTIFY works
    try:
        conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
        cursor.execute("LISTEN test_channel;")
        print("LISTEN command successful")
        # Send test notification
        cursor.execute("NOTIFY test_channel, 'Hello from Python!';")
        print("NOTIFY sent")
        # Check for notification
        import select
        if select.select([conn], [], [], 2) == ([], [], []):
            print("No notification received (timeout)")
        else:
            conn.poll()
            while conn.notifies:
                notify = conn.notifies.pop(0)
                print(f"Received: {notify.channel} - {notify.payload}")
    except Exception as e:
        print(f"LISTEN/NOTIFY error: {e}")
    cursor.close()
    conn.close()
except Exception as e:
    print(f"Failed to connect: {e}")