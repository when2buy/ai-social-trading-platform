"""
Custom logging handler that sends ERROR and CRITICAL logs to Supabase
@author: Enrico  
"""

import logging
import traceback
import datetime as dt
import socket
import psutil
from typing import Optional
from .alerts import EmailAlerter

class SupabaseLogHandler(logging.Handler):
    """Custom logging handler that sends ERROR and CRITICAL level logs to Supabase"""
    
    def __init__(self, supabase_client=None, session_id: Optional[str] = None):
        super().__init__(level=logging.ERROR)  # Only handle ERROR and CRITICAL
        self.supabase_client = supabase_client
        self.session_id = session_id
        self.email_alerter: Optional[EmailAlerter] = None
        self.instance_identifier = "unknown"
        
    def set_session(self, supabase_client, session_id: str):
        """Set the Supabase client and session ID after they're available"""
        self.supabase_client = supabase_client
        self.session_id = session_id
        # Initialize email alerter if we have a config
        if hasattr(supabase_client, 'config'):
            self.email_alerter = EmailAlerter(supabase_client.config)
            # Get instance identifier from config
            engine_config = supabase_client.config.get('engine', {})
            self.instance_identifier = engine_config.get('instance_identifier', 'unknown')
        
    def emit(self, record: logging.LogRecord):
        """Send error logs to Supabase"""
        try:
            # Only process if we have a client and session
            if not self.supabase_client or not self.session_id:
                return
            # Only log ERROR and CRITICAL levels
            if record.levelno < logging.ERROR:
                return
            # Extract error information
            error_data = {
                'timestamp': dt.datetime.now(dt.timezone.utc).isoformat(),
                'error_level': record.levelname,
                'error_type': getattr(record, 'exc_info', [None])[0].__name__ if record.exc_info and record.exc_info[0] else 'LogError',
                'error_message': record.getMessage(),
                'function_name': record.funcName,
                'module_name': record.module,
                'filename': record.filename,            # Promoted from metadata
                'line_number': record.lineno,           # Promoted from metadata
                'logger_name': record.name,             # Promoted from metadata
                'server_hostname': socket.gethostname(),
                'memory_usage_mb': int(psutil.virtual_memory().used / (1024 * 1024)),
                'cpu_usage_percent': psutil.cpu_percent(),
                'metadata': {
                    'thread_name': record.threadName,
                    'process_id': record.process
                }
            }
            # Add exception traceback if available
            if record.exc_info:
                error_data['exception_traceback'] = ''.join(traceback.format_exception(*record.exc_info))
            # Send to Supabase (non-blocking)
            self.supabase_client.log_error(self.session_id, error_data)
            # Send email alert if configured and criteria are met
            if self.email_alerter:
                try:
                    self.email_alerter.send_alert(
                        self.session_id, 
                        error_data, 
                        self.instance_identifier
                    )
                except Exception as email_error:
                    # Don't let email failures crash the logging
                    import sys
                    print(f"Failed to send email alert: {email_error}", file=sys.stderr)
        except Exception as e:
            # Don't let logging errors crash the application
            # Use a fallback to stderr
            import sys
            print(f"SupabaseLogHandler failed to log error: {e}", file=sys.stderr)
            
    def close(self):
        """Clean up the handler"""
        super().close()