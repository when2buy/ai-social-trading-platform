"""
Email alerting system for PAW system errors
@author: Enrico
"""

import smtplib
import logging
import os
import time
import socket
import datetime as dt
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, List, Optional, Set
from collections import defaultdict

logger = logging.getLogger(__name__)

class EmailAlerter:
    
    def __init__(self, config: Dict):
        self.config = config
        self.alerts_config = config.get('alerts', {})        
        # Email settings from config and environment
        self.enabled = self.alerts_config.get('email_enabled', False)
        self.smtp_host = self.alerts_config.get('smtp_host', 'smtp.gmail.com')
        self.smtp_port = self.alerts_config.get('smtp_port', 587)
        # Email credentials from environment variables
        self.smtp_user = os.getenv('SMTP_USER')
        self.smtp_pass = os.getenv('SMTP_PASS')
        self.alert_email = os.getenv('ALERT_EMAIL')
        # Rate limiting settings
        self.rate_limit_minutes = self.alerts_config.get('rate_limit_minutes', 15)
        self.max_alerts_per_hour = self.alerts_config.get('max_alerts_per_hour', 10)
        # Error criteria
        self.email_error_levels = set(self.alerts_config.get('email_error_levels', ['CRITICAL', 'ERROR']))
        self.critical_error_types = set(self.alerts_config.get('critical_error_types', [
            'BrokerConnectionError', 'CriticalError', 'ValueError', 'TypeError', 'MemoryError', 'SystemExit'
        ]))
        # Rate limiting tracking
        self._last_alert_times: Dict[str, float] = {}  # error_type -> last_sent_time
        self._hourly_alert_count = 0
        self._hourly_reset_time = time.time() + 3600
        # Validate configuration
        self._validate_config()
        
    def _validate_config(self):
        """Validates email configuration"""
        if not self.enabled:
            logger.info("Email alerts are disabled")
            return
        missing_vars = []
        if not self.smtp_user:
            missing_vars.append('SMTP_USER')
        if not self.smtp_pass:
            missing_vars.append('SMTP_PASS')
        if not self.alert_email:
            missing_vars.append('ALERT_EMAIL')
        if missing_vars:
            logger.warning(f"Email alerts disabled - missing environment variables: {', '.join(missing_vars)}")
            self.enabled = False
            return
        logger.info(f"Email alerts enabled - will send to {self.alert_email}")
        
    def should_send_alert(self, error_type: str, error_level: str) -> bool:
        """Determines if an alert should be sent based on rate limiting and criteria"""
        if not self.enabled:
            return False
        # Check if error level/type qualifies for email
        if error_level not in self.email_error_levels and error_type not in self.critical_error_types:
            return False
        current_time = time.time()
        # Reset hourly counter if needed
        if current_time > self._hourly_reset_time:
            self._hourly_alert_count = 0
            self._hourly_reset_time = current_time + 3600
        # Check hourly limit
        if self._hourly_alert_count >= self.max_alerts_per_hour:
            logger.warning(f"Email alert rate limit exceeded: {self._hourly_alert_count}/hour")
            return False
        # Check per-error-type rate limiting
        rate_limit_key = f"{error_type}:{error_level}"
        last_alert_time = self._last_alert_times.get(rate_limit_key, 0)
        time_since_last = current_time - last_alert_time
        if time_since_last < (self.rate_limit_minutes * 60):
            logger.debug(f"Skipping duplicate alert for {rate_limit_key} - sent {time_since_last/60:.1f} minutes ago")
            return False
        return True
        
    def send_alert(self, session_id: str, error_data: Dict, instance_identifier: str = "unknown"):
        """Sends email alert for critical error"""
        try:
            error_type = error_data.get('error_type', 'Unknown')
            error_level = error_data.get('error_level', 'ERROR')
            if not self.should_send_alert(error_type, error_level):
                return False
            # Update rate limiting tracking
            current_time = time.time()
            rate_limit_key = f"{error_type}:{error_level}"
            self._last_alert_times[rate_limit_key] = current_time
            self._hourly_alert_count += 1
            # Create email content
            subject = f"PAW Engine Alert: {error_type} on {instance_identifier}"
            body = self._create_email_body(session_id, error_data, instance_identifier)
            # Send email
            self._send_email(subject, body)
            logger.info(f"Email alert sent for {error_type} ({self._hourly_alert_count}/{self.max_alerts_per_hour} this hour)")
            return True
        except Exception as e:
            logger.error(f"Failed to send email alert: {e}", exc_info=True)
            return False
            
    def _create_email_body(self, session_id: str, error_data: Dict, instance_identifier: str) -> str:
        """Creates formatted email body for error alert"""
        timestamp = error_data.get('timestamp', dt.datetime.now(dt.timezone.utc).isoformat())
        error_type = error_data.get('error_type', 'Unknown')
        error_level = error_data.get('error_level', 'ERROR')
        error_message = error_data.get('error_message', 'No message provided')
        strategy_id = error_data.get('strategy_id', 'N/A')
        symbol = error_data.get('symbol', 'N/A')
        function_name = error_data.get('function_name', 'N/A')
        module_name = error_data.get('module_name', 'N/A')
        server_hostname = error_data.get('server_hostname', socket.gethostname())
        # Format exception traceback if available
        traceback = error_data.get('exception_traceback', '')
        if traceback:
            traceback = f"\n\nFull Traceback:\n{traceback}"
        body = f"""
PAW Engine Critical Alert

{error_level}: {error_type}

SYSTEM INFO:
├─ Instance: {instance_identifier}
├─ Session: {session_id}
├─ Server: {server_hostname}
├─ Timestamp: {timestamp}

ERROR DETAILS:
├─ Message: {error_message}
├─ Function: {function_name}
├─ Module: {module_name}
├─ Strategy: {strategy_id}
├─ Symbol: {symbol}

CONTEXT:
├─ Memory Usage: {error_data.get('memory_usage_mb', 'N/A')} MB
├─ CPU Usage: {error_data.get('cpu_usage_percent', 'N/A')}%
{traceback}

This alert was sent because the error level ({error_level}) or type ({error_type}) matches your critical alert criteria.

Rate limiting: Max {self.max_alerts_per_hour}/hour, {self.rate_limit_minutes} min per error type.
Current hour: {self._hourly_alert_count}/{self.max_alerts_per_hour} alerts sent.

This was automatically generated by the PAW Engine Monitoring System
"""
        return body.strip()
        
    def _send_email(self, subject: str, body: str):
        """Sends the actual email via SMTP"""
        try:
            # Create message
            msg = MIMEMultipart()
            msg['From'] = self.smtp_user
            msg['To'] = self.alert_email
            msg['Subject'] = subject
            msg.attach(MIMEText(body, 'plain'))
            # Send via SMTP
            with smtplib.SMTP(self.smtp_host, self.smtp_port) as server:
                server.starttls()
                server.login(self.smtp_user, self.smtp_pass)
                server.send_message(msg)
            logger.info(f"Email sent successfully to {self.alert_email}")
        except Exception as e:
            logger.error(f"SMTP error sending email: {e}")
            raise
            
    def get_alert_stats(self) -> Dict:
        """Returns current alert statistics"""
        return {
            'enabled': self.enabled,
            'hourly_count': self._hourly_alert_count,
            'hourly_limit': self.max_alerts_per_hour,
            'rate_limit_minutes': self.rate_limit_minutes,
            'recent_alerts': len(self._last_alert_times)
        }
        
    def test_email_connection(self) -> bool:
        """Tests email connection and sends a test message"""
        if not self.enabled:
            logger.warning("Email alerts are disabled - cannot test connection")
            return False
        try:
            subject = "PAW Engine Email Test"
            body = f"""
This is a test email from PAW Engine to verify email alerting is working.

Configuration:
- SMTP Server: {self.smtp_host}:{self.smtp_port}
- From: {self.smtp_user}
- To: {self.alert_email}
- Time: {dt.datetime.now()}

If you received this email, critical error alerts are properly configured.
"""
            self._send_email(subject, body)
            logger.info("Test email sent successfully")
            return True
        except Exception as e:
            logger.error(f"Email test failed: {e}")
            return False