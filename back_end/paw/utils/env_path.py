"""
Environment paths for PAW engine
@author: Enrico
"""

from pathlib import Path
import os

# Project root
PROJECT_ROOT = Path(__file__).parent.parent.parent

# Config paths
CONFIG_PATH = PROJECT_ROOT / "config"

# State path
STATE_PATH = PROJECT_ROOT / "state"

# Log paths
LOG_PATH = PROJECT_ROOT / "logs"
ORDERS_LOG_PATH = LOG_PATH / "orders"
TRADES_LOG_PATH = LOG_PATH / "trades"
ERRORS_LOG_PATH = LOG_PATH / "errors"
ENGINE_LOG_PATH = LOG_PATH / "engine"
RESULTS_LOG_PATH = LOG_PATH / "results"
INDICATORS_LOG_PATH = LOG_PATH / "indicators"
EVENTS_LOG_PATH = LOG_PATH / "events"

# Custom log file naming function
def log_namer(default_name):
    """Converts paw_engine.log.2025-07-17 to paw_engine_2025-07-17.log"""
    base_parts = default_name.split('.')
    name, ext, date = base_parts[0], base_parts[1], base_parts[2]
    dir_path = os.path.dirname(default_name)
    new_name = os.path.join(dir_path, f"{name}_{date}.{ext}")
    return new_name