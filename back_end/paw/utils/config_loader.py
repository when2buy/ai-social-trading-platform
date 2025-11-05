"""
Configuration loader for PAW engine
@author: Enrico
"""

import yaml
from pathlib import Path
from typing import Dict, Any

def load_config(config_path : Path) -> Dict[str, Any]:
    """Loads YAML configuration file"""
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
    return config or {}