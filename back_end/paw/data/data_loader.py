"""
Data loader for historical data files
@author: Enrico

TODO: this should be able to call from broker's historical API as well (for uncached CSVs)
"""

import pandas as pd
from pathlib import Path
from typing import Optional, Union
import zipfile

import logging
logger = logging.getLogger(__name__)

class DataLoader:
    """Loads historical data from CSV/ZIP files"""

    @staticmethod
    def load_from_zip(zip_path: Union[str, Path], csv_name: Optional[str] = None) -> pd.DataFrame:
        """Loads data from ZIP file"""
        zip_path = Path(zip_path)
        if not zip_path.exists():
            raise FileNotFoundError(f"ZIP file not found: {zip_path}")
        with zipfile.ZipFile(zip_path, 'r') as zip_file:
            # Get the first CSV in the zip as filename if none is explicitly given
            if csv_name is None:
                csv_files = [f for f in zip_file.namelist() if f.endswith('.csv')]
                if not csv_files:
                    raise ValueError("No CSV files found in ZIP")
                csv_name = csv_files[0]
            # Read CSV from ZIP
            with zip_file.open(csv_name) as csv_file:
                df = pd.read_csv(csv_file)
        return DataLoader._process_dataframe(df)
    
    @staticmethod
    def load_from_csv(csv_path: Union[str, Path]) -> pd.DataFrame:
        """Loads data from CSV file"""
        csv_path = Path(csv_path)
        if not csv_path.exists():
            raise FileNotFoundError(f"CSV file not found: {csv_path}")
        df = pd.read_csv(csv_path)
        return DataLoader._process_dataframe(df)
    
    @staticmethod
    def _process_dataframe(df : pd.DataFrame) -> pd.DataFrame:
        """
        Processes raw dataframe to standard format.
        Does not support futures yet
        
        Expected input columns: timestamp, open, high, low, close, volume
        Output columns match MarketEvent fields
        """
        # Standardize column names
        df.columns = df.columns.str.lower()
        # Check required columns
        required_cols = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
        missing_cols = [col for col in required_cols if col not in df.columns]
        if missing_cols:
            raise ValueError(f"Missing required columns: {missing_cols}")
        # Convert timestamp to datetime
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        # Set timestamp as index
        df.set_index('timestamp', inplace=True)
        # Sort by timestamp
        df.sort_index(inplace=True)
        # Rename columns to match MarketEvent fields
        df.rename(columns={
            'open': 'px_open',
            'high': 'px_high',
            'low': 'px_low',
            'close': 'px_last',
            'volume': 'px_volume'
        }, inplace=True)
        # Convert numeric columns
        numeric_cols = ['px_open', 'px_high', 'px_low', 'px_last', 'px_volume']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        # For historical data, approximate bid/ask from last price
        # Using a small spread (0.01 for QQQ is reasonable)
        spread_pct = 0.0001 # 0.01% spread
        df['bid'] = df['px_last'] * (1 - spread_pct)
        df['ask'] = df['px_last'] * (1 + spread_pct)
        df['bid_size'] = 100  # Default size
        df['ask_size'] = 100  # Default size
        # Remove any rows with NaN values
        df.dropna(inplace=True)
        logger.info(f"Loaded data: {len(df)} rows from {df.index[0]} to {df.index[-1]}")    
        return df
    
    @staticmethod
    def filter_market_hours(df: pd.DataFrame, start_time: str = "09:30", end_time: str="16:00") -> pd.DataFrame:
        """Filter data to market hours only."""
        return df.between_time(start_time, end_time)
    
    @staticmethod
    def to_market_events(df: pd.DataFrame, symbol: str) -> list:
        """Converts DataFrame rows to MarketEvent objects."""
        from ..core.events import MarketEvent, EventPriority
        from decimal import Decimal
        events = []
        for timestamp, row in df.iterrows():
            try:
                event = MarketEvent(
                    symbol=symbol,
                    source_ts = timestamp,
                    px_last= Decimal(str(row['px_last'])),
                    px_volume=Decimal(str(row['px_volume'])),
                    bid=Decimal(str(row['bid'])),
                    ask=Decimal(str(row['ask'])),
                    bid_size=Decimal(str(row['bid_size'])),
                    ask_size=Decimal((row['ask_size'])),
                    px_open=Decimal(str(row['px_open'])),
                    px_close=Decimal(str(row['px_last'])),
                    px_high= Decimal(str(row['px_high'])),
                    px_low= Decimal(str(row['px_low']))
                )
                events.append(event)
            except (ValueError, TypeError) as e:
                logger.warning(f"Skipping row at {timestamp} for {symbol}: {e}")
                continue
        return events