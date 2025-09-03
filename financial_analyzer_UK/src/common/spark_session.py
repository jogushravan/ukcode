"""Pandas-based processing to eliminate Java dependency."""

import pandas as pd
import numpy as np
from pathlib import Path
from typing import Dict, Any, Optional, List
import json
from datetime import datetime

class PandasProcessor:
    """Pandas-based processor that mimics Spark DataFrame operations."""
    
    def __init__(self):
        self.app_name = "FinancialAnalyzerUK"
        print(f"✅ Initialized {self.app_name} with pandas backend (no Java required)")
    
    def read_parquet(self, path: str) -> pd.DataFrame:
        """Read parquet file using pandas."""
        return pd.read_parquet(path)
    
    def read_json(self, path: str) -> pd.DataFrame:
        """Read JSON file using pandas."""
        return pd.read_json(path, lines=True)
    
    def save_parquet(self, df: pd.DataFrame, path: str):
        """Save DataFrame as parquet."""
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)
    
    def save_json(self, df: pd.DataFrame, path: str):
        """Save DataFrame as JSON."""
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        df.to_json(path, orient='records', lines=True)

# Global processor instance (replaces Spark session)
spark = PandasProcessor()