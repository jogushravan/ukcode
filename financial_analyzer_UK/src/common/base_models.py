"""Base models replicated from original project."""

from abc import ABC, abstractmethod
from typing import Optional
from pathlib import Path
import logging

from pydantic import BaseModel
import pandas as pd
from typing import Dict, Any

logger = logging.getLogger(__name__)

class BaseAnalysisParameters(BaseModel):
    """Class that holds the base analysis parameters: analysis_id and entity_id."""
    
    analysis_id: str
    entity_id: str

class ChunkerConfig(BaseModel):
    """Class for chunker attributes."""
    
    chunker: str = "langchain_recursive_char"
    chunk_size: int = 1000
    chunk_overlap: int = 200
    hf_tokenizer: Optional[str] = None
    semantic_min_sentences: int = 3
    semantic_split_distance_percentile: float = 0.8
    semantic_nltk_data_path: Optional[str] = None
    semantic_hf_model_local_path: Optional[str] = None

class ResourcesParameters(BaseModel):
    """Resource configuration parameters."""
    
    entity_specific_catalog_suffix: Optional[str] = "entity_catalog"
    resource_suffix: Optional[str] = "local"
    common_catalog_suffix: Optional[str] = "common_catalog"

class FRAAnalysisStep(ABC):
    """Base class for Financial Report Analysis steps."""
    
    @abstractmethod
    def run(self) -> None:
        """Run the analysis step."""
        pass

class TableManager:
    """Manages Parquet table operations (pandas-based, exact replication logic)."""
    
    def __init__(self, table_path: str, schema: Dict[str, Any], table_pk_constraint_name: Optional[str] = None):
        self.table_name = table_path
        self.table_path = Path("data") / table_path.replace(".", "/") / "data.parquet"
        self.schema = schema
        self.table_pk_constraint_name = table_pk_constraint_name
        self.logger = logger
        
        # Ensure directory exists
        self.table_path.parent.mkdir(parents=True, exist_ok=True)
    
    def write(
        self, 
        source_df: pd.DataFrame, 
        bap: Optional[BaseAnalysisParameters] = None,
        optional_constraint: str = "",
        mode: str = "overwrite"
    ) -> None:
        """Write DataFrame to Parquet table (exact replication of original logic)."""
        
        self.validate_constraints(source_df)
        
        if mode == "overwrite":
            if bap:
                # Filter existing data if exists
                if self.table_path.exists():
                    existing_df = pd.read_parquet(self.table_path)
                    # Remove rows matching analysis_id and entity_id
                    mask = ~((existing_df['analysis_id'] == bap.analysis_id) & 
                           (existing_df['entity_id'] == bap.entity_id))
                    filtered_df = existing_df[mask]
                    # Append new data
                    result_df = pd.concat([filtered_df, source_df], ignore_index=True)
                else:
                    result_df = source_df
                
                result_df.to_parquet(self.table_path, index=False)
            else:
                source_df.to_parquet(self.table_path, index=False)
                
        elif mode == "append":
            if self.table_path.exists():
                existing_df = pd.read_parquet(self.table_path)
                result_df = pd.concat([existing_df, source_df], ignore_index=True)
                result_df.to_parquet(self.table_path, index=False)
            else:
                source_df.to_parquet(self.table_path, index=False)
        else:
            raise NotImplementedError("Mode should be either overwrite or append.")
            
        self.logger.info(f"Successfully wrote data to {self.table_name}")
    
    def validate_constraints(self, df: pd.DataFrame) -> None:
        """Validate DataFrame constraints."""
        if len(df) == 0:
            self.logger.warning(f"Writing empty DataFrame to {self.table_name}")
    
    def read(self) -> pd.DataFrame:
        """Read from Parquet table."""
        try:
            return pd.read_parquet(self.table_path)
        except:
            # If table doesn't exist, return empty DataFrame
            return pd.DataFrame()