"""Checklist ingestion module - exact replication of original logic."""

import os
import pandas as pd
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import *

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager
from src.common.spark_session import spark

# Schema for checklist raw table (replicated from original)
RAW_CHECKLIST_SCHEMA = StructType([
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("entity_id", StringType(), nullable=False),
    StructField("analysis_id", StringType(), nullable=False),
    StructField("raw_checklist", StringType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=False)
])

# Schema for quarantine table
RAW_CHECKLIST_QUARANTINE_SCHEMA = StructType([
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("ingestion_status", StringType(), nullable=False)
])

def excel_checklist_to_json(file_path: str) -> Dict[str, str]:
    """Read Excel checklist and convert to JSON - exact replication of original logic."""
    try:
        # Remove 'dbfs:' prefix if present (original compatibility)
        clean_path = file_path.lstrip("dbfs:")
        
        sheet_names = pd.ExcelFile(clean_path).sheet_names
        
        if "Snapshot Details" in sheet_names:
            # US format checklist
            dataframe = pd.read_excel(clean_path, sheet_name="Snapshot Details", header=2)
            expected_columns = [
                "Section title",
                "Question Title", 
                "Question Type",
                "Question Text",
                "Sub-section title",
            ]
        else:
            # Custom format checklist
            dataframe = pd.read_excel(clean_path, sheet_name=sheet_names[0], header=0)
            expected_columns = [
                "Checklist Section",
                "Question ID / Title",
                "Checklist Question",
            ]
        
        # Clean column names
        dataframe.columns = dataframe.columns.str.strip()
        
        # Validate required columns exist
        for column in expected_columns:
            if column not in dataframe.columns:
                raise ValueError(f"Expected dataframe to contain column '{column}'")
        
        return {"json_checklist": dataframe.to_json(), "ingestion_status": "SUCCESS"}
    
    except Exception as error:
        return {"json_checklist": "Failed", "ingestion_status": f"ERROR - {error}"}

def csv_checklist_to_json(file_path: str) -> Dict[str, str]:
    """Read CSV checklist and convert to JSON - exact replication of original logic."""
    encodings = ["windows-1250", "windows-1252", "utf-16-le", "utf-16-be", "utf-16", "utf-8"]
    required_columns = ["Name", "Answer", "Title", "Body"]
    exceptions = []
    
    for encoding in encodings:
        try:
            clean_path = file_path.lstrip("dbfs:")
            dataframe = pd.read_csv(clean_path, encoding=encoding)
            
            # Check required columns
            missing_columns = [col for col in required_columns if col not in dataframe.columns]
            if missing_columns:
                missing_columns_str = ", ".join(missing_columns)
                raise ValueError(f"Missing required columns: {missing_columns_str}")
            
            # Check for required content
            if not dataframe["Title"].str.contains("End Tailoring", case=False).any():
                raise ValueError("Missing 'End Tailoring' in the 'Title' column.")
            
            if not dataframe["Title"].str.contains("End of Checklist", case=False).any():
                raise ValueError("Missing 'End of Checklist' in the 'Title' column.")
            
            return {"json_checklist": dataframe.to_json(), "ingestion_status": "SUCCESS"}
            
        except Exception as err:
            exceptions.append(str(err))
            continue
    
    return {
        "json_checklist": "Failed",
        "ingestion_status": f"ERROR - Checklist ingestion failed: {exceptions}"
    }

class ChecklistIngestor(FRAAnalysisStep):
    """Class to manage ingesting checklists to a delta table."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        checklist_files: List[str],
        verbose: bool = False,
    ):
        """Initialize the ChecklistIngestor."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.checklist_files = checklist_files
        self.verbose = verbose
        
        # Initialize table managers
        self.checklist_raw_table_manager = TableManager(
            "bronze.checklist_raw", RAW_CHECKLIST_SCHEMA
        )
        
        self.checklist_quarantine_table_manager = TableManager(
            "bronze.checklist_quarantine", RAW_CHECKLIST_QUARANTINE_SCHEMA
        )
        
        self.bronze_checklist_df: Optional[DataFrame] = None
        self.checklist_quarantine_df: Optional[DataFrame] = None
        
        # UDF return schema
        self.udf_return_value = StructType([
            StructField("json_checklist", StringType()),
            StructField("ingestion_status", StringType()),
        ])
    
    def validate_checklist_file_paths(self) -> None:
        """Validate that the checklist files exist."""
        for path in self.checklist_files:
            if not os.path.isfile(path):
                raise FileNotFoundError(f"File does not exist at path: {path}")
    
    def process_checklist_files(self) -> None:
        """Process checklist files based on file type."""
        all_results = []
        
        for file_path in self.checklist_files:
            file_ext = Path(file_path).suffix.lower()
            file_name = Path(file_path).name
            
            if file_ext in ['.xlsx', '.xls']:
                result = excel_checklist_to_json(file_path)
            elif file_ext == '.csv':
                result = csv_checklist_to_json(file_path)
            else:
                result = {"json_checklist": "Failed", "ingestion_status": f"ERROR - Unsupported file type: {file_ext}"}
            
            all_results.append({
                "path": file_path,
                "file_name": file_name,
                "entity_id": self.bap.entity_id,
                "analysis_id": self.bap.analysis_id,
                "raw_checklist": result["json_checklist"],
                "ingestion_status": result["ingestion_status"],
                "ingestion_time": None  # Will be set by Spark
            })
        
        # Create DataFrame from results
        results_df = self.spark.createDataFrame(all_results)
        results_df = results_df.withColumn("ingestion_time", func.current_timestamp())
        
        # Split successful and failed records
        self.bronze_checklist_df = results_df.filter(func.col("ingestion_status") == "SUCCESS").drop("ingestion_status")
        self.checklist_quarantine_df = results_df.filter(func.col("ingestion_status") != "SUCCESS")
        
        if self.verbose:
            print("Processed checklists:")
            self.bronze_checklist_df.show(truncate=False)
            if self.checklist_quarantine_df.count() > 0:
                print("Quarantine records:")
                self.checklist_quarantine_df.show(truncate=False)
    
    def run(self) -> None:
        """Run all the required steps for the checklist ingestion."""
        print(f"Starting checklist ingestion for {len(self.checklist_files)} files...")
        
        self.validate_checklist_file_paths()
        self.process_checklist_files()
        
        # Write to tables
        if self.bronze_checklist_df.count() > 0:
            self.checklist_raw_table_manager.write(self.bronze_checklist_df, self.bap)
        
        if self.checklist_quarantine_df.count() > 0:
            self.checklist_quarantine_table_manager.write(self.checklist_quarantine_df, self.bap)
            quarantine_count = self.checklist_quarantine_df.count()
            raise Exception(f"Checklist ingestion failed for {quarantine_count} files")
        
        print("Checklist ingestion completed successfully!")