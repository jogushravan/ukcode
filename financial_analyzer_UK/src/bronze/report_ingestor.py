"""Report ingestion module - exact replication of original logic."""

import os
from pathlib import Path
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import *

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager
from src.common.spark_session import spark

# Schema for raw reports table (replicated from original)
REPORTS_RAW_SCHEMA = StructType([
    StructField("path", StringType(), nullable=False),
    StructField("modificationTime", TimestampType(), nullable=False),
    StructField("length", LongType(), nullable=False),
    StructField("content", BinaryType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("entity_id", StringType(), nullable=False),
    StructField("entity_name", StringType(), nullable=False),
    StructField("analysis_id", StringType(), nullable=False),
    StructField("analysis_type", StringType(), nullable=False),
    StructField("analysis_description", StringType(), nullable=False),
    StructField("report_type", StringType(), nullable=False),
    StructField("report_version", StringType(), nullable=False),
    StructField("report_version_id", StringType(), nullable=False),
    StructField("period_end", StringType(), nullable=False),
    StructField("accounting_framework", StringType(), nullable=False),
    StructField("main_report", BooleanType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=False)
])

class ReportIngestor(FRAAnalysisStep):
    """Class to manage ingesting reports to a delta table from PDF files."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        report_files: List[str],
        verbose: bool = False,
    ):
        """Initialize the ReportIngestor.
        
        Args:
            spark: PySpark session
            rp: Resource parameters
            bap: Base analysis parameters
            report_files: List of PDF file paths to ingest
            verbose: Whether to display debug info
        """
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.report_files = report_files
        self.verbose = verbose
        
        # Initialize table manager
        self.reports_raw_table_manager = TableManager(
            "bronze.reports_raw", REPORTS_RAW_SCHEMA
        )
        
        self.reports_raw_df: Optional[DataFrame] = None
    
    def validate_report_file_paths(self) -> None:
        """Validate that the report files exist."""
        for path in self.report_files:
            if not os.path.isfile(path):
                raise FileNotFoundError(f"File does not exist at path: {path}")
    
    def read_report_files(self) -> None:
        """Read the report files to a pyspark dataframe as binary."""
        if not self.report_files:
            raise ValueError("No report files provided")
        
        # Read binary files using PySpark (exact replication of original logic)
        self.reports_raw_df = (
            self.spark.read.format("binaryFile")
            .load(self.report_files)
            .withColumn("file_name", func.regexp_extract(func.col("path"), r"([^/\\\\]+)$", 1))
            .withColumn("entity_id", func.lit(self.bap.entity_id))
            .withColumn("entity_name", func.lit("UK_COMPANY"))  # Default for UK analyzer
            .withColumn("analysis_id", func.lit(self.bap.analysis_id))
            .withColumn("analysis_type", func.lit("checklist"))
            .withColumn("analysis_description", func.lit("Financial Report Analysis - UK"))
            .withColumn("report_type", func.lit("Annual Report"))
            .withColumn("report_version", func.lit("1.0"))
            .withColumn("report_version_id", func.lit("1"))
            .withColumn("period_end", func.lit("2023-12-31"))
            .withColumn("accounting_framework", func.lit("IFRS"))
            .withColumn("main_report", func.lit(True))
            .withColumn("ingestion_time", func.current_timestamp())
        )
        
        if self.verbose:
            print("Raw reports ingested:")
            self.reports_raw_df.show(truncate=False)
    
    def run(self) -> None:
        """Run all the required steps for the ingestion."""
        print(f"Starting report ingestion for {len(self.report_files)} files...")
        
        self.validate_report_file_paths()
        self.read_report_files()
        self.reports_raw_table_manager.write(self.reports_raw_df, self.bap)
        
        print("Report ingestion completed successfully!")
        
        if self.verbose:
            print(f"Total records ingested: {self.reports_raw_df.count()}")