"""Report parsing module - exact replication of original PyPDF logic."""

import io
import warnings
from typing import List, Dict, Any, Optional

import pandas as pd
import numpy as np
from PyPDF2 import PdfReader

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager
from src.common.spark_session import spark

# Schemas replicated from original (pandas compatible)
PARSED_REPORTS_SCHEMA = {
    "path": str,
    "file_name": str,
    "entity_id": str,
    "entity_name": str,
    "analysis_id": str,
    "analysis_type": str,
    "analysis_description": str,
    "report_type": str,
    "report_version": str,
    "report_version_id": str,
    "period_end": str,
    "accounting_framework": str,
    "main_report": bool,
    "ingestion_time": "datetime64[ns]",
    "page_number": int,
    "doc_parsed_content": str
}

QUARANTINE_PARSED_REPORTS_SCHEMA = {
    "path": str,
    "file_name": str,
    "entity_id": str,
    "analysis_id": str,
    "doc_parsed_content": str
}

def pypdf_parser_udf(raw_doc_contents_bytes: bytes) -> Dict[str, Any]:
    """Parse PDF bytes using PyPDF - exact replication of original logic."""
    try:
        pdf = io.BytesIO(raw_doc_contents_bytes)
        reader = PdfReader(pdf)
        
        parsed_content = [
            {
                "page_number": i + 1,  # Using 1-based indexing for page numbers
                "page_parsed_content": page_content.extract_text(),
            }
            for i, page_content in enumerate(reader.pages)
        ]
        
        return {
            "doc_parsed_content": parsed_content,
            "parser_status": "SUCCESS",
        }
    except Exception as error:
        warnings.warn(f"Exception {error} has been thrown during parsing")
        return {
            "doc_parsed_content": [{"page_number": 0, "page_parsed_content": ""}],
            "parser_status": f"ERROR: {error}",
        }

class ReportParser(FRAAnalysisStep):
    """Class to manage parsing the raw reports to silver table."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        verbose: bool = False,
    ):
        """Initialize the ReportParser."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.verbose = verbose
        
        # Switch off adaptive query execution (exact replication)
        self.spark.conf.set("spark.sql.adaptive.enabled", "false")
        
        # Initialize table managers
        self.reports_parsed_table_manager = TableManager(
            "silver.reports_parsed", PARSED_REPORTS_SCHEMA
        )
        
        self.parsed_quarantine_table_manager = TableManager(
            "silver.reports_parsed_quarantine", QUARANTINE_PARSED_REPORTS_SCHEMA
        )
        
        self.reports_parsed_df: Optional[DataFrame] = None
        self.reports_parsed_quarantine_df: Optional[DataFrame] = None
        
        # UDF return schema
        self.parsing_return_schema = StructType([
            StructField("doc_parsed_content", ArrayType(
                StructType([
                    StructField("page_number", IntegerType()),
                    StructField("page_parsed_content", StringType())
                ])
            )),
            StructField("parser_status", StringType())
        ])
    
    def apply_parser(self) -> None:
        """Apply PyPDF parser to reports."""
        # Read raw reports
        reports_raw_df = self.spark.read.table("bronze.reports_raw").filter(
            (func.col("analysis_id") == self.bap.analysis_id) &
            (func.col("entity_id") == self.bap.entity_id) &
            (func.col("main_report"))
        )
        
        # Create UDF for parsing
        parser_udf = func.udf(pypdf_parser_udf, self.parsing_return_schema)
        
        # Apply parser UDF (exact replication of original logic)
        reports_with_parsing = (
            reports_raw_df.withColumn("parsing", parser_udf("content"))
            .drop("modificationTime", "length", "content")
        )
        reports_with_parsing.cache()
        
        # Split successful and failed parsing
        self.reports_parsed_df = (
            reports_with_parsing.filter(
                func.col("parsing.parser_status") == "SUCCESS"
            )
            .withColumn(
                "doc_parsed_exploded", func.explode("parsing.doc_parsed_content")
            )
            .drop("parsing")
            .withColumn(
                "doc_parsed_content",
                func.col("doc_parsed_exploded.page_parsed_content"),
            )
            .withColumn("page_number", func.col("doc_parsed_exploded.page_number"))
            .drop("doc_parsed_exploded")
        )
        
        # Create quarantine records
        self.reports_parsed_quarantine_df = (
            reports_with_parsing.filter(
                func.col("parsing.parser_status") != "SUCCESS"
            )
            .withColumn("doc_parsed_content", func.col("parsing.doc_parsed_content"))
            .select("path", "file_name", "entity_id", "analysis_id", "doc_parsed_content")
        )
        
        if self.verbose:
            print("Parsed reports:")
            self.reports_parsed_df.show(truncate=False)
            if self.reports_parsed_quarantine_df.count() > 0:
                print("Quarantine records:")
                self.reports_parsed_quarantine_df.show(truncate=False)
    
    def run(self) -> None:
        """Run all the required steps for the parsing."""
        print("Starting report parsing...")
        
        self.apply_parser()
        
        # Write to tables
        self.reports_parsed_table_manager.write(self.reports_parsed_df, self.bap)
        
        if self.reports_parsed_quarantine_df.count() > 0:
            self.parsed_quarantine_table_manager.write(self.reports_parsed_quarantine_df, self.bap)
            quarantine_count = self.reports_parsed_quarantine_df.count()
            raise Exception(f"The parsing failed for {quarantine_count} documents")
        
        print("Report parsing completed successfully!")