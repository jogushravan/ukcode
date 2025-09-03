"""Report chunking module - exact replication of original LangChain logic."""

import warnings
from typing import List, Dict, Any, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import *
from langchain.text_splitter import RecursiveCharacterTextSplitter
from transformers import AutoTokenizer

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager, ChunkerConfig
from src.common.spark_session import spark

# Schemas replicated from original
CHUNKED_REPORTS_SCHEMA = StructType([
    StructField("analysis_id", StringType(), nullable=False),
    StructField("entity_id", StringType(), nullable=False),
    StructField("entity_name", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("period_end", StringType(), nullable=False),
    StructField("report_type", StringType(), nullable=False),
    StructField("report_version", StringType(), nullable=False),
    StructField("report_version_id", StringType(), nullable=False),
    StructField("accounting_framework", StringType(), nullable=False),
    StructField("analysis_description", StringType(), nullable=False),
    StructField("analysis_type", StringType(), nullable=False),
    StructField("page_number", IntegerType(), nullable=False),
    StructField("chunk_id", IntegerType(), nullable=False),
    StructField("chunked_text", StringType(), nullable=False),
    StructField("chunk_token_length", IntegerType(), nullable=False)
])

QUARANTINE_CHUNKED_REPORTS_SCHEMA = StructType([
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("entity_id", StringType(), nullable=False),
    StructField("analysis_id", StringType(), nullable=False),
    StructField("chunked", StringType(), nullable=False)
])

def recursive_character_chunker_udf(
    doc_parsed_content: str,
    chunk_size: int = 1000,
    chunk_overlap: int = 200,
    hf_tokenizer: Optional[str] = None
) -> Dict[str, Any]:
    """Chunk text using LangChain RecursiveCharacterTextSplitter - exact replication."""
    try:
        if hf_tokenizer:
            tokenizer = AutoTokenizer.from_pretrained(hf_tokenizer)
            text_splitter = (
                RecursiveCharacterTextSplitter().from_huggingface_tokenizer(
                    tokenizer,
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                )
            )
        else:
            text_splitter = RecursiveCharacterTextSplitter(
                chunk_size=chunk_size, 
                chunk_overlap=chunk_overlap
            )
        
        chunks = text_splitter.split_text(doc_parsed_content)
        
        if hf_tokenizer:
            chunks = [(chunk, len(tokenizer.tokenize(chunk))) for chunk in chunks]
        else:
            chunks = [(chunk, len(chunk)) for chunk in chunks]
        
        return {
            "chunked_document": [
                {
                    "chunk_id": chunk_id,
                    "chunked_text": chunk_text,
                    "chunk_token_count": chunk_length,
                }
                for chunk_id, (chunk_text, chunk_length) in enumerate(chunks)
            ],
            "chunker_status": "SUCCESS",
        }
    except Exception as error:
        warnings.warn(f"Exception {error} has been thrown during chunking")
        return {
            "chunked_document": [
                {
                    "chunk_id": 0,
                    "chunked_text": "",
                    "chunk_token_count": 0,
                }
            ],
            "chunker_status": f"ERROR: {error}",
        }

class ReportChunker(FRAAnalysisStep):
    """Class to manage chunking of parsed reports."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        chunker_config: ChunkerConfig,
        verbose: bool = False,
    ):
        """Initialize the ReportChunker."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.chunker_config = chunker_config
        self.verbose = verbose
        
        # Initialize table managers
        self.reports_chunked_table_manager = TableManager(
            "silver.reports_chunked", CHUNKED_REPORTS_SCHEMA
        )
        
        self.reports_chunked_quarantine_table_manager = TableManager(
            "silver.reports_chunked_quarantine", QUARANTINE_CHUNKED_REPORTS_SCHEMA
        )
        
        self.reports_chunked_df: Optional[DataFrame] = None
        self.reports_chunked_quarantine_df: Optional[DataFrame] = None
        
        # UDF return schema
        self.chunking_return_schema = StructType([
            StructField("chunked_document", ArrayType(
                StructType([
                    StructField("chunk_id", IntegerType()),
                    StructField("chunked_text", StringType()),
                    StructField("chunk_token_count", IntegerType())
                ])
            )),
            StructField("chunker_status", StringType())
        ])
    
    def apply_chunker(self) -> None:
        """Apply chunker to reports - exact replication of original logic."""
        # Read parsed reports
        reports_parsed_df = (
            self.spark.read.table("silver.reports_parsed")
            .filter(
                (func.col("analysis_id") == self.bap.analysis_id) &
                (func.col("entity_id") == self.bap.entity_id) &
                (func.col("main_report"))
            )
        )
        
        # Create chunker UDF with config parameters
        def chunker_udf_wrapper(content_col):
            return func.udf(
                lambda content: recursive_character_chunker_udf(
                    content,
                    self.chunker_config.chunk_size,
                    self.chunker_config.chunk_overlap,
                    self.chunker_config.hf_tokenizer
                ),
                self.chunking_return_schema
            )(content_col)
        
        # Apply chunking (exact replication)
        reports_with_chunking = reports_parsed_df.withColumn(
            "chunked", chunker_udf_wrapper(func.col("doc_parsed_content"))
        ).drop("doc_parsed_content")
        
        reports_with_chunking.cache()
        
        # Split successful chunks
        self.reports_chunked_df = (
            reports_with_chunking.filter(
                func.col("chunked.chunker_status") == "SUCCESS"
            )
            .select(
                func.col("analysis_id"),
                func.col("entity_id"), 
                func.col("entity_name"),
                func.col("file_name"),
                func.col("period_end"),
                func.col("report_type"),
                func.col("report_version"),
                func.col("report_version_id"),
                func.col("accounting_framework"),
                func.col("analysis_description"),
                func.col("analysis_type"),
                func.col("page_number"),
                func.col("chunked"),
            )
            .withColumn("chunk", func.explode(func.col("chunked.chunked_document")))
            .drop(func.col("chunked"))
            .withColumn("chunk_id", func.col("chunk.chunk_id"))
            .withColumn("chunked_text", func.col("chunk.chunked_text"))
            .withColumn("chunk_token_length", func.col("chunk.chunk_token_count"))
            .drop(func.col("chunk"))
        )
        
        # Create quarantine records
        self.reports_chunked_quarantine_df = (
            reports_with_chunking.filter(
                func.col("chunked.chunker_status") != "SUCCESS"
            )
            .select("path", "file_name", "entity_id", "analysis_id", "chunked")
        )
        
        if self.verbose:
            print("Chunked reports:")
            self.reports_chunked_df.show(truncate=False)
            if self.reports_chunked_quarantine_df.count() > 0:
                print("Quarantine records:")
                self.reports_chunked_quarantine_df.show(truncate=False)
    
    def run(self) -> None:
        """Run all the required steps for chunking."""
        print("Starting report chunking...")
        
        self.apply_chunker()
        
        # Write to tables
        self.reports_chunked_table_manager.write(self.reports_chunked_df, self.bap)
        
        if self.reports_chunked_quarantine_df.count() > 0:
            self.reports_chunked_quarantine_table_manager.write(self.reports_chunked_quarantine_df, self.bap)
            quarantine_count = self.reports_chunked_quarantine_df.count()
            raise Exception(f"The chunking failed in {quarantine_count} cases")
        
        print("Report chunking completed successfully!")