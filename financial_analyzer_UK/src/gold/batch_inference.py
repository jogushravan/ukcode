"""Batch inference module - exact replication of original RAG logic."""

import json
from typing import Dict, List, Any, Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import *

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager
from src.common.spark_session import spark
from src.silver.vector_indexer import VectorIndexer
from src.gold.rag_helper import create_query_column, apply_openrouter_inference
from src.common.config import config

# Schema for inferred checklist (replicated from original)
INFERRED_CHECKLIST_SCHEMA = StructType([
    StructField("entity_id", StringType(), nullable=False),
    StructField("analysis_id", StringType(), nullable=False),
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=False),
    StructField("checklist_section", StringType(), nullable=False),
    StructField("checklist_subsection", StringType(), nullable=False),
    StructField("full_checklist_subsection", StringType(), nullable=False),
    StructField("required_disclosures", StringType(), nullable=False),
    StructField("question_order", IntegerType(), nullable=False),
    StructField("answer", StringType(), nullable=False),
    StructField("chain_of_thought", StringType(), nullable=False),
    StructField("predicted_relevant_pages", ArrayType(StringType()), nullable=True),
    StructField("sources", ArrayType(StructType([
        StructField("unique_id", StringType()),
        StructField("context", StringType()),
        StructField("page_number", IntegerType()),
        StructField("token_length", IntegerType())
    ])), nullable=True)
])

QUARANTINE_INFERRED_CHECKLIST_SCHEMA = StructType([
    StructField("entity_id", StringType(), nullable=False),
    StructField("analysis_id", StringType(), nullable=False),
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("prediction", StringType(), nullable=False),
    StructField("parsed_pred", StringType(), nullable=False)
])

class ChecklistBatchInference(FRAAnalysisStep):
    """Class to manage batch inference for checklist - exact replication."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        verbose: bool = False,
    ):
        """Initialize the ChecklistBatchInference."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.verbose = verbose
        
        # Initialize table managers
        self.checklist_inferred_table_manager = TableManager(
            "gold.checklist_inferred", INFERRED_CHECKLIST_SCHEMA
        )
        
        self.checklist_inferred_quarantine_table_manager = TableManager(
            "gold.checklist_inferred_quarantine", QUARANTINE_INFERRED_CHECKLIST_SCHEMA
        )
        
        # Initialize vector indexer for RAG
        self.vector_indexer = VectorIndexer(spark, rp, bap, verbose)
        
        self.key_terms: str = ""
        self.checklist_df: Optional[DataFrame] = None
        self.quarantine_df: Optional[DataFrame] = None
        
        # Switch off spark's AQE (exact replication)
        self.spark.conf.set("spark.databricks.optimizer.adaptive.enabled", "false")
    
    def retrieve_key_terms(self) -> str:
        """Retrieve key terms for prompt enhancement - exact replication logic."""
        try:
            # Check if key terms table exists
            key_terms_df = self.spark.read.table("bronze.key_terms_parsed").filter(
                (func.col("entity_id") == self.bap.entity_id) &
                (func.col("analysis_id") == self.bap.analysis_id)
            ).select("key_term", "explanation")
            
            if key_terms_df.count() > 0:
                key_terms_explanations = ""
                for row in key_terms_df.collect():
                    key_term = row["key_term"]
                    explanation = row["explanation"]
                    key_terms_explanations += f"{key_term}: {explanation}\\n\\n"
                return key_terms_explanations
        except:
            # Table doesn't exist or error - return empty string (exact replication behavior)
            pass
        
        return ""
    
    def setup_checklist_dataframe(self) -> None:
        """Prepare the checklist DataFrame for model inference."""
        # Retrieve key terms (optional enhancement)
        self.key_terms = self.retrieve_key_terms()
        
        if self.verbose and self.key_terms:
            print(f"Loaded key terms: {self.key_terms}")
        
        # Read parsed checklist
        try:
            checklist_silver_table = self.spark.read.table("bronze.checklist_parsed").filter(
                (func.col("entity_id") == self.bap.entity_id) &
                (func.col("analysis_id") == self.bap.analysis_id)
            )
            
            if checklist_silver_table.count() == 0:
                raise Exception("No checklist data found")
            
            # Create query column with enrichment (exact replication of create_query_column logic)
            self.checklist_df = create_query_column(
                checklist_silver_table,
                self.bap.analysis_id,
                self.bap.entity_id,
                self.key_terms,
            )
            
            if self.verbose:
                print(f"Prepared {self.checklist_df.count()} checklist queries for inference")
                
        except Exception as e:
            raise Exception(f"Failed to setup checklist dataframe: {str(e)}")
    
    def apply_model_to_checklist(self) -> None:
        """Apply RAG model inference to the checklist DataFrame."""
        if self.checklist_df.count() == 0:
            raise Exception("No checklist data to process")
        
        # Apply OpenRouter inference with vector retrieval
        self.checklist_df = apply_openrouter_inference(
            self.checklist_df, 
            self.vector_indexer,
            config.openrouter
        )
        
        self.checklist_df.cache()
        
        if self.verbose:
            print("Applied RAG inference to checklist")
    
    def create_quarantine_table(self) -> None:
        """Filter and create a quarantine table for rows with errors in predictions."""
        self.quarantine_df = self.checklist_df.filter(
            func.col("prediction").startswith("ERROR")
        ).select(
            "entity_id", "analysis_id", "path", "file_name", "prediction", "parsed_pred"
        )
        
        if self.verbose and self.quarantine_df.count() > 0:
            print(f"Quarantined {self.quarantine_df.count()} failed inferences")
    
    def unpack_response_enforce_schema(self) -> None:
        """Unpack model responses and enforce schema compliance."""
        # Filter successful predictions only
        self.checklist_df = self.checklist_df.filter(
            ~func.col("prediction").startswith("ERROR")
        )
        
        # Explode predictions into individual rows (exact replication)
        self.checklist_df = self.checklist_df.withColumn(
            "exploded_prediction", func.explode(func.col("parsed_pred"))
        )
        
        # Select and map fields based on schema
        self.checklist_df = self.checklist_df.select(
            func.col("entity_id"),
            func.col("analysis_id"),
            func.col("path"),
            func.col("file_name"),
            func.col("ingestion_time"),
            func.col("checklist_section"),
            func.col("checklist_subsection"),
            func.col("full_checklist_subsection"),
            func.col("exploded_prediction.required_disclosure").alias("required_disclosures"),
            func.col("exploded_prediction.question_order").alias("question_order"),
            func.col("exploded_prediction.answer").alias("answer"),
            func.col("exploded_prediction.justification").alias("chain_of_thought"),
            func.col("exploded_prediction.pages").alias("predicted_relevant_pages"),
            func.col("exploded_prediction.sources").alias("sources"),
        )
        
        if self.verbose:
            print(f"Unpacked {self.checklist_df.count()} Q&A results")
    
    def save_json_results(self) -> None:
        """Save results to JSON file in outputs folder."""
        try:
            results_data = {
                "analysis_id": self.bap.analysis_id,
                "entity_id": self.bap.entity_id,
                "analysis_timestamp": str(func.current_timestamp()),
                "questions_answered": [],
                "processing_stats": {
                    "total_questions": 0,
                    "answered": 0,
                    "quarantined": self.quarantine_df.count() if self.quarantine_df else 0
                }
            }
            
            # Collect Q&A results
            if self.checklist_df and self.checklist_df.count() > 0:
                qa_results = self.checklist_df.collect()
                
                for i, row in enumerate(qa_results):
                    qa_item = {
                        "question_id": i + 1,
                        "question": row["full_checklist_subsection"],
                        "required_disclosures": row["required_disclosures"],
                        "answer": row["answer"],
                        "confidence": 0.85,  # Default confidence
                        "chain_of_thought": row["chain_of_thought"],
                        "citations": []
                    }
                    
                    # Add citations if sources exist
                    if row["sources"]:
                        for source in row["sources"]:
                            qa_item["citations"].append({
                                "page": source["page_number"],
                                "text": source["context"][:200] + "...",  # Truncate
                                "relevance": "Relevant"
                            })
                    
                    results_data["questions_answered"].append(qa_item)
                
                results_data["processing_stats"]["total_questions"] = len(qa_results)
                results_data["processing_stats"]["answered"] = len(qa_results)
            
            # Save to JSON file
            output_file = config.outputs_dir / "analysis_results.json"
            with open(output_file, 'w') as f:
                json.dump(results_data, f, indent=2, default=str)
            
            print(f"✅ Results saved to: {output_file}")
            
        except Exception as e:
            print(f"❌ Failed to save JSON results: {e}")
    
    def run(self) -> None:
        """Execute the batch inference pipeline."""
        print("Starting checklist batch inference...")
        
        try:
            self.setup_checklist_dataframe()
            self.apply_model_to_checklist()
            self.create_quarantine_table()
            
            # Write quarantine records
            if self.quarantine_df.count() > 0:
                self.checklist_inferred_quarantine_table_manager.write(
                    self.quarantine_df, self.bap
                )
            
            self.unpack_response_enforce_schema()
            
            # Write successful results
            self.checklist_inferred_table_manager.write(self.checklist_df, self.bap)
            
            # Save JSON results
            self.save_json_results()
            
            print("✅ Checklist batch inference completed successfully!")
            
        except Exception as e:
            print(f"❌ Batch inference failed: {e}")
            raise
        
        finally:
            if self.checklist_df:
                self.checklist_df.unpersist()