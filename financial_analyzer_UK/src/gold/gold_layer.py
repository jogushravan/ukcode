"""Gold layer processing - exact replication of original business tables logic."""

from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import *
from pyspark.sql.window import Window

from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters, TableManager
from src.common.spark_session import spark

# PBI Schemas (replicated from original)
PBI_ANALYSIS_DETAILS_SCHEMA = StructType([
    StructField("analysis_id", StringType(), nullable=False),
    StructField("analysis_type", StringType(), nullable=False),
    StructField("analysis_description", StringType(), nullable=False),
    StructField("entity_id", StringType(), nullable=False),
    StructField("legal_entity_name", StringType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=False),
    StructField("path", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),
    StructField("is_main_report", BooleanType(), nullable=False),
    StructField("report_type", StringType(), nullable=False),
    StructField("report_version", StringType(), nullable=False),
    StructField("period_end", StringType(), nullable=False),
    StructField("accounting_framework", StringType(), nullable=False),
    StructField("report_key", StringType(), nullable=False),
    StructField("checklist_name", StringType(), nullable=True),
    StructField("checklist_title", StringType(), nullable=True),
    StructField("analysis_key", StringType(), nullable=False)
])

PBI_DISCLOSURE_QUESTIONS_SCHEMA = StructType([
    StructField("analysis_key", StringType(), nullable=False),
    StructField("checklist_section_id", IntegerType(), nullable=False),
    StructField("checklist_section", StringType(), nullable=False),
    StructField("checklist_subsection", StringType(), nullable=False),
    StructField("question_order", IntegerType(), nullable=False),
    StructField("question_id", LongType(), nullable=False),
    StructField("question_details", StringType(), nullable=False),
    StructField("question", StringType(), nullable=False),
    StructField("ai_response", StringType(), nullable=False),
    StructField("ai_chain_of_thought", StringType(), nullable=False),
    StructField("ai_confidence", StringType(), nullable=False),
    StructField("ai_response_order", IntegerType(), nullable=True)
])

PBI_DISCLOSURE_CITATIONS_SCHEMA = StructType([
    StructField("citation_key", StringType(), nullable=False),
    StructField("page_number", IntegerType(), nullable=False),
    StructField("question_id", LongType(), nullable=False),
    StructField("citation_id", StringType(), nullable=False),
    StructField("citation", StringType(), nullable=False),
    StructField("citation_relevance_categories", StringType(), nullable=False)
])

class GoldLayer(FRAAnalysisStep):
    """Class to manage saving tables to the gold layer - exact replication."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        analysis_type: str = "checklist",
    ):
        """Initialize the GoldLayer."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.analysis_type = analysis_type
        
        # Initialize table managers
        self.pbi_analysis_details_table_manager = TableManager(
            "gold.pbi_analysis_details", PBI_ANALYSIS_DETAILS_SCHEMA
        )
        
        self.pbi_disclosure_questions_table_manager = TableManager(
            "gold.pbi_disclosure_questions", PBI_DISCLOSURE_QUESTIONS_SCHEMA
        )
        
        self.pbi_disclosure_citations_table_manager = TableManager(
            "gold.pbi_disclosure_citations", PBI_DISCLOSURE_CITATIONS_SCHEMA
        )
        
        # DataFrames for processing
        self.bronze_df: Optional[DataFrame] = None
        self.checklist_bronze_df: Optional[DataFrame] = None
        self.checklist_silver_df: Optional[DataFrame] = None
        self.checklist_gold_df: Optional[DataFrame] = None
        
        self.analysis_details_df: Optional[DataFrame] = None
        self.disclosure_questions_df: Optional[DataFrame] = None
        self.disclosure_citations_df: Optional[DataFrame] = None
    
    def analysis_type_read_tables(self) -> None:
        """Read in specific tables based on the analysis type - exact replication."""
        self.bronze_df = self.spark.read.table("bronze.reports_raw")
        
        if self.analysis_type in ["checklist_semantic", "checklist"]:
            self.checklist_bronze_df = self.spark.read.table("bronze.checklist_raw")
            
            self.checklist_silver_df = self.spark.read.table(
                "bronze.checklist_parsed"
            ).dropDuplicates(
                subset=[
                    "entity_id",
                    "analysis_id",
                    "checklist_section",
                    "checklist_subsection", 
                    "full_checklist_subsection",
                    "required_disclosures",
                    "file_name",
                ]
            )
            
            checklist_inferred = self.spark.read.table("gold.checklist_inferred")
            
            self.checklist_gold_df = (
                checklist_inferred.join(
                    self.checklist_silver_df.select(
                        "entity_id",
                        "analysis_id",
                        "file_name",
                        "required_disclosures",
                        "checklist_title",
                        "question_order",
                    ),
                    on=[
                        "entity_id",
                        "analysis_id", 
                        "file_name",
                        "required_disclosures",
                    ],
                    how="inner",
                )
                .withColumn(
                    "question_id",
                    func.row_number()
                    .over(
                        Window.orderBy(
                            "checklist_title", "analysis_id", "question_order"
                        )
                    )
                    .cast("BIGINT"),
                )
                .drop("checklist_title")
            )
    
    def create_analysis_details_table(self) -> None:
        """Create analysis_details table - exact replication."""
        self.analysis_details_df = self.bronze_df.select(
            "analysis_id",
            "analysis_type", 
            "analysis_description",
            "entity_id",
            func.col("entity_name").alias("legal_entity_name"),
            "ingestion_time",
            "path",
            "file_name",
            func.col("main_report").alias("is_main_report"),
            "report_type",
            "report_version",
            "period_end",
            "accounting_framework",
            func.concat_ws("-", "analysis_id", "entity_id", "file_name").alias(
                "report_key"
            ),
        )
        
        if self.analysis_type in ["checklist_semantic", "checklist"]:
            self.analysis_details_df = self.analysis_details_df.join(
                self.checklist_bronze_df.select(
                    "analysis_id",
                    "entity_id",
                    func.col("file_name").alias("checklist_name"),
                    "checklist_title",
                    func.lit(True).alias("is_main_report"),
                ),
                on=["entity_id", "analysis_id", "is_main_report"],
                how="left",
            )
        else:
            self.analysis_details_df = self.analysis_details_df.withColumn(
                "checklist_name", func.lit(None)
            ).withColumn("checklist_title", func.lit(None))
        
        self.analysis_details_df = (
            self.analysis_details_df.withColumn(
                "analysis_key", func.concat_ws("-", "report_key", "checklist_name")
            )
            .filter(func.col("analysis_id") == self.bap.analysis_id)
            .filter(func.col("entity_id") == self.bap.entity_id)
        )
    
    def create_disclosure_questions_table(self) -> None:
        """Create disclosure questions table - exact replication."""
        cl_section_window_spec = Window.partitionBy(
            "file_name", "entity_id", "analysis_id"
        ).orderBy(["checklist_section", "checklist_subsection"])
        
        checklist_sections_df = (
            self.checklist_silver_df.select(
                "file_name",
                "entity_id", 
                "analysis_id",
                "checklist_section",
                "checklist_subsection",
            )
            .distinct()
            .withColumn(
                "checklist_section_id",
                func.row_number().over(cl_section_window_spec),
            )
        )
        
        checklist_silver_with_ids_df = self.checklist_silver_df.join(
            checklist_sections_df,
            on=[
                "file_name",
                "entity_id",
                "analysis_id", 
                "checklist_section",
                "checklist_subsection",
            ],
        ).select(
            "checklist_section_id",
            "checklist_section",
            "checklist_subsection",
            "full_checklist_subsection",
            "question_order",
            "required_disclosures",
            "entity_id",
            "analysis_id",
            func.col("file_name").alias("checklist_name"),
        )
        
        self.analysis_details_df = (
            self.analysis_details_df.filter(func.col("is_main_report"))
            .select("entity_id", "analysis_id", "file_name")
            .dropDuplicates(["entity_id", "analysis_id"])
        )
        
        self.disclosure_questions_df = (
            self.checklist_gold_df.withColumnRenamed("file_name", "checklist_name")
            .join(
                self.analysis_details_df,
                on=["entity_id", "analysis_id"],
                how="left",
            )
            .join(
                checklist_silver_with_ids_df,
                on=[
                    "entity_id",
                    "analysis_id",
                    "checklist_section",
                    "checklist_subsection",
                    "full_checklist_subsection", 
                    "required_disclosures",
                    "checklist_name",
                    "question_order",
                ],
            )
            .select(
                func.concat_ws(
                    "-", "analysis_id", "entity_id", "file_name", "checklist_name"
                ).alias("analysis_key"),
                "checklist_section_id",
                "checklist_section",
                "checklist_subsection",
                "question_order",
                "question_id",
                func.col("required_disclosures").alias("question_details"),
                func.col("full_checklist_subsection").alias("question"),
                func.col("answer").alias("ai_response"),
                func.col("chain_of_thought").alias("ai_chain_of_thought"),
                func.lit("").alias("ai_confidence"),
            )
        )
        
        # Add AI response order (exact replication)
        self.disclosure_questions_df = self.disclosure_questions_df.withColumn(
            "ai_response_order",
            func.when(func.col("ai_response") == "Yes", 1)
            .when(func.col("ai_response") == "No", 2)
            .when(func.col("ai_response") == "N/A", 3)
            .when(func.col("ai_response") == "Unanswered", 4),
        )
    
    def create_disclosure_citations_table(self) -> None:
        """Create disclosure citations table - exact replication."""
        determine_relevant_pages_udf = func.udf(
            lambda page_number, predicted_relevant_pages: (
                "Most Relevant"
                if str(page_number) in predicted_relevant_pages
                else "Relevant"
            ),
            StringType(),
        )
        
        self.disclosure_citations_df = (
            self.checklist_gold_df.withColumn("source", func.explode("sources"))
            .withColumn(
                "page_number",
                func.col("source.page_number").astype("int"),
            )
            .withColumn(
                "citation_relevance_categories",
                determine_relevant_pages_udf(
                    func.col("page_number"), func.col("predicted_relevant_pages")
                ),
            )
            .select(
                func.concat_ws("-", "question_id", "source.unique_id").alias(
                    "citation_key"
                ),
                "page_number",
                "question_id",
                func.col("source.unique_id").alias("citation_id"),
                func.col("source.context").alias("citation"),
                func.col("citation_relevance_categories"),
            )
        )
    
    def run(self) -> None:
        """Run all the required steps for PBI table creation."""
        print("Starting gold layer business tables creation...")
        
        self.analysis_type_read_tables()
        self.create_analysis_details_table()
        self.pbi_analysis_details_table_manager.write(
            self.analysis_details_df, self.bap
        )
        
        if self.analysis_type in ["checklist_semantic", "checklist"]:
            self.create_disclosure_questions_table()
            self.pbi_disclosure_questions_table_manager.write(
                self.disclosure_questions_df, self.bap
            )
            
            self.create_disclosure_citations_table()
            self.pbi_disclosure_citations_table_manager.write(
                self.disclosure_citations_df, self.bap
            )
        
        print("✅ Gold layer business tables created successfully!")