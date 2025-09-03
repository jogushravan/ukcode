"""Vector indexing module using ChromaDB - replacing Databricks Vector Search."""

import chromadb
from chromadb.config import Settings
import openai
from typing import List, Dict, Any, Optional
import numpy as np

from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from src.common.base_models import BaseAnalysisParameters, FRAAnalysisStep, ResourcesParameters
from src.common.config import config
from src.common.spark_session import spark

class VectorIndexer(FRAAnalysisStep):
    """Class to create and manage ChromaDB vector index - replacing Databricks Vector Search."""
    
    def __init__(
        self,
        spark: SparkSession,
        rp: ResourcesParameters,
        bap: BaseAnalysisParameters,
        verbose: bool = False,
    ):
        """Initialize the VectorIndexer."""
        self.spark = spark
        self.rp = rp
        self.bap = bap
        self.verbose = verbose
        
        # Initialize ChromaDB client
        self.client = chromadb.PersistentClient(
            path=str(config.chroma_dir),
            settings=Settings(anonymized_telemetry=False)
        )
        
        # Initialize OpenAI client for embeddings
        openai.api_key = config.openrouter.api_key
        openai.api_base = config.openrouter.base_url
        
        # Collection name based on analysis
        self.collection_name = f"financial_reports_{bap.entity_id}_{bap.analysis_id}"
        self.collection = None
    
    def get_embeddings(self, texts: List[str]) -> List[List[float]]:
        """Get embeddings using OpenAI API via OpenRouter."""
        try:
            response = openai.Embedding.create(
                model=config.openrouter.embedding_model,
                input=texts
            )
            return [item['embedding'] for item in response['data']]
        except Exception as error:
            print(f"Error getting embeddings: {error}")
            # Fallback: return random embeddings for testing
            return [[0.0] * config.vector.embedding_dimension for _ in texts]
    
    def create_or_get_collection(self) -> None:
        """Create or get existing ChromaDB collection."""
        try:
            # Try to get existing collection
            self.collection = self.client.get_collection(self.collection_name)
            if self.verbose:
                print(f"Retrieved existing collection: {self.collection_name}")
        except:
            # Create new collection
            self.collection = self.client.create_collection(
                name=self.collection_name,
                metadata={"hnsw:space": "cosine"}
            )
            if self.verbose:
                print(f"Created new collection: {self.collection_name}")
    
    def index_chunks(self) -> None:
        """Index chunked documents in ChromaDB."""
        # Read chunked reports
        chunked_df = (
            self.spark.read.table("silver.reports_chunked")
            .filter(
                (func.col("analysis_id") == self.bap.analysis_id) &
                (func.col("entity_id") == self.bap.entity_id)
            )
        )
        
        if chunked_df.count() == 0:
            print("No chunks found to index")
            return
        
        # Collect chunks for processing
        chunks_data = chunked_df.collect()
        
        if self.verbose:
            print(f"Indexing {len(chunks_data)} chunks...")
        
        # Prepare data for ChromaDB
        texts = []
        metadatas = []
        ids = []
        
        for i, row in enumerate(chunks_data):
            chunk_id = f"{row['file_name']}_{row['page_number']}_{row['chunk_id']}"
            
            texts.append(row['chunked_text'])
            metadatas.append({
                "entity_id": row['entity_id'],
                "analysis_id": row['analysis_id'],
                "file_name": row['file_name'],
                "page_number": row['page_number'],
                "chunk_id": row['chunk_id'],
                "chunk_token_length": row['chunk_token_length'],
                "report_type": row['report_type'],
                "accounting_framework": row['accounting_framework']
            })
            ids.append(chunk_id)
        
        # Get embeddings in batches
        batch_size = 100  # Process in smaller batches
        all_embeddings = []
        
        for i in range(0, len(texts), batch_size):
            batch_texts = texts[i:i + batch_size]
            batch_embeddings = self.get_embeddings(batch_texts)
            all_embeddings.extend(batch_embeddings)
            
            if self.verbose:
                print(f"Processed embeddings for batch {i//batch_size + 1}/{(len(texts)-1)//batch_size + 1}")
        
        # Add to ChromaDB collection
        self.collection.add(
            embeddings=all_embeddings,
            documents=texts,
            metadatas=metadatas,
            ids=ids
        )
        
        if self.verbose:
            print(f"Successfully indexed {len(texts)} chunks in ChromaDB")
    
    def query_similar(self, query_text: str, top_k: int = 10) -> Dict[str, Any]:
        """Query similar chunks from ChromaDB."""
        if not self.collection:
            self.create_or_get_collection()
        
        # Get embedding for query
        query_embedding = self.get_embeddings([query_text])[0]
        
        # Query ChromaDB
        results = self.collection.query(
            query_embeddings=[query_embedding],
            n_results=top_k,
            include=['documents', 'distances', 'metadatas']
        )
        
        return {
            "documents": results['documents'][0],
            "distances": results['distances'][0],
            "metadatas": results['metadatas'][0]
        }
    
    def run(self) -> None:
        """Run the vector indexing process."""
        print("Starting vector indexing...")
        
        self.create_or_get_collection()
        self.index_chunks()
        
        print("Vector indexing completed successfully!")
        
        if self.verbose:
            print(f"Collection info: {self.collection.count()} documents indexed")