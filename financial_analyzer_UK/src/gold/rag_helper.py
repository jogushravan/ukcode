"""RAG inference helper - exact replication of original logic."""

import json
import openai
from typing import Dict, List, Any, Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as func
from pyspark.sql.types import *

def create_query_column(
    df: DataFrame,
    analysis_id: str,
    entity_id: str,
    key_terms: str,
) -> DataFrame:
    """Group rows for disclosures and create query column - exact replication."""
    
    # Group by checklist sections (exact replication of original logic)
    grouped_df = df.groupBy(
        "path",
        "file_name",
        "checklist_section",
        "checklist_subsection", 
        "full_checklist_subsection",
    ).agg(
        func.first("entity_id").alias("entity_id"),
        func.first("analysis_id").alias("analysis_id"),
        func.first("ingestion_time").alias("ingestion_time"),
        func.collect_list(
            func.struct(
                func.col("required_disclosures").alias("required_disclosures"),
                func.col("question_order").alias("question_order"),
            )
        ).alias("required_disclosures"),
    )
    
    # Create query content UDF (exact replication)
    query_content_udf = func.udf(
        lambda section, subsection, subsection_text, disclosures: json.dumps(
            {
                "entity_id": entity_id,
                "analysis_id": analysis_id,
                "key_terms": key_terms,
                "checklist_section_title": section,
                "checklist_subsection_title": subsection,
                "checklist_subsection_text": subsection_text,
                "required_disclosures": [
                    {
                        "required_disclosures": disclosure["required_disclosures"],
                        "question_order": disclosure["question_order"],
                    }
                    for disclosure in disclosures
                ],
            }
        ),
        StringType(),
    )
    
    # Add query column with structured content (exact replication)
    grouped_df = grouped_df.withColumn(
        "query",
        func.struct(
            func.array(
                func.struct(
                    func.lit("user").alias("role"),
                    query_content_udf(
                        func.col("checklist_section"),
                        func.col("checklist_subsection"),
                        func.col("full_checklist_subsection"),
                        func.col("required_disclosures"),
                    ).alias("content"),
                )
            ).alias("messages")
        ),
    )
    
    return grouped_df

def retrieve_relevant_chunks(vector_indexer, query_text: str, top_k: int = 10) -> List[Dict[str, Any]]:
    """Retrieve relevant chunks from vector database."""
    try:
        results = vector_indexer.query_similar(query_text, top_k)
        
        chunks = []
        for i, (doc, distance, metadata) in enumerate(zip(
            results["documents"], 
            results["distances"], 
            results["metadatas"]
        )):
            chunks.append({
                "unique_id": f"{metadata['file_name']}_{metadata['page_number']}_{metadata['chunk_id']}",
                "context": doc,
                "page_number": metadata["page_number"],
                "token_length": metadata.get("chunk_token_length", len(doc.split())),
                "similarity_score": 1.0 - distance  # Convert distance to similarity
            })
        
        return chunks
    
    except Exception as e:
        print(f"Error retrieving chunks: {e}")
        return []

def generate_openrouter_response(query_content: Dict[str, Any], retrieved_chunks: List[Dict[str, Any]], config) -> Dict[str, Any]:
    """Generate response using OpenRouter API."""
    try:
        # Build context from retrieved chunks
        context_text = "\n\n".join([
            f"[Page {chunk['page_number']}] {chunk['context']}"
            for chunk in retrieved_chunks[:5]  # Top 5 most relevant
        ])
        
        # Build prompt with key terms and context
        key_terms_text = query_content.get("key_terms", "")
        section_title = query_content.get("checklist_section_title", "")
        subsection_title = query_content.get("checklist_subsection_title", "")
        subsection_text = query_content.get("checklist_subsection_text", "")
        
        system_prompt = f"""You are a financial auditor analyzing annual reports against disclosure checklists.

Key Terms:
{key_terms_text}

Context from Financial Report:
{context_text}

Instructions:
- Answer each required disclosure with "Yes", "No", or "N/A"
- Provide clear justification for each answer
- Reference specific pages where evidence was found
- If information is not available, answer "N/A"

Section: {section_title}
Subsection: {subsection_title}
Question: {subsection_text}
"""

        # Format required disclosures
        disclosures_text = ""
        for i, disclosure in enumerate(query_content.get("required_disclosures", [])):
            disclosures_text += f"{i+1}. {disclosure['required_disclosures']}\n"
        
        user_prompt = f"Please analyze the following disclosure requirements:\n\n{disclosures_text}"
        
        # Call OpenRouter API
        openai.api_key = config.api_key
        openai.api_base = config.base_url
        
        response = openai.ChatCompletion.create(
            model=config.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ],
            temperature=config.temperature,
            max_tokens=config.max_tokens
        )
        
        # Parse response
        response_content = response.choices[0].message.content
        
        # Format response for each disclosure (simplified parsing)
        parsed_responses = []
        for i, disclosure in enumerate(query_content.get("required_disclosures", [])):
            # Extract answer (simplified - in production would use more sophisticated parsing)
            answer = "N/A"  # Default
            if "yes" in response_content.lower():
                answer = "Yes"
            elif "no" in response_content.lower():
                answer = "No"
            
            parsed_responses.append({
                "required_disclosure": disclosure["required_disclosures"],
                "question_order": disclosure["question_order"],
                "answer": answer,
                "justification": response_content[:500] + "...",  # Truncate
                "pages": [str(chunk["page_number"]) for chunk in retrieved_chunks[:3]],
                "sources": retrieved_chunks[:3]
            })
        
        return {
            "status": "SUCCESS",
            "responses": parsed_responses
        }
    
    except Exception as e:
        return {
            "status": "ERROR",
            "error": str(e),
            "responses": []
        }

def apply_openrouter_inference(df: DataFrame, vector_indexer, openrouter_config) -> DataFrame:
    """Apply OpenRouter inference with vector retrieval to DataFrame."""
    
    def rag_inference_udf(query_col):
        def process_query(query_json: str) -> Dict[str, Any]:
            try:
                # Parse query
                query_data = json.loads(query_json)
                query_content = query_data["messages"][0]["content"]
                query_dict = json.loads(query_content)
                
                # Retrieve relevant chunks
                search_text = query_dict.get("checklist_subsection_text", "")
                retrieved_chunks = retrieve_relevant_chunks(vector_indexer, search_text)
                
                # Generate response
                result = generate_openrouter_response(query_dict, retrieved_chunks, openrouter_config)
                
                if result["status"] == "SUCCESS":
                    return {
                        "prediction": "SUCCESS",
                        "parsed_pred": result["responses"]
                    }
                else:
                    return {
                        "prediction": f"ERROR: {result['error']}",
                        "parsed_pred": []
                    }
            
            except Exception as e:
                return {
                    "prediction": f"ERROR: {str(e)}",
                    "parsed_pred": []
                }
        
        return func.udf(
            process_query,
            StructType([
                StructField("prediction", StringType()),
                StructField("parsed_pred", ArrayType(StructType([
                    StructField("required_disclosure", StringType()),
                    StructField("question_order", IntegerType()),
                    StructField("answer", StringType()),
                    StructField("justification", StringType()),
                    StructField("pages", ArrayType(StringType())),
                    StructField("sources", ArrayType(StructType([
                        StructField("unique_id", StringType()),
                        StructField("context", StringType()),
                        StructField("page_number", IntegerType()),
                        StructField("token_length", IntegerType())
                    ])))
                ])))
            ])
        )(query_col)
    
    # Apply RAG inference UDF
    result_df = df.withColumn("inference_result", rag_inference_udf(func.col("query")))
    
    # Extract prediction and parsed results
    result_df = result_df.withColumn(
        "prediction", func.col("inference_result.prediction")
    ).withColumn(
        "parsed_pred", func.col("inference_result.parsed_pred")
    ).drop("inference_result", "query")
    
    return result_df