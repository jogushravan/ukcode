#!/usr/bin/env python3
"""
Data Inspector for Financial Analyzer UK
Use this script to view data from each layer after processing.
"""

import pandas as pd
import json
from pathlib import Path
import sys

def inspect_bronze():
    """Inspect Bronze layer data."""
    print("BRONZE LAYER DATA")
    print("=" * 50)
    
    bronze_dir = Path("data/bronze")
    if not bronze_dir.exists():
        print("No bronze data found")
        return
    
    # Reports raw data
    reports_file = bronze_dir / "reports_raw.parquet"
    if reports_file.exists():
        df = pd.read_parquet(reports_file)
        print(f"📄 Raw Reports: {len(df)} records")
        print(df[['analysis_id', 'entity_id', 'file_name', 'file_size']].head())
    
    # Checklist raw data
    checklist_file = bronze_dir / "checklist_raw.parquet"
    if checklist_file.exists():
        df = pd.read_parquet(checklist_file)
        print(f"\n📊 Raw Checklist: {len(df)} records")
        print(df[['analysis_id', 'entity_id', 'file_name']].head())
    
    print()

def inspect_silver():
    """Inspect Silver layer data."""
    print("🥈 SILVER LAYER DATA")
    print("=" * 50)
    
    silver_dir = Path("data/silver")
    if not silver_dir.exists():
        print("❌ No silver data found")
        return
    
    # Parsed reports
    parsed_file = silver_dir / "reports_parsed.parquet"
    if parsed_file.exists():
        df = pd.read_parquet(parsed_file)
        print(f"📝 Parsed Reports: {len(df)} records")
        print("Sample content:")
        for i, row in df.head(2).iterrows():
            print(f"  - Page {row['page_number']}: {row['doc_parsed_content'][:100]}...")
    
    # Chunked reports
    chunked_file = silver_dir / "reports_chunked.parquet"
    if chunked_file.exists():
        df = pd.read_parquet(chunked_file)
        print(f"\n🔗 Text Chunks: {len(df)} records")
        print(f"Chunk sizes: {df['chunk_size'].unique()}")
        print("Sample chunks:")
        for i, row in df.head(2).iterrows():
            print(f"  - {row['chunk_id']}: {row['chunk_text'][:80]}...")
    
    # Vector index
    vector_files = list(Path("chroma_db").glob("*.parquet"))
    if vector_files:
        print(f"\n🔍 Vector Index: {len(vector_files)} vector files")
        for file in vector_files[:3]:
            print(f"  - {file.name}")
    
    print()

def inspect_gold():
    """Inspect Gold layer data."""
    print("🥇 GOLD LAYER DATA")
    print("=" * 50)
    
    gold_dir = Path("data/gold")
    if not gold_dir.exists():
        print("❌ No gold data found")
        return
    
    # Inference results
    results_file = gold_dir / "inference_results.parquet"
    if results_file.exists():
        df = pd.read_parquet(results_file)
        print(f"💡 Q&A Results: {len(df)} questions")
        print("Questions and Answers:")
        for i, row in df.head(3).iterrows():
            print(f"  Q{row['question_id']}: {row['question']}")
            print(f"  A: {row['answer']} (Confidence: {row['confidence']})")
            print()
    
    print()

def inspect_outputs():
    """Inspect final output files."""
    print("📊 FINAL OUTPUTS")
    print("=" * 50)
    
    outputs_dir = Path("data/outputs")
    if not outputs_dir.exists():
        print("❌ No output data found")
        return
    
    # Analysis results JSON
    results_file = outputs_dir / "analysis_results.json"
    if results_file.exists():
        with open(results_file, 'r') as f:
            results = json.load(f)
        
        print(f"📋 Analysis Results JSON:")
        print(f"  Analysis ID: {results.get('analysis_id', 'N/A')}")
        print(f"  Entity: {results.get('entity_name', 'N/A')}")
        print(f"  Questions: {len(results.get('questions_answered', []))}")
        
        stats = results.get('processing_stats', {})
        print(f"  Answered Yes: {stats.get('answered_yes', 0)}")
        print(f"  Answered No: {stats.get('answered_no', 0)}")
        print(f"  Answered N/A: {stats.get('answered_na', 0)}")
        print(f"  Processing Time: {stats.get('processing_time_minutes', 0)} minutes")
    
    print()

def inspect_all():
    """Inspect data from all layers."""
    print("🏦 FINANCIAL ANALYZER UK - DATA INSPECTION")
    print("=" * 60)
    print()
    
    inspect_bronze()
    inspect_silver()  
    inspect_gold()
    inspect_outputs()
    
    print("✅ Data inspection complete!")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        layer = sys.argv[1].lower()
        if layer == "bronze":
            inspect_bronze()
        elif layer == "silver":
            inspect_silver()
        elif layer == "gold":
            inspect_gold()
        elif layer == "outputs":
            inspect_outputs()
        else:
            print("Usage: python inspect_data.py [bronze|silver|gold|outputs]")
    else:
        inspect_all()