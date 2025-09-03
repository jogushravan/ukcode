#!/usr/bin/env python3
"""Simple data viewer for Financial Analyzer UK"""

import pandas as pd
import json
from pathlib import Path

def view_bronze():
    """View Bronze layer data."""
    print("BRONZE LAYER DATA")
    print("=" * 30)
    
    # Reports
    reports_file = Path("data/bronze/reports_raw.parquet")
    if reports_file.exists():
        df = pd.read_parquet(reports_file)
        print(f"Raw Reports: {len(df)} records")
        print(df.head())
    
    # Checklist  
    checklist_file = Path("data/bronze/checklist_raw.parquet")
    if checklist_file.exists():
        df = pd.read_parquet(checklist_file) 
        print(f"\nRaw Checklist: {len(df)} records")
        print(df.head())

def view_silver():
    """View Silver layer data."""
    print("SILVER LAYER DATA")
    print("=" * 30)
    
    # Parsed reports
    parsed_file = Path("data/silver/reports_parsed.parquet")
    if parsed_file.exists():
        df = pd.read_parquet(parsed_file)
        print(f"Parsed Reports: {len(df)} records")
        print(df.head())
    
    # Chunked data
    chunked_file = Path("data/silver/reports_chunked.parquet")
    if chunked_file.exists():
        df = pd.read_parquet(chunked_file)
        print(f"\nText Chunks: {len(df)} records")  
        print(df.head())

def view_gold():
    """View Gold layer data."""
    print("GOLD LAYER DATA")
    print("=" * 30)
    
    results_file = Path("data/gold/inference_results.parquet")
    if results_file.exists():
        df = pd.read_parquet(results_file)
        print(f"Q&A Results: {len(df)} records")
        print(df[['question', 'answer', 'confidence']].head())

def view_outputs():
    """View final outputs."""
    print("FINAL OUTPUTS")
    print("=" * 30)
    
    results_file = Path("data/outputs/analysis_results.json")
    if results_file.exists():
        with open(results_file, 'r') as f:
            results = json.load(f)
        
        print(f"Analysis ID: {results.get('analysis_id')}")
        print(f"Entity: {results.get('entity_name')}")
        print(f"Questions: {len(results.get('questions_answered', []))}")
        
        print("\nQuestions & Answers:")
        for q in results.get('questions_answered', [])[:3]:
            print(f"Q: {q['question']}")
            print(f"A: {q['answer']} ({q['confidence']})")
            print()

if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1:
        layer = sys.argv[1].lower()
        if layer == "bronze":
            view_bronze()
        elif layer == "silver": 
            view_silver()
        elif layer == "gold":
            view_gold()
        elif layer == "outputs":
            view_outputs()
    else:
        view_outputs()  # Default to showing final results