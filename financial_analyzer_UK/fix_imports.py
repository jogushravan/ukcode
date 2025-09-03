#!/usr/bin/env python3
"""Quick script to replace PySpark imports with pandas equivalents."""

import os
import re
from pathlib import Path

def fix_file(file_path):
    """Fix PySpark imports in a single file."""
    with open(file_path, 'r', encoding='utf-8') as f:
        content = f.read()
    
    # Replace common PySpark imports
    replacements = [
        (r'from pyspark\.sql import.*\n', ''),
        (r'from pyspark\.sql\.types import.*\n', ''),
        (r'from pyspark\.sql\.window import.*\n', ''),
        (r'import pyspark\.sql\.functions as func\n', ''),
        (r'from pyspark import.*\n', ''),
        (r'from delta import.*\n', ''),
        
        # Replace DataFrame type hints
        (r': DataFrame', ': pd.DataFrame'),
        (r'-> DataFrame', '-> pd.DataFrame'),
        
        # Replace common Spark functions
        (r'func\.', ''),  # Remove func. prefix
        (r'SparkSession', 'object'),
        
        # Replace schema definitions
        (r'StructType\(\[(.*?)\]\)', r'{}'),
        (r'StructField\([^)]+\)', ''),
    ]
    
    original_content = content
    for pattern, replacement in replacements:
        content = re.sub(pattern, replacement, content, flags=re.MULTILINE | re.DOTALL)
    
    # Only write if changed
    if content != original_content:
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(content)
        print(f"Fixed: {file_path}")

def main():
    """Fix all Python files in src directory."""
    src_dir = Path("src")
    for py_file in src_dir.rglob("*.py"):
        if "__pycache__" not in str(py_file):
            try:
                fix_file(py_file)
            except Exception as e:
                print(f"Error fixing {py_file}: {e}")

if __name__ == "__main__":
    main()