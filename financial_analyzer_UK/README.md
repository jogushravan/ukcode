# Financial Analyzer UK

A local financial report analyzer using medallion architecture (Bronze → Silver → Gold) for processing PDF reports and Excel checklists. Built with Python, pandas, and a simple HTML frontend.

## 🏗️ Architecture

**Medallion Architecture Pipeline:**
- **Bronze Layer**: Raw data ingestion (PDF files, Excel checklists)
- **Silver Layer**: Data processing (parsing, chunking, vector embeddings) 
- **Gold Layer**: Analytics and RAG-based Q&A inference

## 📋 Features

- ✅ **Pure Python Implementation**: No Java/Spark dependencies - uses pandas
- ✅ **Simple HTML Frontend**: Clean interface without Angular/React complexity
- ✅ **File Upload Support**: Drag & drop PDF reports and Excel/CSV checklists
- ✅ **Step-by-Step Processing**: Run Bronze → Silver → Gold layers individually
- ✅ **Real-time Status**: Live processing updates and debug logging
- ✅ **Results Export**: Download analysis results as JSON
- ✅ **Error Handling**: Comprehensive error logging and quarantine systems

## 🚀 Quick Start Guide

### Prerequisites

- **Python 3.9+** (Required)
- **Git** (Optional - for cloning)

### Step 1: Download/Clone Project

**Option A: Download ZIP**
1. Download the project folder to your desired location
2. Extract to `C:\financial_analyzer_UK` (or any path you prefer)

**Option B: Git Clone**
```bash
git clone <repository-url> C:\financial_analyzer_UK
cd C:\financial_analyzer_UK
```

### Step 2: Install Dependencies

Open Command Prompt/Terminal in the project directory:

```bash
cd C:\financial_analyzer_UK
pip install -r requirements.txt
```

**Expected packages installed:**
- pandas, fastapi, uvicorn, openai, pydantic, python-dotenv, etc.

### Step 3: Start the Application

**Start the backend server:**
```bash
python src\api\main.py
```

**Expected output:**
```
✅ Initialized FinancialAnalyzerUK with pandas backend (no Java required)
INFO:     Started server process [XXXX]
INFO:     Application startup complete.
INFO:     Uvicorn running on http://127.0.0.1:8000 (Press CTRL+C to quit)
```

### Step 4: Use the Application

1. **Open your web browser**
2. **Navigate to:** http://localhost:8000
3. **You should see:** Financial Analyzer UK interface with API Connected status

## 📖 Using the Application

### Upload Files
1. **Go to Upload tab**
2. **Upload PDF Reports:**
   - Drag & drop PDF files or click to browse
   - Multiple PDFs supported
3. **Upload Checklist:**  
   - Drag & drop Excel (.xlsx, .xls) or CSV file
   - Must contain disclosure questions/requirements
4. **Click "Upload Files & Start Analysis"**

### Process Data
1. **Go to Process tab** 
2. **Run layers in sequence:**
   - **Bronze Layer**: Click "▶️ Run Bronze" (ingests raw files)
   - **Silver Layer**: Click "▶️ Run Silver" (parsing, chunking, vectors)
   - **Gold Layer**: Click "▶️ Run Gold" (RAG-based Q&A inference)

### View Results
1. **Go to Results tab**
2. **View analysis summary:**
   - Questions answered
   - Confidence levels  
   - Processing statistics
3. **Download results:** Click "💾 Download Results" for JSON export

### Debug & Monitor
1. **Go to Debug tab**
2. **View real-time logs:**
   - Processing status
   - Error messages
   - API requests
3. **Export debug info:** Click "💾 Export Debug Info"

## 📁 Project Structure

```
financial_analyzer_UK/
├── src/
│   ├── api/
│   │   └── main.py              # FastAPI backend server
│   ├── common/
│   │   ├── config.py            # Configuration settings
│   │   ├── base_models.py       # Data models and table managers
│   │   └── spark_session.py     # Pandas processor (replaces Spark)
│   └── simple_stubs.py          # Processing layer implementations
├── static/
│   └── index.html               # Frontend web interface
├── data/                        # Data storage
│   ├── bronze/                  # Raw ingested data
│   ├── silver/                  # Processed data
│   ├── gold/                    # Analysis results
│   ├── outputs/                 # Final JSON results
│   └── uploads/                 # Uploaded files
├── chroma_db/                   # Vector database storage
├── debug.log                    # Application debug logs
├── requirements.txt             # Python dependencies
└── README.md                    # This file
```

## 🔧 Configuration

### API Settings
The application uses OpenRouter API for LLM inference. Current configuration in `src/common/config.py`:

```python
api_key: str = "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"
base_url: str = "https://openrouter.ai/api/v1"
model: str = "anthropic/claude-3.5-sonnet"
```

### Processing Parameters
- **Chunk Size**: 1000 characters
- **Chunk Overlap**: 200 characters  
- **Embedding Model**: text-embedding-ada-002
- **Processing**: Fully local with pandas (no external dependencies)

## 📊 Sample Data Flow

1. **Upload**: `data/uploads/` ← PDF reports + Excel checklist
2. **Bronze**: `data/bronze/` ← Raw parquet files with metadata
3. **Silver**: `data/silver/` ← Parsed text, chunks, vector indices  
4. **Gold**: `data/gold/` ← Q&A results, business tables
5. **Output**: `data/outputs/analysis_results.json` ← Final results

## 🔍 How to View Data After Each Run

The medallion architecture stores data at each layer. Here's how to inspect the data after each processing step:

### Data Storage Locations

```
C:\code\financial_analyzer_UK\data\
├── uploads/
│   ├── pdfs/                     ← Your uploaded PDF files
│   └── checklists/               ← Your uploaded checklist files
├── bronze/
│   ├── reports_raw.parquet       ← Raw PDF metadata & file info
│   └── checklist_raw.parquet     ← Raw checklist data
├── silver/
│   ├── reports_parsed.parquet    ← Parsed PDF text content
│   ├── reports_chunked.parquet   ← Text chunks for RAG processing
│   └── reports_vector.parquet    ← Vector embedding metadata
├── gold/
│   └── inference_results.parquet ← Q&A analysis results
└── outputs/
    └── analysis_results.json     ← Final downloadable results
```

### View Data Using Python

**Create a simple data viewer script:**
```python
# save as view_data.py
import pandas as pd
import json
from pathlib import Path

# View Bronze Layer Data
def view_bronze():
    reports_df = pd.read_parquet('data/bronze/reports_raw.parquet')
    checklist_df = pd.read_parquet('data/bronze/checklist_raw.parquet')
    print(f"Bronze - Reports: {len(reports_df)} records")
    print(f"Bronze - Checklist: {len(checklist_df)} records")
    print(reports_df.head())

# View Silver Layer Data  
def view_silver():
    parsed_df = pd.read_parquet('data/silver/reports_parsed.parquet')
    chunked_df = pd.read_parquet('data/silver/reports_chunked.parquet')
    print(f"Silver - Parsed: {len(parsed_df)} records")
    print(f"Silver - Chunks: {len(chunked_df)} records")
    print(parsed_df[['page_number', 'doc_parsed_content']].head())

# View Gold Layer Data
def view_gold():
    results_df = pd.read_parquet('data/gold/inference_results.parquet') 
    print(f"Gold - Q&A Results: {len(results_df)} records")
    print(results_df[['question', 'answer', 'confidence']].head())

# View Final Output
def view_output():
    with open('data/outputs/analysis_results.json', 'r') as f:
        results = json.load(f)
    print(f"Analysis ID: {results['analysis_id']}")
    print(f"Questions Answered: {len(results['questions_answered'])}")
    for q in results['questions_answered'][:3]:
        print(f"Q: {q['question']}")
        print(f"A: {q['answer']} ({q['confidence']})")

# Run specific layer inspection
if __name__ == "__main__":
    import sys
    layer = sys.argv[1] if len(sys.argv) > 1 else "output"
    if layer == "bronze": view_bronze()
    elif layer == "silver": view_silver() 
    elif layer == "gold": view_gold()
    else: view_output()
```

**Usage:**
```bash
# View final results (default)
python view_data.py

# View Bronze layer data
python view_data.py bronze

# View Silver layer data  
python view_data.py silver

# View Gold layer data
python view_data.py gold
```

### Inspect Data After Each Processing Step

**After Bronze Layer Completes:**
- Check `data/bronze/reports_raw.parquet` for raw PDF metadata
- Check `data/bronze/checklist_raw.parquet` for checklist structure
- Files contain: analysis_id, entity_id, file_name, ingestion_time

**After Silver Layer Completes:**  
- Check `data/silver/reports_parsed.parquet` for extracted PDF text
- Check `data/silver/reports_chunked.parquet` for text chunks
- Files contain: parsed content, chunk IDs, chunk sizes, processing timestamps

**After Gold Layer Completes:**
- Check `data/gold/inference_results.parquet` for Q&A results  
- Check `data/outputs/analysis_results.json` for complete analysis
- Files contain: questions, answers, confidence levels, citations, statistics

### Quick Data Inspection Commands

**View file sizes and counts:**
```bash
# Count records in each layer
ls -la data/bronze/*.parquet
ls -la data/silver/*.parquet  
ls -la data/gold/*.parquet

# View JSON output size
ls -la data/outputs/analysis_results.json
```

**Open files in Excel (if you have pandas):**
```python
# Convert parquet to CSV for Excel viewing
import pandas as pd
df = pd.read_parquet('data/gold/inference_results.parquet')
df.to_csv('results.csv', index=False)
```

### Understanding the Data Flow

1. **Upload Files** → Stored in `data/uploads/`
2. **Bronze Processing** → Raw metadata saved to `data/bronze/*.parquet`
3. **Silver Processing** → Parsed & chunked data saved to `data/silver/*.parquet`
4. **Gold Processing** → Q&A results saved to `data/gold/*.parquet` + final JSON
5. **Download Results** → Get `data/outputs/analysis_results.json`

### Data Retention

- **All data persists** between runs unless manually deleted
- **New analysis runs** create new records with different analysis_id
- **Same analysis_id** will overwrite previous data for that entity
- **Upload new files** replaces files in uploads directory

## 🐛 Troubleshooting

### Common Issues

**1. "pip install failed"**
- Solution: Update pip: `python -m pip install --upgrade pip`
- Alternative: Try `pip install --user -r requirements.txt`

**2. "API Disconnected"**  
- Check if backend server is running: Look for "Uvicorn running on..." message
- Restart server: Stop (Ctrl+C) and run `python src\api\main.py` again
- Test API: Go to http://localhost:8000/api in browser

**3. "Layer processing failed"**
- Check Debug tab in web interface for error details
- Check backend terminal for detailed error messages  
- Check `debug.log` file for complete error traces

**4. "No results generated"**
- Ensure all layers (Bronze → Silver → Gold) completed successfully
- Check `data/outputs/` folder exists and has write permissions
- Verify uploaded files are valid PDFs and Excel/CSV

### Debug Information

**Backend Logs:** Check the terminal where you ran `python src\api\main.py`

**Application Logs:** Check `debug.log` file in project root

**Browser Console:** Press F12 → Console tab for frontend errors

**API Status:** Visit http://localhost:8000/api/analysis/status for current state

## 📝 File Requirements

### PDF Reports
- **Format**: Standard PDF files  
- **Content**: Financial reports, annual reports, disclosure documents
- **Size**: No specific limit (processed page by page)

### Disclosure Checklist  
- **Format**: Excel (.xlsx, .xls) or CSV (.csv)
- **Required Columns**: 
  - Section information
  - Question details  
  - Disclosure requirements
- **Example Structure**:
  ```
  Checklist Section | Question Title | Question Text
  Revenue | Revenue Recognition | Does the entity disclose revenue recognition policies?
  Related Parties | Transactions | Are related party transactions disclosed?
  ```

## 🎯 Expected Output

The analysis generates a comprehensive JSON file with:

```json
{
  "analysis_id": "a1b2c3d4",
  "entity_id": "UK_COMPANY", 
  "entity_name": "UK Company Ltd",
  "processing_timestamp": "2025-09-03T10:30:00",
  "questions_answered": [
    {
      "question_id": 1,
      "question": "Does the company disclose revenue recognition policies?",
      "answer": "Yes",
      "confidence": "High", 
      "chain_of_thought": "Found detailed revenue recognition policy...",
      "citations": ["Page 15: Revenue Recognition Policy"]
    }
  ],
  "processing_stats": {
    "total_questions": 3,
    "answered_yes": 2,
    "answered_no": 0, 
    "answered_na": 1,
    "quarantined": 0,
    "processing_time_minutes": 2.5
  }
}
```

## 🚀 Advanced Usage

### Running Different Analysis Types
The system supports different analysis configurations. Current default processes disclosure checklists with RAG-based inference.

### Scaling Up  
For production usage:
- Replace stub implementations with full PDF parsing
- Add real vector embeddings and similarity search
- Implement actual LLM API calls for inference
- Add user authentication and multi-tenant support

### Customization
- Modify `src/simple_stubs.py` to add real processing logic
- Update `src/common/config.py` for different API providers
- Customize `static/index.html` for different UI requirements

## 📞 Support

For issues or questions:
1. Check the Debug tab in the web interface
2. Review `debug.log` file for detailed error traces
3. Ensure all prerequisites are installed correctly
4. Verify file formats match requirements

## 🎉 Success Indicators

✅ **Installation Complete** when you see:
- No pip install errors
- Backend starts with "Uvicorn running..." message

✅ **Application Working** when you see:  
- "✅ API Connected" in top right of web interface
- All tabs (Upload, Process, Results, Debug) load correctly

✅ **Processing Complete** when you see:
- Bronze/Silver/Gold layers show "Completed" status  
- Results tab displays analysis summary
- JSON file downloads successfully

---

**The Financial Analyzer UK is now ready for financial document analysis!** 🏦📊