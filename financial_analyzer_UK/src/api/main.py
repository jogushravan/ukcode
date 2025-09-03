"""FastAPI main application for Financial Analyzer UK."""

from fastapi import FastAPI, File, UploadFile, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
import uvicorn
import os
import json
from pathlib import Path
from typing import List, Dict, Any
import uuid
from datetime import datetime
import logging

# Setup comprehensive logging
def setup_logging():
    """Setup logging to both console and debug.log file."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('debug.log', mode='a'),
            logging.StreamHandler()
        ]
    )
    return logging.getLogger(__name__)

logger = setup_logging()

from src.common.config import config
from src.common.base_models import BaseAnalysisParameters, ChunkerConfig, ResourcesParameters
from src.common.spark_session import spark

# Import processing modules (stub implementations)
from src.simple_stubs import (
    ReportIngestor, ChecklistIngestor, ReportParser, 
    ReportChunker, VectorIndexer, ChecklistBatchInference
)

app = FastAPI(
    title="Financial Analyzer UK",
    description="Financial Report Analysis with Disclosure Checklist Processing",
    version="1.0.0"
)

# Enable CORS for frontend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allow all origins for simplicity
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve static files
app.mount("/static", StaticFiles(directory="static"), name="static")

# Global variables for tracking analysis
current_analysis: Dict[str, Any] = {}

@app.get("/")
async def root():
    """Root endpoint - serve the frontend."""
    logger.info("Frontend requested")
    try:
        static_path = Path("static") / "index.html"
        if static_path.exists():
            with open(static_path, "r", encoding="utf-8") as f:
                html_content = f.read()
            logger.info("Frontend served successfully")
            return HTMLResponse(content=html_content)
        else:
            logger.warning("Frontend HTML file not found")
            return {"message": "Financial Analyzer UK API", "version": "1.0.0", "frontend": "HTML file not found"}
    except Exception as e:
        logger.error(f"Frontend serving error: {e}")
        return {"error": str(e), "message": "Financial Analyzer UK API", "version": "1.0.0"}

@app.get("/api")
async def api_root():
    """API root endpoint."""
    logger.info("API root endpoint accessed")
    return {"message": "Financial Analyzer UK API", "version": "1.0.0"}

@app.post("/api/upload/pdf")
async def upload_pdf(files: List[UploadFile] = File(...)):
    """Upload PDF files for analysis."""
    logger.info(f"PDF upload requested: {len(files)} files")
    try:
        uploaded_files = []
        upload_dir = Path("data/uploads/pdfs")
        upload_dir.mkdir(parents=True, exist_ok=True)
        
        for file in files:
            logger.info(f"Processing PDF: {file.filename}")
            if not file.filename.endswith('.pdf'):
                logger.error(f"Invalid file type: {file.filename}")
                raise HTTPException(status_code=400, detail=f"File {file.filename} is not a PDF")
            
            # Save file
            file_path = upload_dir / file.filename
            with open(file_path, "wb") as buffer:
                content = await file.read()
                buffer.write(content)
            
            uploaded_files.append({
                "filename": file.filename,
                "path": str(file_path),
                "size": len(content)
            })
            logger.info(f"Saved PDF: {file.filename} ({len(content)} bytes)")
        
        logger.info(f"Successfully uploaded {len(uploaded_files)} PDF files")
        return {
            "status": "success",
            "message": f"Uploaded {len(uploaded_files)} PDF files",
            "files": uploaded_files
        }
    
    except Exception as e:
        logger.error(f"PDF upload failed: {e}")
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")

@app.post("/api/upload/checklist")
async def upload_checklist(file: UploadFile = File(...)):
    """Upload Excel checklist file."""
    try:
        if not (file.filename.endswith('.xlsx') or file.filename.endswith('.xls') or file.filename.endswith('.csv')):
            raise HTTPException(status_code=400, detail="File must be Excel (.xlsx, .xls) or CSV (.csv)")
        
        upload_dir = Path("data/uploads/checklists")
        upload_dir.mkdir(parents=True, exist_ok=True)
        
        file_path = upload_dir / file.filename
        with open(file_path, "wb") as buffer:
            content = await file.read()
            buffer.write(content)
        
        return {
            "status": "success",
            "message": "Checklist uploaded successfully",
            "filename": file.filename,
            "path": str(file_path),
            "size": len(content)
        }
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")

@app.post("/api/analysis/start")
async def start_analysis(request: Dict[str, Any]):
    """Start the financial analysis process."""
    try:
        # Generate analysis parameters
        analysis_id = str(uuid.uuid4())[:8]
        entity_id = request.get("entity_id", "UK_COMPANY")
        entity_name = request.get("entity_name", "UK Company")
        
        # Get uploaded files
        pdf_files = []
        checklist_files = []
        
        uploads_dir = Path("data/uploads")
        
        # Find uploaded PDFs
        pdf_dir = uploads_dir / "pdfs"
        if pdf_dir.exists():
            pdf_files = [str(f) for f in pdf_dir.glob("*.pdf")]
        
        # Find uploaded checklist
        checklist_dir = uploads_dir / "checklists" 
        if checklist_dir.exists():
            checklist_files = [str(f) for f in checklist_dir.glob("*")]
        
        if not pdf_files:
            raise HTTPException(status_code=400, detail="No PDF files found")
        
        if not checklist_files:
            raise HTTPException(status_code=400, detail="No checklist file found")
        
        # Initialize analysis parameters
        bap = BaseAnalysisParameters(analysis_id=analysis_id, entity_id=entity_id)
        rp = ResourcesParameters()
        chunker_config = ChunkerConfig()
        
        # Store current analysis info
        global current_analysis
        current_analysis = {
            "analysis_id": analysis_id,
            "entity_id": entity_id,
            "entity_name": entity_name,
            "status": "running",
            "start_time": datetime.now().isoformat(),
            "steps": {
                "bronze_ingestion": {"status": "pending", "message": ""},
                "silver_parsing": {"status": "pending", "message": ""},
                "silver_chunking": {"status": "pending", "message": ""},
                "silver_indexing": {"status": "pending", "message": ""},
                "gold_inference": {"status": "pending", "message": ""}
            }
        }
        
        return {
            "status": "success",
            "message": "Analysis started",
            "analysis_id": analysis_id,
            "pdf_files": len(pdf_files),
            "checklist_files": len(checklist_files)
        }
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start analysis: {str(e)}")

@app.post("/api/analysis/run-bronze")
async def run_bronze_layer():
    """Run bronze layer processing."""
    try:
        global current_analysis
        
        # Initialize analysis if not exists
        if not current_analysis:
            analysis_id = str(uuid.uuid4())[:8]
            current_analysis = {
                "analysis_id": analysis_id,
                "entity_id": "UK_COMPANY",
                "entity_name": "UK Company Ltd",
                "status": "running",
                "start_time": datetime.now().isoformat(),
                "steps": {
                    "bronze_ingestion": {"status": "pending", "message": ""},
                    "silver_parsing": {"status": "pending", "message": ""},
                    "silver_chunking": {"status": "pending", "message": ""},
                    "silver_indexing": {"status": "pending", "message": ""},
                    "gold_inference": {"status": "pending", "message": ""}
                }
            }
        
        current_analysis["steps"]["bronze_ingestion"]["status"] = "running"
        current_analysis["steps"]["bronze_ingestion"]["message"] = "Ingesting raw files..."
        
        # Get parameters
        bap = BaseAnalysisParameters(
            analysis_id=current_analysis["analysis_id"],
            entity_id=current_analysis["entity_id"]
        )
        rp = ResourcesParameters()
        
        # Get file paths
        uploads_dir = Path("data/uploads")
        pdf_files = [str(f) for f in (uploads_dir / "pdfs").glob("*.pdf")]
        checklist_files = [str(f) for f in (uploads_dir / "checklists").glob("*")]
        
        logger.info(f"Starting Bronze layer: {len(pdf_files)} PDFs, {len(checklist_files)} checklists")
        
        # Run report ingestion
        report_ingestor = ReportIngestor(spark, rp, bap, pdf_files, verbose=True)
        logger.info("Running report ingestor...")
        report_ingestor.run()
        logger.info("Report ingestion completed")
        
        # Run checklist ingestion
        checklist_ingestor = ChecklistIngestor(spark, rp, bap, checklist_files, verbose=True)
        logger.info("Running checklist ingestor...")
        checklist_ingestor.run()
        logger.info("Checklist ingestion completed")
        
        current_analysis["steps"]["bronze_ingestion"]["status"] = "completed"
        current_analysis["steps"]["bronze_ingestion"]["message"] = "Bronze layer completed successfully"
        
        logger.info("Bronze layer processing completed successfully")
        return {"status": "success", "message": "Bronze layer processing completed"}
    
    except Exception as e:
        logger.error(f"Bronze layer error: {e}", exc_info=True)
        
        if current_analysis:
            current_analysis["steps"]["bronze_ingestion"]["status"] = "failed"
            current_analysis["steps"]["bronze_ingestion"]["message"] = str(e)
        
        raise HTTPException(status_code=500, detail=f"Bronze layer failed: {str(e)}")

@app.post("/api/analysis/run-silver")
async def run_silver_layer():
    """Run silver layer processing."""
    try:
        global current_analysis
        
        # Initialize analysis if not exists  
        if not current_analysis:
            analysis_id = str(uuid.uuid4())[:8]
            current_analysis = {
                "analysis_id": analysis_id,
                "entity_id": "UK_COMPANY", 
                "entity_name": "UK Company Ltd",
                "status": "running",
                "start_time": datetime.now().isoformat(),
                "steps": {
                    "bronze_ingestion": {"status": "completed", "message": "Completed"},
                    "silver_parsing": {"status": "pending", "message": ""},
                    "silver_chunking": {"status": "pending", "message": ""},
                    "silver_indexing": {"status": "pending", "message": ""},
                    "gold_inference": {"status": "pending", "message": ""}
                }
            }
        
        # Get parameters
        bap = BaseAnalysisParameters(
            analysis_id=current_analysis["analysis_id"],
            entity_id=current_analysis["entity_id"]
        )
        rp = ResourcesParameters()
        chunker_config = ChunkerConfig()
        
        # Run parsing
        current_analysis["steps"]["silver_parsing"]["status"] = "running"
        current_analysis["steps"]["silver_parsing"]["message"] = "Parsing PDF documents..."
        
        report_parser = ReportParser(spark, rp, bap, verbose=True)
        report_parser.run()
        
        current_analysis["steps"]["silver_parsing"]["status"] = "completed"
        current_analysis["steps"]["silver_parsing"]["message"] = "PDF parsing completed"
        
        # Run chunking
        current_analysis["steps"]["silver_chunking"]["status"] = "running"
        current_analysis["steps"]["silver_chunking"]["message"] = "Chunking text documents..."
        
        report_chunker = ReportChunker(spark, rp, bap, chunker_config, verbose=True)
        report_chunker.run()
        
        current_analysis["steps"]["silver_chunking"]["status"] = "completed"
        current_analysis["steps"]["silver_chunking"]["message"] = "Text chunking completed"
        
        # Run vector indexing
        current_analysis["steps"]["silver_indexing"]["status"] = "running"
        current_analysis["steps"]["silver_indexing"]["message"] = "Creating vector embeddings..."
        
        vector_indexer = VectorIndexer(spark, rp, bap, verbose=True)
        vector_indexer.run()
        
        current_analysis["steps"]["silver_indexing"]["status"] = "completed"
        current_analysis["steps"]["silver_indexing"]["message"] = "Vector indexing completed"
        
        return {"status": "success", "message": "Silver layer processing completed"}
    
    except Exception as e:
        # Update failed step
        for step_name in ["silver_parsing", "silver_chunking", "silver_indexing"]:
            if current_analysis["steps"][step_name]["status"] == "running":
                current_analysis["steps"][step_name]["status"] = "failed"
                current_analysis["steps"][step_name]["message"] = str(e)
                break
        
        raise HTTPException(status_code=500, detail=f"Silver layer failed: {str(e)}")

@app.post("/api/analysis/run-gold")
async def run_gold_layer():
    """Run gold layer processing."""
    try:
        global current_analysis
        
        # Initialize analysis if not exists
        if not current_analysis:
            analysis_id = str(uuid.uuid4())[:8]
            current_analysis = {
                "analysis_id": analysis_id,
                "entity_id": "UK_COMPANY",
                "entity_name": "UK Company Ltd",
                "status": "running",
                "start_time": datetime.now().isoformat(),
                "steps": {
                    "bronze_ingestion": {"status": "completed", "message": "Completed"},
                    "silver_parsing": {"status": "completed", "message": "Completed"},
                    "silver_chunking": {"status": "completed", "message": "Completed"},
                    "silver_indexing": {"status": "completed", "message": "Completed"},
                    "gold_inference": {"status": "pending", "message": ""}
                }
            }
        
        # Get parameters
        bap = BaseAnalysisParameters(
            analysis_id=current_analysis["analysis_id"],
            entity_id=current_analysis["entity_id"]
        )
        rp = ResourcesParameters()
        
        logger.info("Starting Gold layer processing...")
        
        # Run batch inference
        current_analysis["steps"]["gold_inference"]["status"] = "running"
        current_analysis["steps"]["gold_inference"]["message"] = "Running RAG-based inference..."
        
        batch_inference = ChecklistBatchInference(spark, rp, bap, verbose=True)
        logger.info("Running batch inference...")
        batch_inference.run()
        logger.info("Batch inference completed")
        
        current_analysis["steps"]["gold_inference"]["status"] = "completed"
        current_analysis["steps"]["gold_inference"]["message"] = "RAG inference completed successfully"
        current_analysis["status"] = "completed"
        
        logger.info("Gold layer processing completed successfully")
        return {"status": "success", "message": "Gold layer processing completed"}
    
    except Exception as e:
        logger.error(f"Gold layer error: {e}", exc_info=True)
        
        current_analysis["steps"]["gold_inference"]["status"] = "failed"
        current_analysis["steps"]["gold_inference"]["message"] = str(e)
        raise HTTPException(status_code=500, detail=f"Gold layer failed: {str(e)}")

@app.get("/api/analysis/status")
async def get_analysis_status():
    """Get current analysis status."""
    global current_analysis
    if not current_analysis:
        return {"status": "no_analysis", "message": "No active analysis"}
    
    return current_analysis

@app.get("/api/analysis/results")
async def get_analysis_results():
    """Get analysis results as JSON."""
    try:
        results_dir = config.outputs_dir
        results_file = results_dir / "analysis_results.json"
        
        if not results_file.exists():
            raise HTTPException(status_code=404, detail="Results not found")
        
        with open(results_file, 'r') as f:
            results = json.load(f)
        
        return results
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get results: {str(e)}")

@app.get("/api/download/results")
async def download_results():
    """Download results as JSON file."""
    try:
        results_file = config.outputs_dir / "analysis_results.json"
        
        if not results_file.exists():
            raise HTTPException(status_code=404, detail="Results file not found")
        
        return FileResponse(
            path=str(results_file),
            filename=f"financial_analysis_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
            media_type='application/json'
        )
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Download failed: {str(e)}")

if __name__ == "__main__":
    uvicorn.run(
        "src.api.main:app",
        host="127.0.0.1",
        port=8000,
        reload=True,
        log_level="info"
    )