#!/usr/bin/env python3
"""
Financial Analyzer UK - Main Runner Script
Runs the complete medallion architecture analysis pipeline.
"""

import os
import sys
import asyncio
import subprocess
import time
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

def print_banner():
    """Print project banner."""
    print("=" * 60)
    print("    FINANCIAL ANALYZER UK")
    print("    Medallion Architecture Analysis Pipeline")
    print("    Version 1.0.0")
    print("=" * 60)
    print()

def check_requirements():
    """Check if required dependencies are installed."""
    print("🔍 Checking requirements...")
    
    required_packages = [
        "pandas", "fastapi", "uvicorn", "openai"
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            __import__(package.replace("-", "_"))
            print(f"  ✅ {package}")
        except ImportError:
            missing_packages.append(package)
            print(f"  ❌ {package}")
    
    if missing_packages:
        print(f"\n⚠️  Missing packages: {', '.join(missing_packages)}")
        print("Install with: pip install -r requirements.txt")
        return False
    
    print("✅ All requirements satisfied!")
    return True

def setup_directories():
    """Create necessary directories."""
    print("\n📁 Setting up directories...")
    
    directories = [
        "data/bronze",
        "data/silver", 
        "data/gold",
        "data/outputs",
        "data/uploads/pdfs",
        "data/uploads/checklists",
        "chroma_db"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)
        print(f"  📂 Created: {directory}")
    
    print("✅ Directories created!")

def start_backend():
    """Start the FastAPI backend server."""
    print("\n🚀 Starting backend server...")
    print("Backend will be available at: http://localhost:8000")
    print("API docs at: http://localhost:8000/docs")
    
    try:
        # Run FastAPI server
        subprocess.run([
            sys.executable, "-m", "uvicorn", 
            "src.api.main:app",
            "--host", "127.0.0.1",
            "--port", "8000",
            "--reload"
        ])
    except KeyboardInterrupt:
        print("\n🛑 Backend server stopped by user")
    except Exception as e:
        print(f"❌ Backend server error: {e}")

def start_frontend():
    """Start the Angular frontend."""
    print("\n🌐 Starting frontend...")
    print("Frontend will be available at: http://localhost:4200")
    
    frontend_dir = Path("frontend")
    
    if not frontend_dir.exists():
        print("❌ Frontend directory not found!")
        return
    
    try:
        # Change to frontend directory and start Angular dev server
        os.chdir(frontend_dir)
        subprocess.run(["npm", "start"])
    except KeyboardInterrupt:
        print("\n🛑 Frontend server stopped by user")
    except Exception as e:
        print(f"❌ Frontend server error: {e}")
    finally:
        os.chdir("..")

def run_analysis_demo():
    """Run a demo analysis with sample data."""
    print("\n🧪 Running demo analysis...")
    
    # Check if sample files exist
    sample_pdf = Path("templates/sample_report.pdf")
    sample_checklist = Path("templates/sample_checklist.xlsx")
    
    if not sample_pdf.exists() or not sample_checklist.exists():
        print("⚠️  Sample files not found. Please:")
        print("  1. Place a sample PDF in templates/sample_report.pdf")
        print("  2. Place a sample checklist in templates/sample_checklist.xlsx")
        print("  3. Use the web interface to upload and analyze files")
        return
    
    # TODO: Add demo analysis logic here
    print("📝 Demo analysis would run here with sample files")

def show_help():
    """Show help information."""
    print("""
Usage: python run_project.py [command]

Commands:
  backend     Start only the backend API server
  frontend    Start only the frontend Angular app  
  demo        Run a demo analysis with sample data
  check       Check requirements and setup
  help        Show this help message
  
Default (no command): Start backend server

Examples:
  python run_project.py          # Start backend
  python run_project.py backend  # Start backend  
  python run_project.py frontend # Start frontend
  python run_project.py demo     # Run demo analysis
  python run_project.py check    # Check setup

For full analysis:
  1. Run 'python run_project.py backend' in one terminal
  2. Run 'python run_project.py frontend' in another terminal  
  3. Open http://localhost:4200 in your browser
  4. Upload PDF and checklist files
  5. Run the analysis pipeline step by step
""")

def main():
    """Main entry point."""
    print_banner()
    
    command = sys.argv[1] if len(sys.argv) > 1 else "backend"
    
    if command == "help":
        show_help()
        return
    
    if command == "check":
        if check_requirements():
            setup_directories()
            print("\n✅ System ready!")
        else:
            print("\n❌ Please install missing requirements first")
        return
    
    # Always check requirements first
    if not check_requirements():
        print("\n❌ Please install requirements: pip install -r requirements.txt")
        return
    
    setup_directories()
    
    if command == "backend":
        start_backend()
    elif command == "frontend":
        start_frontend()
    elif command == "demo":
        run_analysis_demo()
    else:
        print(f"❌ Unknown command: {command}")
        print("Run 'python run_project.py help' for usage information")

if __name__ == "__main__":
    main()