"""Configuration settings for Financial Analyzer UK."""

import os
from pathlib import Path
from pydantic import BaseModel
from typing import Optional

# Base paths
BASE_DIR = Path(__file__).parent.parent.parent
DATA_DIR = BASE_DIR / "data"
CHROMA_DIR = BASE_DIR / "chroma_db"
TEMPLATES_DIR = BASE_DIR / "templates"
OUTPUTS_DIR = BASE_DIR / "data" / "outputs"

class OpenRouterConfig(BaseModel):
    """OpenRouter API configuration."""
    api_key: str = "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"
    base_url: str = "https://openrouter.ai/api/v1"
    model: str = "anthropic/claude-3.5-sonnet"
    embedding_model: str = "text-embedding-ada-002"
    temperature: float = 0.1
    max_tokens: int = 4000

class ChunkerConfig(BaseModel):
    """Text chunker configuration."""
    chunker_type: str = "langchain_recursive_char"
    chunk_size: int = 1000
    chunk_overlap: int = 200
    hf_tokenizer: Optional[str] = None

class VectorConfig(BaseModel):
    """Vector database configuration."""
    collection_name: str = "financial_reports"
    embedding_dimension: int = 1536
    similarity_threshold: float = 0.7
    top_k: int = 10

class AnalysisConfig(BaseModel):
    """Analysis configuration."""
    analysis_id: str
    entity_id: str
    entity_name: str
    
class AppConfig(BaseModel):
    """Main application configuration."""
    openrouter: OpenRouterConfig = OpenRouterConfig()
    chunker: ChunkerConfig = ChunkerConfig()
    vector: VectorConfig = VectorConfig()
    
    # Paths
    data_dir: Path = DATA_DIR
    chroma_dir: Path = CHROMA_DIR
    outputs_dir: Path = OUTPUTS_DIR
    
    # Processing
    max_workers: int = 4
    debug: bool = True
    
    def ensure_directories(self):
        """Create necessary directories."""
        for dir_path in [self.data_dir, self.chroma_dir, self.outputs_dir]:
            dir_path.mkdir(parents=True, exist_ok=True)
            
        # Create medallion architecture directories
        for layer in ["bronze", "silver", "gold"]:
            (self.data_dir / layer).mkdir(exist_ok=True)

# Global config instance
config = AppConfig()
config.ensure_directories()