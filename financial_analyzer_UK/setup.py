"""Setup script for Financial Analyzer UK."""

from setuptools import setup, find_packages

setup(
    name="financial-analyzer-uk",
    version="1.0.0",
    description="Financial Report Analysis with Medallion Architecture",
    packages=find_packages(),
    install_requires=[
        "pyspark==3.5.0",
        "delta-spark==3.0.0", 
        "pandas>=2.0.0",
        "pyarrow>=12.0.0",
        "numpy>=1.24.0",
        "pypdf2>=3.0.0",
        "langchain>=0.1.0",
        "transformers>=4.30.0",
        "chromadb>=0.4.0",
        "openai>=1.0.0",
        "requests>=2.31.0",
        "fastapi>=0.100.0",
        "uvicorn>=0.23.0",
        "python-multipart>=0.0.6",
        "pydantic>=2.0.0",
        "python-dotenv>=1.0.0",
        "tqdm>=4.66.0",
        "pytest>=7.0.0",
        "jupyter>=1.0.0",
        "black>=23.0.0"
    ],
    python_requires=">=3.9",
    author="Financial Analyzer UK Team",
    author_email="contact@example.com",
    classifiers=[
        "Development Status :: 5 - Production/Stable",
        "Intended Audience :: Financial Services",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
)