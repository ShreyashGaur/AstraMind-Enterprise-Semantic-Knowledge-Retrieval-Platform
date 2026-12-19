
# Project Name: 
AstraMind: Enterprise Semantic Knowledge Retrieval Platform

# Project Type: 
Data Engineering | Generative AI Knowledge Preparation | Semantic Search | Vector-Based Retrieval


# Platform: 
Databricks Free Edition


# Problem Statement:
Organizations maintain large volumes of technical documentation across different platforms, making knowledge discovery time-consuming and inefficient. Traditional keyword-based searches often struggle to retrieve contextually relevant information.


# Project Description:
AstraMind is a Databricks-based Enterprise Semantic Knowledge Retrieval Platform that integrates automated data engineering pipelines, document processing, vector embeddings, and semantic similarity search to enable intelligent knowledge retrieval from technical documentation.


# Project Purpose:
- Automate technical documentation ingestion and processing.
- Build a structured knowledge repository using Medallion Architecture.
- Clean and transform unstructured documents into retrieval-ready chunks.
- Generate vector embeddings for semantic understanding.
- Enable context-aware knowledge retrieval using FAISS.
- Retrieve relevant document chunks with source references.


# Technology Stack:
    **Component	                Tools**
Development Platform	    Databricks Free Edition
Programming	                Python, PySpark, Spark SQL
Data Storage	            Delta Lake, Unity Catalog Volumes
Architecture	            Medallion Architecture
Data Ingestion	            Requests, BeautifulSoup
Text Processing	            Python, Regex
Chunking	                Python
Embedding Model	            BAAI/bge-small-en-v1.5
Embedding Library	        Sentence Transformers
Vector Database	            FAISS
Retrieval	                FAISS Similarity Search
LLM Integration	            Llama via Groq API
Frontend	                Streamlit
Evaluation	                RAGAS


# Development Approach:
The entire project was independently developed using Databricks Free Edition and free, open-source Python libraries.


# Project Architecture:
**Data Flow:**
1. Official Technical Documentation
2. Automated HTML Download
3. Databricks Volume Storage
4. Bronze Layer: Extracted Documents and Metadata
5. Silver Layer: Cleaned and Normalized Documents
6. Gold Layer: Document Chunking
7. Embedding Generation
8. FAISS Vector Indexing
9. Semantic Similarity Search
10. Top-K Knowledge Retrieval with Source 


# Final Pipeline:
Official Documentation → HTML Ingestion → Bronze → Silver → Gold → BGE Embeddings → FAISS Vector Store → Semantic Retrieval → Relevant Knowledge Chunks


# Unity Catalog Structure:
astramind (Catalog)
│
├── bronze (Schema)
│   ├── document_registry (Delta Table)
│   ├── documents (Delta Table)
│   │
│   └── raw_documents (Volume)
│       ├── spark/
│       │   ├── spark_sql_programming_guide.html
│       │   └── spark_structured_streaming_guide.html
│       │
│       ├── delta/
│       │   └── delta_lake_introduction.html
│       │
│       ├── kafka/
│       │   └── kafka_design_architecture.html
│       │
│       ├── adf/
│       │   └── azure_data_factory_concepts.html
│       │
│       ├── databricks/
│       │   └── databricks_lakehouse_architecture.html
│       │
│       └── faiss_index/
│           ├── astramind.index
│           └── metadata.json
│
├── silver (Schema)
│   └── documents (Delta Table)
│
└── gold (Schema)
    ├── document_chunks (Delta Table)
    └── document_embeddings (Delta Table)


# Workspace Structure:
AstraMind/
│
├── config/
│   └── 00_config
│
├── 01_ingestion/
│   ├── 01_environment_validation
│   ├── 02_document_registry
│   ├── 03_bronze_documents
│   ├── 04_download_docs
│   └── 05_html_ingestion
│
├── 02_processing/
│   └── 01_document_cleaning
│
├── 03_chunking/
│   └── 01_text_chunking
│
├── 04_embeddings/
│   └── 01_generate_embeddings
│
├── 05_vector_store/
│   └── 01_faiss_index
│
├── 06_retrieval/
│   └── 01_semantic_retrieval
│
├── datasets/
│
└── guide_me.md


# Phase-Wise Implementation:
**Phase 1: Foundation & Architecture**
 - Set up Databricks workspace, Bronze/Silver/Gold schemas, and storage volumes.
 - Using: Databricks Free Edition, PySpark, Delta Lake, Unity Catalog.

**Phase 2: Document Ingestion**
 - Automated ingestion of 6 HTML documents, extracted text, and stored metadata in Bronze.
 - Using: Python Requests, BeautifulSoup, PySpark.

**Phase 3: Data Cleaning & Processing**
 - Cleaned, normalized, and transformed raw documents into Silver tables.
- Using: Python, Regex, PySpark, Delta Lake.

**Phase 4: Text Chunking**
 - Split cleaned documents into 65 chunks with 800-character size and 150-character overlap.
 - Using: Python, PySpark, Delta Lake.

**Phase 5: Embedding Generation**
 - Converted 65 text chunks into 384-dimensional vector embeddings.
 - Using: Hugging Face BGE Small, Sentence Transformers.

**Phase 6: FAISS Vector Store** 
 - Indexed 65 embeddings and implemented Top-K vector similarity search.
 - Using: FAISS, NumPy, Pandas.

**Phase 7: Semantic Retrieval Engine**
 - Built a reusable retrieval engine to identify relevant document chunks from natural-language queries.
- Using: FAISS, Sentence Transformers, Python.