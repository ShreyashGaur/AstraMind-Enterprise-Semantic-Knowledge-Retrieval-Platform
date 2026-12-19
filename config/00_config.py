# Databricks notebook source
#Project
PROJECT_NAME = "AstraMind"

#Catalog
CATALOG = "astramind"

#Scehmas
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

#Chunking
CHUNK_SIZE = 800
CHUNK_OVERLAP = 150

#Retrieval
TOP_K = 5

#Embedding Model
EMBEDDING_MODEL = "BAAI/bge-small-en-v1.5"

#Vector Store
VECTOR_INDEX_NAME = "astramind_faiss"

print("AstraMind Configuration Loaded")

# COMMAND ----------

