# Databricks notebook source
# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install faiss-cpu sentence-transformers

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import Libraries

# COMMAND ----------

import os
import json
import faiss
import numpy as np
from sentence_transformers import SentenceTransformer
print("Libraries Imported Successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure FAISS Storage Paths

# COMMAND ----------

PROJECT_NAME = "AstraMind"

INDEX_DIR = "/Volumes/astramind/bronze/raw_documents/faiss_index"

INDEX_PATH = f"{INDEX_DIR}/astramind.index"

METADATA_PATH = f"{INDEX_DIR}/metadata.json"

EMBEDDING_MODEL = "BAAI/bge-small-en-v1.5"

TOP_K = 5

print("AstraMind Retrieval Configuration Loaded")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Saved FAISS Index

# COMMAND ----------

index = faiss.read_index(INDEX_PATH.replace("/volumes/", "/Volumes/"))
print("FAISS Index Loaded Successfully")
print("Total Vectors:", index.ntotal)
print("vector Dimension:", index.d)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Document Metadata

# COMMAND ----------

with open(METADATA_PATH, "r", encoding= "utf-8") as f:
    metadata = json.load(f)

print("Metadata Loaded Successfully")
print("Total Metadata Records:", len(metadata))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate FAISS and Metadata Consistency

# COMMAND ----------

assert index.ntotal == len(metadata), \
    "FAISS Index and Metadata Count Mismatch"

assert index.d == 384, \
    "Unexpected Embedding Dimension"

print("Index and Metadata Validation Successful")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Embedding Model

# COMMAND ----------

model = SentenceTransformer(
    EMBEDDING_MODEL
)
print("Embedding Model Loaded Successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Query Embedding Function

# COMMAND ----------

def generate_query_embedding(query):

    if not isinstance(query, str) or not query.strip():
        raise ValueError("Query must be a non-empty string")

    embedding = model.encode(query)

    query_vector = np.asarray(
        embedding,
        dtype=np.float32
    ).reshape(1, -1)

    return query_vector

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Semantic Retrieval Function

# COMMAND ----------

def retrieve_documents(query, top_k=5):

    query_vector = generate_query_embedding(query)

    k = max(1, min(int(top_k), index.ntotal))

    search_result = index.search(
        query_vector,
        k
    )

    distances = search_result[0]
    indices = search_result[1]

    retrieved_documents = []

    for rank in range(len(indices[0])):

        idx = int(indices[0][rank])

        if idx < 0:
            continue

        distance = float(distances[0][rank])

        document = metadata[idx]

        retrieved_documents.append({
            "rank": rank + 1,
            "chunk_id": document["chunk_id"],
            "doc_id": document["doc_id"],
            "file_name": document["file_name"],
            "source_domain": document["source_domain"],
            "chunk_number": document["chunk_number"],
            "chunk_text": document["chunk_text"],
            "distance": distance
        })

    return retrieved_documents

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Semantic Retrieval

# COMMAND ----------

query = "What is Spark SQL?"

results = retrieve_documents(
    query,
    top_k=5
)

print("Query:", query)

print("Retrieved Documents:", len(results))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Display Retrieved Knowledge Chunks

# COMMAND ----------

for result in results:

    print("=" * 80)
    print("Rank:", result["rank"])
    print("Source:", result["file_name"])
    print("Domain:", result["source_domain"])
    print("Chunk:", result["chunk_number"])
    print("Distance:", round(result["distance"], 4))
    print("\nContent:")
    print(result["chunk_text"][:500])
    print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create RAG Context Builder

# COMMAND ----------

def build_rag_context(retrieved_documents):

    context_parts = []

    for doc in retrieved_documents:

        context_parts.append(
            f"""
            Source: {doc['file_name']}
            Domain: {doc['source_domain']}
            Chunk: {doc['chunk_number']}
            Content:{doc['chunk_text']}
        """)

    return "\n\n".join(context_parts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate

# COMMAND ----------

rag_context = build_rag_context(results)

print("Context Length:", len(rag_context))

print(rag_context[:2000])

# COMMAND ----------

# MAGIC %md
# MAGIC ## End-to-End Retrieval Validation

# COMMAND ----------

test_queries = [
    "What is Spark SQL?",
    "How does Structured Streaming work?",
    "Explain Delta Lake.",
    "What is Kafka architecture?",
    "What is Azure Data Factory?",
    "Explain Databricks Lakehouse Architecture."
]

for query in test_queries:

    print("\n" + "=" * 80)

    print("QUERY:", query)

    retrieved_docs = retrieve_documents(
        query,
        top_k=3
    )

    context = build_rag_context(
        retrieved_docs
    )

    print("Retrieved Chunks:", len(retrieved_docs))

    print("Context Length:", len(context))

    print("\nSources:")

    for doc in retrieved_docs:

        print(
            f"Rank {doc['rank']} | "
            f"{doc['file_name']} | "
            f"Distance: {doc['distance']:.4f}"
        )

# COMMAND ----------

