# Databricks notebook source
# MAGIC %md
# MAGIC ## Install Serching Model

# COMMAND ----------

# MAGIC %pip install faiss-cpu
# MAGIC %pip install sentence_transformers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restart Python

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import faiss
import json
import numpy as np
from sentence_transformers import SentenceTransformer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Embeddings from Gold Table

# COMMAND ----------

embeddings_df = spark.table(
    "astramind.gold.document_embeddings"
)
print(
    "Embeddings Count:", embeddings_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Convert to Pandas

# COMMAND ----------

pdf = embeddings_df.toPandas()
print(pdf.shape)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Convert JSON Embeddings Back to Vectors

# COMMAND ----------

vectors = np.array(
    [
        json.loads(x)
        for x in pdf["embedding"]
    ],
    dtype=np.float32
)
print(vectors.shape)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create FAISS Index

# COMMAND ----------

dimension = vectors.shape[1]

index = faiss.IndexFlatL2(
    dimension
)

index.add(vectors)

print(
    "Vectors Indexed:",
    index.ntotal
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Embedding Model

# COMMAND ----------

model = SentenceTransformer(
    "BAAI/bge-small-en-v1.5"
)
print(
    "Model Ready"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Query

# COMMAND ----------

query = """
    What is Spark SQL?
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Query Embedding

# COMMAND ----------

query_vector = model.encode(
    query
)
query_vectos = np.array(
    [query_vector],
    dtype=np.float32
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Search Top 5

# COMMAND ----------

TOP_K = 5
distances, indices = index.search(
    query_vectos,
    TOP_K
)

print("Distances:", distances)
print("Indices:", indices)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retrieve Chunks

# COMMAND ----------

results = pdf.iloc[
    indices[0]
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Display Top Results

# COMMAND ----------

for idx, row in results.iterrows():
    print("="* 80)
    print(
        row["file_name"]
    )
    print()
    print(
        row["chunk_text"][:1000]
    )
    print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Reusable Semantic Search Function

# COMMAND ----------

def semantic_search(query, top_k=5):

    # Generate query embedding
    query_embedding = model.encode(query)

    query_vector = np.asarray(
        query_embedding,
        dtype=np.float32
    ).reshape(1, -1)

    # Execute FAISS search
    search_result = index.search(
        query_vector,
        min(top_k, index.ntotal)
    )

    # Extract search results
    distances = search_result[0]
    indices = search_result[1]

    search_results = []

    for rank in range(len(indices[0])):

        idx = int(indices[0][rank])
        distance = float(distances[0][rank])

        if idx < 0:
            continue

        row = pdf.iloc[idx]

        search_results.append({
            "rank": rank + 1,
            "chunk_id": row["chunk_id"],
            "file_name": row["file_name"],
            "source_domain": row["source_domain"],
            "chunk_text": row["chunk_text"],
            "distance": distance
        })

    return search_results

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test the Function

# COMMAND ----------

results = semantic_search(
    "What is Spark SQL?",
    top_k=3
)

print("Results Returned:", len(results))

for result in results:
    print(
        result["rank"],
        result["file_name"],
        result["distance"]
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Multiple Search Queries

# COMMAND ----------

# Cell 13 - Test Multiple Semantic Search Queries

test_queries = [
    "What is Spark SQL?",
    "How does Structured Streaming work?",
    "What is Delta Lake?",
    "Explain Kafka architecture.",
    "What is Azure Data Factory?",
    "Explain Databricks Lakehouse Architecture."
]

for query in test_queries:

    print("\n" + "=" * 80)
    print(f"QUERY: {query}")
    print("=" * 80)

    results = semantic_search(
        query,
        top_k=3
    )

    print(f"Results Retrieved: {len(results)}\n")

    for result in results:

        print(f"Rank: {result['rank']}")
        print(f"Source: {result['file_name']}")
        print(f"Domain: {result['source_domain']}")
        print(f"Distance: {result['distance']:.4f}")

        print("-" * 50)

    print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save FAISS Index and Metadata

# COMMAND ----------

import os
index_dir = "/Volumes/astramind/bronze/raw_documents/faiss_index"

os.makedirs(index_dir, exist_ok=True)

index_path = f"{index_dir}/astramind.index"
metadata_path = f"{index_dir}/metadata.json"

faiss.write_index(index, index_path)

metadata = pdf[
    [
        "chunk_id",
        "doc_id",
        "file_name",
        "source_domain",
        "chunk_number",
        "chunk_text"
    ]
].to_dict(orient="records")

with open(metadata_path, "w", encoding="utf-8") as f:
    json.dump(metadata, f, indent=2)

print("FAISS Index Saved Successfully")
print("Index Path:", index_path)
print("Metadata Path:", metadata_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate Saved FAISS Index

# COMMAND ----------

saved_index = faiss.read_index(index_path)

with open(metadata_path, "r", encoding="utf-8") as f:
    saved_metadata = json.load(f)

print("Saved Index Vectors:", saved_index.ntotal)
print("Vector Dimension:", saved_index.d)
print("Metadata Records:", len(saved_metadata))

assert saved_index.ntotal == len(saved_metadata), \
    "Index and metadata count mismatch"

print("FAISS Index Validation Successful")

# COMMAND ----------

