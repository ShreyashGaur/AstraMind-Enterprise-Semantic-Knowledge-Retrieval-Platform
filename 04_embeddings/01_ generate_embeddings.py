# Databricks notebook source
# MAGIC %md
# MAGIC ## Install Embedding Model

# COMMAND ----------

# MAGIC %pip install sentence-transformers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restart Python

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate Installation

# COMMAND ----------

from sentence_transformers import SentenceTransformer
print("Installed Successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from sentence_transformers import SentenceTransformer
from pyspark.sql import Row
from datetime import datetime
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Embedding Model

# COMMAND ----------

model = SentenceTransformer(
    "BAAI/bge-small-en-v1.5"
)
print("Model loaded Successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Chunk Table

# COMMAND ----------

chunks_df = spark.table(
    "astramind.gold.document_chunks"
)

print(
    "Chunk Count: ", chunks_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Embeddings Table

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS astramind.gold.document_embeddings(
        chunk_id STRING,
        doc_id STRING,
        file_name STRING,
        source_domain STRING,
        chunk_number INT,
        chunk_text STRING,
        embedding STRING,
        embedding_dimension INT,
        creation_timestamp TIMESTAMP
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clear Table

# COMMAND ----------

spark.sql("""
          DELETE FROM astramind.gold.document_embeddings
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Embeddings

# COMMAND ----------

rows = chunks_df.collect()
embedding_records = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Embedding Loop

# COMMAND ----------

for row in rows:
    embedding = model.encode(
        row.chunk_text
    )

    embedding_records.append(
        Row(
            chunk_id = row.chunk_id,
            doc_id = row.doc_id,
            file_name = row.file_name,
            source_domain = row.source_domain,
            chunk_number = int(row.chunk_number),
            chunk_text = row.chunk_text,
            embedding = json.dumps(
                embedding.tolist()
            ),
            embedding_dimension = len(
                embedding
            ),
            creation_timestamp = datetime.now()
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Embedding DataFrame

# COMMAND ----------

embeddings_df = spark.createDataFrame(
    embedding_records
)

print(
    "Embeddings Generated:", embeddings_df.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Table

# COMMAND ----------

embeddings_df.write.mode("overwrite").saveAsTable("astramind.gold.document_embeddings")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

display(
    spark.sql("""
        SELECT source_domain, COUNT(*) AS embedding_count FROM astramind.gold.document_embeddings GROUP BY source_domain ORDER BY source_domain
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Dimensions

# COMMAND ----------

display(
    spark.sql("""
        SELECT file_name, embedding_dimension FROM astramind.gold.document_embeddings LIMIT 5
    """)
)

# COMMAND ----------

