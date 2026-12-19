# Databricks notebook source
# MAGIC %md
# MAGIC ## Create Gold Table

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS astramind.gold.document_chunks(
        chunk_id STRING,
        doc_id STRING,
        file_name STRING,
        source_domain STRING,
        chunk_number INT,
        chunk_text STRING,
        creation_timestamp TIMESTAMP
    )
USING DELTA
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean Gold Table

# COMMAND ----------

spark.sql(
    "TRUNCATE TABLE astramind.gold.document_chunks"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import uuid
from pyspark.sql import Row
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Silver Table

# COMMAND ----------

silver_df = spark.table(
    "astramind.silver.documents"
)
print(silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chunking Configuration

# COMMAND ----------

CHUNK_SIZE = 800
CHUNK_OVERLAP = 150

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chunking Function

# COMMAND ----------

def chunk_text(
    text,
    chunk_size = 800,
    overlap = 150
):
    chunks = []
    start = 0
    while start < len(text):
        end = start + chunk_size
        chunk = text[start:end]
        chunks.append(chunk)
        start += (
            chunk_size - overlap
        )
    return chunks

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Chunking

# COMMAND ----------

sample_text = silver_df.limit(1).collect()[0]["cleaned_text"]
chunks = chunk_text(
    sample_text
)
print(f"Total Chunks: {len(chunks)}")
print(chunks[0][:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Chunk Container

# COMMAND ----------

chunk_records = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Chunks for All Documents

# COMMAND ----------

rows = silver_df.collect()
for doc in rows:
    chunks = chunk_text(
        doc.cleaned_text,
        CHUNK_SIZE,
        CHUNK_OVERLAP
    )


    for chunk_number, chunk in enumerate(
        chunks,
        start =1 
    ):

        chunk_records.append(
            Row(
                chunk_id = str(uuid.uuid4()),
                doc_id = doc.doc_id,
                file_name = doc.file_name,
                source_domain = doc.source_domain,
                chunk_number = chunk_number,
                chunk_text = chunk,
                creation_timestamp = datetime.now()
            )
    )    

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Chunk DataFrame

# COMMAND ----------

chunks_df = spark.createDataFrame(
    chunk_records
)

display(
    chunks_df.select(
        "file_name",
        "chunk_number"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fixing Data type

# COMMAND ----------

from pyspark.sql.functions import col
chunks_df = chunks_df.withColumn(
    "chunk_number",
    col("chunk_number").cast("int")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load to Gold Table

# COMMAND ----------

chunks_df.write.mode("overwrite").saveAsTable("astramind.gold.document_chunks")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

display(
        spark.sql("""
                  SELECT source_domain, COUNT(*) AS chunk_count FROM astramind.gold.document_chunks GROUP BY source_domain ORDER BY source_domain
        """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Total Chunks

# COMMAND ----------

spark.sql("""
          SELECT COUNT(*) AS total_chunls FROM astramind.gold.document_chunks
""").show()

# COMMAND ----------

