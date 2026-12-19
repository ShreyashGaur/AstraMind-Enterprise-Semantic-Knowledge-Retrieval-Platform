# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import re
from pyspark.sql import Row
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver Table

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS astramind.silver.documents(
        doc_id STRING,
        file_name STRING,
        source_domain STRING,
        cleaned_text STRING,
        processing_timestamp TIMESTAMP
    )
    USING DELTA
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean Silver Table

# COMMAND ----------

spark.sql(
    "TRUNCATE TABLE astramind.silver.documents"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze Documents

# COMMAND ----------

bronze_df = spark.table(
    "astramind.bronze.documents"
)
display(bronze_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleaning Funtion

# COMMAND ----------

def clean_document(text):
    if text is None:
        return ""
    
    #Remove multiple blank lines
    text = re.sub(
        r"\n+",
        "\n",
        text
    )

    #Remove multiple spaces
    text = re.sub(
        r"\s+",
        " ",
        text
    )

    #Remove leading/trailing spaces
    text = text.strip()
    
    return text

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Documents

# COMMAND ----------

documents = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Cleaning

# COMMAND ----------

rows = bronze_df.collect()

for row in rows:
    cleaned_text = clean_document(
        row.raw_text
    )

    documents.append(
        Row(
            doc_id = row.doc_id,
            file_name = row.file_name,
            source_domain = row.source_domain,
            cleaned_text = cleaned_text,
            processing_timestamp = datetime.now()
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver DataFrame

# COMMAND ----------

silver_df = spark.createDataFrame(
    documents
)
display(silver_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Silver Layer

# COMMAND ----------

silver_df.write.mode("overwrite").saveAsTable("astramind.silver.documents")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

display(
    spark.sql("""
        SELECT source_domain, COUNT(*) AS document_count FROM astramind.silver.documents GROUP BY source_domain ORDER BY source_domain
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare Bronze vs Silver Length

# COMMAND ----------

display(
    spark.sql("""
        SELECT b.file_name, LENGTH(b.raw_text) AS bronze_length, LENGTH(s.cleaned_text) AS silver_length FROM astramind.bronze.documents b INNER JOIN astramind.silver.documents s ON b.doc_id = s.doc_id
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect One Cleaned Document

# COMMAND ----------

sample = spark.sql("""
    SELECT cleaned_text FROM astramind.silver.documents WHERE source_domain = 'spark' LIMIT 1
""").collect()[0][0]
print(sample[:3000])

# COMMAND ----------

