# Databricks notebook source
spark.sql("""
    CREATE TABLE IF NOT EXISTS astramind.bronze.documents
    (
        doc_id STRING,
        file_name STRING,
        doc_type STRING,
        source_domain STRING,
        raw_text STRING,
        ingestion_timestamp TIMESTAMP
    )
    Using DELTA
""")

# COMMAND ----------

display(
    spark.sql(
        "SELECT * FROM astramind.bronze.documents"
    )
)

# COMMAND ----------

