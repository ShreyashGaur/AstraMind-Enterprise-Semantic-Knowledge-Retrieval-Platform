# Databricks notebook source
spark.sql("""
    CREATE TABLE IF NOT EXISTS
    astramind.bronze.doc_registry
    (
        doc_id STRING,
        file_name STRING,
        source_domain STRING,
        source_path STRING,
        ingestion_timestamp TIMESTAMP
    )
    USING DELTA
""")

# COMMAND ----------

spark.sql("""
    SELECT * FROM astramind.bronze.doc_registry
""").display()

# COMMAND ----------

