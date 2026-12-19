# Databricks notebook source
# MAGIC %md
# MAGIC ## Install dependency

# COMMAND ----------

# MAGIC %pip install beautifulsoup4

# COMMAND ----------

# MAGIC %md
# MAGIC ## Restart Python

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import libraries

# COMMAND ----------

from bs4 import BeautifulSoup
import uuid
from pyspark.sql import Row
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## HTML extraction function

# COMMAND ----------

def extract_text_from_html(path):

    html = dbutils.fs.head(
        path,
        5000000
    )

    soup = BeautifulSoup(
        html,
        "html.parser"
    )

    text = soup.get_text(
        separator= "\n",
        strip= True
    )

    return text

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metadata function

# COMMAND ----------

def create_metadata(
    file_name,
    source_domain):
    return{
        "doc_id": str(uuid.uuid4()),
        "file_name": file_name,
        "source_domain": source_domain
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Domains

# COMMAND ----------

domains = [
    "spark",
    "delta",
    "kafka",
    "adf",
    "databricks"
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean Development Tables

# COMMAND ----------

spark.sql(
    "TRUNCATE TABLE astramind.bronze.documents"
)

spark.sql(
    "TRUNCATE TABLE astramind.bronze.doc_registry"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Containers

# COMMAND ----------

documents = []
registry_records = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Ingestion Loop

# COMMAND ----------

for domain in domains:

    folder_path = (
        f"/Volumes/astramind/bronze/raw_documents/{domain}"
    )

    files = dbutils.fs.ls(folder_path)

    for file in files:
        if not file.name.endswith(".html"):
            continue
        print(f"Processing: {file.name}")

        text = extract_text_from_html(file.path)
        metadata = create_metadata(
            file.name,
            domain
        )
        if len(text.strip()) == 0:
            print(f"Skipping Empty File: {file.name}")
            continue

        metadata = create_metadata(file.name, domain)

        documents.append(
            Row(
                doc_id=metadata["doc_id"],
                file_name = file.name,
                doc_type = "html",
                source_domain = domain,
                raw_text = text,
                ingestion_timestamp = datetime.now()
            )
        )

        registry_records.append(
            Row(
                doc_id = metadata["doc_id"],
                file_name = file.name,
                source_domain = domain,
                source_path = file.path,
                ingestion_timestamp = datetime.now()
            )
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Documents DataFrame

# COMMAND ----------

documents_df = spark.createDataFrame(
    documents
)

display(
    documents_df
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Bronze Documents

# COMMAND ----------

documents_df.write.mode("overwrite").saveAsTable("astramind.bronze.documents")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Registry

# COMMAND ----------

registry_df = spark.createDataFrame(
    registry_records
)

display(
    registry_df
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Registry

# COMMAND ----------

registry_df.write.mode("overwrite").saveAsTable("astramind.bronze.document_registry")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation 1

# COMMAND ----------

dispaly(
    spark.sql("""
              SELECT source_domain, COUNT(*) AS document_count FROM astramind.bronze.documents GROUP BY source_domain ORDER BY source_domain
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation 2

# COMMAND ----------

display(
    spark.sql("""
              SELECT file_name, source_domain, LENGTH(raw_text) AS text_length FROM astramind.bronze.documents ORDER BY source_domain
    """)
)

# COMMAND ----------

