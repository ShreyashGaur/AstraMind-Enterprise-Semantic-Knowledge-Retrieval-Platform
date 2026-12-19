# Databricks notebook source
# MAGIC %md
# MAGIC ## Creating Source Configuration

# COMMAND ----------

sources = [
    {
        "name": "spark_sql_programming_guide",
        "domain": "spark",
        "url": "https://spark.apache.org/docs/latest/sql-programming-guide.html"
    },
    {
        "name": "spark_structured_streaming_guide",
        "domain": "spark",
        "url": "https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html"
    },
    {
        "name": "delta_lake_introduction",
        "domain": "delta",
        "url": "https://docs.delta.io/latest/delta-intro.html"
    },
    {
        "name": "kafka_design_architecture",
        "domain": "kafka",
        "url": "https://kafka.apache.org/documentation/#design"
    },
    {
        "name": "azure_data_factory_concepts",
        "domain": "adf",
        "url": "https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipelines-activities"
    },
    {
        "name": "databricks_lakehouse_architecture",
        "domain": "databricks",
        "url": "https://docs.databricks.com/en/lakehouse/index.html"
    }
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download Everything

# COMMAND ----------

import requests

for source in sources:

    html = requests.get(
        source["url"],
        timeout=30
    ).text

    target_path = f"/Volumes/astramind/bronze/raw_documents/{source['domain']}/{source['name']}.html"

    dbutils.fs.put(
        target_path,
        html,
        True
    )

    print(
        f"Downloaded -> {source['name']}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate

# COMMAND ----------

display(
    dbutils.fs.ls(
        "/Volumes/astramind/bronze/raw_documents/spark"
    )
)

# COMMAND ----------

