# Databricks notebook source
# MAGIC %md
# MAGIC ## Python Validation

# COMMAND ----------

display(spark.range(2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Lake Validation

# COMMAND ----------

df = spark.range(100)

df.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable("astramind.bronze.test_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spark SQL Validation

# COMMAND ----------

display(
    spark.sql(
        "select * from astramind.bronze.test_table limit 5"
    )
)

# COMMAND ----------

