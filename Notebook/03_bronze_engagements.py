# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuring Source and Target

# COMMAND ----------

source_path = "/Volumes/socialpulse_data_platform/rawdata/source_files/engagements.csv"
target_table = "socialpulse_data_platform.bronze.bronze_engagements"
print("Source:", source_path)
print("Target:", target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading Dataset

# COMMAND ----------

df_bronze_engagements = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "PERMISSION")
    .load(source_path)
)
display(df_bronze_engagements)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ingesting Metadata

# COMMAND ----------

from pyspark.sql.functions import current_date, current_timestamp, col
df_bronze_engagement = (
    df_bronze_engagements
    .withColumn("load_date", current_date())
    .withColumn("ingested_at", current_timestamp())
    .withColumn("source_file", col("_metadata.file_path"))
)
display(df_bronze_engagement)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing to Target Silver table

# COMMAND ----------

(
    df_bronze_engagement.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validating

# COMMAND ----------

bronze_engagements = (
    spark.read
    .format("delta")
    .table(target_table)
)
print("Total records:",bronze_engagements.count())

# COMMAND ----------

