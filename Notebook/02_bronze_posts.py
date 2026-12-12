# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuring Source and Target

# COMMAND ----------

source_path = "/Volumes/socialpulse_data_platform/rawdata/source_files/posts.csv"
target_table = "socialpulse_data_platform.bronze.bronze_posts"
print("Source:", source_path)
print("Target:", target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading Dataset

# COMMAND ----------

df_posts = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "PERMISSION")
    .load(source_path)
)
display(df_posts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ingesting Metadata

# COMMAND ----------

from pyspark.sql.functions import current_date, current_timestamp, col
df_bronze_posts = (
    df_posts
    .withColumn("load_date", current_date())
    .withColumn("ingested_at", current_timestamp())
    .withColumn("source_file", col("_metadata.file_path"))
)
display(df_bronze_posts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing to Target Silver table

# COMMAND ----------

(
    df_bronze_posts.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validating

# COMMAND ----------

bronze_posts = (
    spark.read
    .format("delta")
    .table(target_table)
)
print("Total records:", bronze_posts.count())

# COMMAND ----------

