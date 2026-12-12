# Databricks notebook source
# MAGIC %md
# MAGIC ### Reading Silver Tables

# COMMAND ----------

df_silver_users = spark.table("socialpulse_data_platform.silver.silver_users")
df_silver_posts = spark.table("socialpulse_data_platform.silver.silver_posts")
df_silver_engagements = spark.table("socialpulse_data_platform.silver.silver_engagements")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validating Data

# COMMAND ----------

print("Silver Users:", df_silver_users.count())
print("Silver Posts:", df_silver_posts.count())
print("Silver Engagements:", df_silver_engagements.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Importing PySpark Functions

# COMMAND ----------

from pyspark.sql.functions import(
    col,
    to_date,
    count,
    countDistinct,
    sum as spark_sum,
    avg,
    round as spark_round,
    desc,
    row_number,
    current_timestamp
)
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prepare Enriched Engagement Data

# COMMAND ----------

df_enriched = (
    df_silver_engagements.alias("e")
    .join(
        df_silver_posts.alias("p"),
        col("e.post_id") == col("p.post_id"),
        "inner"
    )

    .select(
        col("e.engagement_id"),
        col("e.user_id"),
        col("e.post_id"),
        col("e.engagement_type"),
        col("e.engagement_timestamp"),
        col("e.device_type"),
        col("e.watch_seconds"),
        col("p.platform"),
        col("p.content_category"),
        col("p.post_type"),
        col("p.is_sponsored")
    )
)
print("Enriched records:", df_enriched.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Daily Active Users

# COMMAND ----------

df_gold_dau = (
    df_enriched
    .withColumn(
        "activity_date",
        to_date(col("engagement_timestamp"))
    )
    .groupBy("activity_date")
    .agg(
        countDistinct("user_id").alias("daily_active_users"),
        count("engagement_id").alias("total_engagements"),
        spark_round(
            avg("watch_seconds"), 2
        ).alias("avg_watch_seconds")
    )
    .withColumn(
        "_gold_created_at",
        current_timestamp()
    )
    .orderBy("activity_date")
)

display(df_gold_dau)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Platform Performance

# COMMAND ----------

df_gold_platform = (
    df_enriched
    .groupBy("platform")
    .agg(
        count("engagement_id").alias("total_engagements"),
        countDistinct("user_id").alias("unique_users"),
        countDistinct("post_id").alias("active_posts"),
        spark_round(
            avg("watch_seconds"), 2
        ).alias("avg_watch_seconds")
    )
    .withColumn(
        "_gold_created_at",
        current_timestamp()
    )
    .orderBy(desc("total_engagements"))
)

display(df_gold_platform)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Content Category Performance

# COMMAND ----------

df_gold_content = (
    df_enriched
    .groupBy("content_category")
    .agg(
        count("engagement_id").alias("total_engagements"),
        countDistinct("user_id").alias("unique_users"),
        countDistinct("post_id").alias("total_posts"),
        spark_round(
            avg("watch_seconds"), 2
        ).alias("avg_watch_seconds"),
        spark_sum("watch_seconds").alias("total_watch_seconds")
    )
    .withColumn(
        "_gold_created_at",
        current_timestamp()
    )
    .orderBy(desc("total_engagements"))
)

display(df_gold_content)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Top Engaging Posts

# COMMAND ----------

df_gold_posts = (
    df_enriched
    .groupBy(
        "post_id",
        "platform",
        "content_category",
        "post_type",
        "is_sponsored"
    )
    .agg(
        count("engagement_id").alias("total_engagements"),
        countDistinct("user_id").alias("unique_users"),
        spark_sum("watch_seconds").alias("total_watch_seconds"),
        spark_round(
            avg("watch_seconds"), 2
        ).alias("avg_watch_seconds")
    )
)

window_spec = (
    Window
    .partitionBy("content_category")
    .orderBy(
        desc("total_engagements"),
        col("post_id")
    )
)

df_gold_posts = (
    df_gold_posts
    .withColumn(
        "category_rank",
        row_number().over(window_spec)
    )
    .withColumn(
        "_gold_created_at",
        current_timestamp()
    )
    .orderBy("content_category", "category_rank")
)

display(df_gold_posts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write to Gold Delta Tables

# COMMAND ----------

gold_dau_table = "socialpulse_data_platform.gold.gold_daily_active_users"
gold_platform_table = "socialpulse_data_platform.gold.gold_platform_performance"
gold_content_table = "socialpulse_data_platform.gold.gold_content_performance"
gold_posts_table = "socialpulse_data_platform.gold.gold_top_posts"

# COMMAND ----------

df_gold_dau.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(gold_dau_table)


df_gold_platform.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(gold_platform_table)


df_gold_content.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(gold_content_table)


df_gold_posts.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(gold_posts_table)

print("All Gold tables created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Gold Tables

# COMMAND ----------

gold_tables = [
    gold_dau_table,
    gold_platform_table,
    gold_content_table,
    gold_posts_table
]

for table_name in gold_tables:

    df = spark.table(table_name)

    print(
        table_name,
        " | Rows:",
        df.count()
    )

    display(df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Business Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM Socialpulse_data_platform.gold.gold_daily_active_users
# MAGIC ORDER BY activity_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM Socialpulse_data_platform.gold.gold_platform_performance
# MAGIC ORDER BY total_engagements DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM Socialpulse_data_platform.gold.gold_content_performance
# MAGIC ORDER BY total_engagements DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM Socialpulse_data_platform.gold.gold_top_posts
# MAGIC WHERE category_rank <= 5
# MAGIC ORDER BY content_category, category_rank;

# COMMAND ----------

