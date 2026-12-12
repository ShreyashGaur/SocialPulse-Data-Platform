# Databricks notebook source
# MAGIC %md
# MAGIC ### Reading Bronze Tables

# COMMAND ----------

df_bronze_users = spark.table("socialpulse_data_platform.bronze.bronze_users")
df_bronze_posts = spark.table("socialpulse_data_platform.bronze.bronze_posts")
df_bronze_engagements = spark.table("socialpulse_data_platform.bronze.bronze_engagements")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validating Data

# COMMAND ----------

print("Users:", df_bronze_users.count())
print("Posts:", df_bronze_posts.count())
print("Engagements:", df_bronze_engagements.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Importing PySpark Functions

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    upper,
    initcap,
    when,
    to_date,
    to_timestamp,
    current_timestamp,
    count,
    countDistinct,
    row_number,
    desc,
    sum as spark_sum,
    avg,
    round as spark_round
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning User

# COMMAND ----------

df_bronze_users.printSchema()

# COMMAND ----------

df_silver_users = (
    df_bronze_users

    #Remove unwanted space:
    .withColumn("user_id", trim(col("user_id")))
    .withColumn("username", lower(trim(col("username"))))
    .withColumn("display_name", trim(col("display_name")))
    .withColumn("city", initcap(trim(col("city"))))
    .withColumn("state", initcap(trim(col("state"))))
    .withColumn("user_type", initcap(trim(col("user_type"))))
    
    #Standardize Platform values:
    .withColumn("primary_platform", when(lower(trim(col("primary_platform"))) == "x", "X").otherwise(initcap(trim(col("primary_platform")))))

    #Convert Data types:
    .withColumn("signup_date", to_date(col("signup_date")))
    .withColumn("is_active", lower(trim(col("is_active"))).cast("boolean"))

    #Remove invalid record:
    .filter(
        col("user_id").isNotNull() & (col("user_id") != "") &
        col("username").isNotNull() & (col("username") != "") &
        col("signup_date").isNotNull()
    )

    #Drop duplicate users:
    .dropDuplicates(["user_id"])

    #Silver metadata:
    .withColumn("_silver_processed_at", current_timestamp())
)

# COMMAND ----------

print("Users:", df_silver_users.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning Posts:

# COMMAND ----------

df_bronze_posts.printSchema()

# COMMAND ----------

df_silver_posts = (
    df_bronze_posts

    #Removve unwanted space:
    .withColumn("post_id", trim(col("post_id")))
    .withColumn("user_id", trim(col("user_id")))
    .withColumn("platform", trim(col("platform")))
    .withColumn("content_category", initcap(trim(col("content_category"))))
    .withColumn("post_text", trim(col("post_text")))
    .withColumn("post_type", initcap(trim(col("post_type"))))
    .withColumn("visibility", initcap(trim(col("visibility"))))

    #Standardize platform:
    .withColumn("platform", when(lower(col("platform")) == "x", "X").otherwise(initcap(col("platform"))))

    #Convvert data types:
    .withColumn("published_date", to_date(col("published_date")))
    .withColumn("is_sponsored", lower(trim(col("is_sponsored"))).cast("boolean"))

    #Remove invalid records:
    .filter(
        col("post_id").isNotNull() & (col("post_id") != "") &
        col("user_id").isNotNull() & (col("user_id") != "") &
        col("published_date").isNotNull()
    )

    #Drop duplicate posts:
    .dropDuplicates(["post_id"])

    #Silver Metadate:
    .withColumn("_silver_processed_at", current_timestamp())
)

# COMMAND ----------

print("Posts:", df_silver_posts.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning Engagements:

# COMMAND ----------

df_bronze_engagements.printSchema()

# COMMAND ----------

df_silver_engagements = (
    df_bronze_engagements

    #Remove unwanted space
    .withColumn("engagement_id", trim(col("engagement_id")))
    .withColumn("post_id", trim(col("post_id")))
    .withColumn("user_id", trim(col("user_id")))
    .withColumn("engagement_type", initcap(trim(col("engagement_type"))))
    .withColumn("device_type", initcap(trim(col("device_type"))))

    #Convert data types:
    .withColumn("engagement_timestamp", to_timestamp(col("engagement_timestamp"), "yyy-MM-dd HH:mm:ss"))
    .withColumn("watch_seconds", col("watch_seconds").cast("integer"))

    #Remove invalid records:
    .filter(
        col("engagement_id").isNotNull() & (col("engagement_id") != "") &
        col("post_id").isNotNull() & (col("post_id") != "") &
        col("user_id").isNotNull() & (col("user_id") != "") &
        col("engagement_timestamp").isNotNull() &
        col("watch_seconds").isNotNull() & (col("watch_seconds") >= 0)
    )

    #Drop duplicate engagements:
    .dropDuplicates(["engagement_id"])

    #Silver Metadata:
    .withColumn("_silver_processed_at", current_timestamp())
)

# COMMAND ----------

print("Engagement:", df_silver_engagements.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Referential Integrity Validation

# COMMAND ----------

# MAGIC %md
# MAGIC #### Validate post authors

# COMMAND ----------

invalid_post_authors = (
    df_silver_posts.alias("p")
    .join(
        df_silver_users.alias("u"),
        col("p.user_id") == col("u.user_id"),
        "left_anti"
    )
)
print("Posts with inalid authos:", invalid_post_authors.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Remove invalid posts

# COMMAND ----------

invalid_silver_posts = (
    df_silver_posts.alias("p")
    .join(
        df_silver_users.select("user_id").alias("u"),
        col("p.user_id") == col("u.user_id"),
        "left_semi"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Validate engagement references

# COMMAND ----------

invalid_engagements = (
    df_silver_engagements.alias("e")
    .join(
        df_silver_posts.select("post_id").alias("p"),
        col("e.post_id") == col("p.pot_id"),
        "left_anti"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Remove engagements with invalid posts

# COMMAND ----------

df_silver_engagements = (
    df_silver_engagements.alias("e")
    .join(
        df_silver_posts.select("post_id").alias("p"),
        col("e.post_id") == col("p.post_id"),
        "left_semi"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Validate user references

# COMMAND ----------

invalid_engagement_users = (
    df_silver_engagements.alias("e")
    .join(
        df_silver_users.select("user_id").alias("u"),
        col("e.user_id") == col("u.user_id"),
        "left_anti"
    )
)
print(
    "Engagements with invalid users:",
    invalid_engagement_users.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Remove invalid user references

# COMMAND ----------

df_silver_engagements = (
    df_silver_engagements.alias("e")
    .join(
        df_silver_users.select("user_id").alias("u"),
        col("e.user_id") == col("u.user_id"),
        "left_semi"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join Users, Posts, and Engagements

# COMMAND ----------

df_enriched = (
    df_silver_engagements.alias("e")

    .join(
        df_silver_users.alias("u"),
        col("e.user_id") == col("u.user_id"),
        "inner"
    )

    .join(
        df_silver_posts.alias("p"),
        col("e.post_id") == col("p.post_id"),
        "inner"
    )

    .select(
        col("e.engagement_id"),
        col("e.engagement_type"),
        col("e.engagement_timestamp"),
        col("e.device_type"),
        col("e.watch_seconds"),

        col("u.user_id"),
        col("u.username"),
        col("u.state"),
        col("u.user_type"),

        col("p.post_id"),
        col("p.platform"),
        col("p.content_category"),
        col("p.post_type"),
        col("p.published_date"),
        col("p.user_id").alias("post_author_id")
    )
)

# COMMAND ----------

print("Enriched records:", df_enriched.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Aggregations and Window Functions

# COMMAND ----------

# MAGIC %md
# MAGIC #### Total engagements per post

# COMMAND ----------

df_post_aggregates = (
    df_enriched

    .groupBy("post_id", "content_category", "platform")
    .agg(
        count("engagement_id").alias("total_engagements"),
        countDistinct("user_id").alias("unique_users"),
        spark_sum("watch_seconds").alias("total_watch_seconds"),
        spark_round(avg("watch_seconds"), 2).alias("avg_watch_seconds")
    )
)
display(df_post_aggregates)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Rank posts within each content category

# COMMAND ----------

from pyspark.sql.window import Window

window_spec = Window.partitionBy("content_category").orderBy(col("total_engagements"))

df_ranked_posts = (
    df_post_aggregates
    .withColumn("post_rank", 
        row_number().over(window_spec))
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### User engagement summary

# COMMAND ----------

df_user_aggregates = (
    df_enriched
    .groupBy("user_id", "username", "state")
    .agg(
        count("engagement_id").alias("total_activities"),
        countDistinct("post_id").alias("posts_interacted"),
        spark_sum("watch_seconds").alias("total_watch_seconds")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Ranking users by their activity

# COMMAND ----------

user_window = Window.orderBy(
    desc("total_activities"),
    col("user_id")
)
df_ranked_users = (
    df_user_aggregates
    .withColumn(
        "user_rank",
        row_number().over(user_window)
    )
)
display(df_ranked_users)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing Silver Delta Tables

# COMMAND ----------

(
    df_silver_users.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("socialpulse_data_platform.silver.silver_users")
)

(
    df_silver_posts.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("socialpulse_data_platform.silver.silver_posts")
)

(
    df_silver_engagements.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("socialpulse_data_platform.silver.silver_engagements")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Silver Tables

# COMMAND ----------

print("Silver User:", spark.table("socialpulse_data_platform.silver.silver_users").count())
print("Silver Posts:", spark.table("socialpulse_data_platform.silver.silver_posts").count())
print("Silver Engagements:", spark.table("socialpulse_data_platform.silver.silver_engagements").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Duplicate IDs

# COMMAND ----------

print(
    "Duplicate users:",
    spark.table("socialpulse_data_platform.silver.silver_users")
    .groupBy("user_id")
    .count()
    .filter(col("count")>1)
    .count()
)

print(
    "Duplicate posts:",
    spark.table("socialpulse_data_platform.silver.silver_posts")
    .groupBy("post_id")
    .count()
    .filter(col("count")>1)
    .count()
)

print(
    "Duplicate engagements:",
    spark.table("socialpulse_data_platform.silver.silver_engagements")
    .groupBy("engagement_id")
    .count()
    .filter(col("count")>1)
    .count()
)

# COMMAND ----------


