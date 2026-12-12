# Databricks notebook source
# MAGIC %md
# MAGIC ## Import Libraries

# COMMAND ----------

from pyspark.sql.functions import col, count, countDistinct

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configure Tables

# COMMAND ----------

# Catalog
catalog = "socialpulse_data_platform"

# Bronze tables
bronze_users = f"{catalog}.bronze.bronze_users"
bronze_posts = f"{catalog}.bronze.bronze_posts"
bronze_engagements = f"{catalog}.bronze.bronze_engagements"

# Silver tables
silver_users = f"{catalog}.silver.silver_users"
silver_posts = f"{catalog}.silver.silver_posts"
silver_engagements = f"{catalog}.silver.silver_engagements"

# Gold tables
gold_dau = f"{catalog}.gold.gold_daily_active_users"
gold_platform = f"{catalog}.gold.gold_platform_performance"
gold_content = f"{catalog}.gold.gold_content_performance"
gold_posts = f"{catalog}.gold.gold_top_posts"

print("Configuration completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze & Silver Row Count Validation

# COMMAND ----------

tables_to_check = [
    ("bronze_users", bronze_users, 1000),
    ("bronze_posts", bronze_posts, 500),
    ("bronze_engagements", bronze_engagements, 12000),

    ("silver_users", silver_users, 1000),
    ("silver_posts", silver_posts, 500),
    ("silver_engagements", silver_engagements, 12000)
]

row_count_results = []

for name, table_name, expected_count in tables_to_check:

    actual_count = spark.table(table_name).count()

    status = (
        "PASS" if actual_count == expected_count
        else "FAIL"
    )

    row_count_results.append((
        name,
        actual_count,
        expected_count,
        status
    ))

row_count_columns = [
    "table_name",
    "actual_count",
    "expected_count",
    "status"
]

df_row_count_report = spark.createDataFrame(
    row_count_results,
    row_count_columns
)

display(df_row_count_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Null Value Validation

# COMMAND ----------

required_columns = {
    bronze_users: ["user_id"],
    bronze_posts: ["post_id", "user_id"],
    bronze_engagements: ["engagement_id", "post_id", "user_id"],

    silver_users: ["user_id"],
    silver_posts: ["post_id", "user_id"],
    silver_engagements: ["engagement_id", "post_id", "user_id"]
}

null_results = []

for table_name, columns in required_columns.items():

    df = spark.table(table_name)

    for column_name in columns:

        null_count = df.filter(
            col(column_name).isNull()
        ).count()

        status = "PASS" if null_count == 0 else "FAIL"

        null_results.append((
            table_name.split(".")[-1],
            column_name,
            null_count,
            status
        ))

null_columns = [
    "table_name",
    "column_name",
    "null_count",
    "status"
]

df_null_report = spark.createDataFrame(
    null_results,
    null_columns
)

display(df_null_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Duplicate Record Validation

# COMMAND ----------

primary_keys = {
    bronze_users: "user_id",
    bronze_posts: "post_id",
    bronze_engagements: "engagement_id",

    silver_users: "user_id",
    silver_posts: "post_id",
    silver_engagements: "engagement_id"
}

duplicate_results = []

for table_name, primary_key in primary_keys.items():

    df = spark.table(table_name)

    total_rows = df.count()

    distinct_rows = (
        df.select(primary_key)
        .distinct()
        .count()
    )

    duplicate_count = total_rows - distinct_rows

    status = (
        "PASS" if duplicate_count == 0
        else "FAIL"
    )

    duplicate_results.append((
        table_name.split(".")[-1],
        primary_key,
        duplicate_count,
        status
    ))

duplicate_columns = [
    "table_name",
    "primary_key",
    "duplicate_count",
    "status"
]

df_duplicate_report = spark.createDataFrame(
    duplicate_results,
    duplicate_columns
)

display(df_duplicate_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Referential Integrity Validation

# COMMAND ----------

users_df = spark.table(silver_users)
posts_df = spark.table(silver_posts)
engagements_df = spark.table(silver_engagements)

# Invalid post authors
invalid_post_users = (
    posts_df
    .join(
        users_df.select("user_id"),
        "user_id",
        "left_anti"
    )
    .count()
)

# Invalid engagement users
invalid_engagement_users = (
    engagements_df
    .join(
        users_df.select("user_id"),
        "user_id",
        "left_anti"
    )
    .count()
)

# Invalid engagement posts
invalid_engagement_posts = (
    engagements_df
    .join(
        posts_df.select("post_id"),
        "post_id",
        "left_anti"
    )
    .count()
)

referential_results = [
    ("Post Author", invalid_post_users),
    ("Engagement User", invalid_engagement_users),
    ("Engagement Post", invalid_engagement_posts)
]

referential_report = []

for check_name, invalid_count in referential_results:

    status = "PASS" if invalid_count == 0 else "FAIL"

    referential_report.append((
        check_name,
        invalid_count,
        status
    ))

referential_columns = [
    "relationship",
    "invalid_records",
    "status"
]

df_referential_report = spark.createDataFrame(
    referential_report,
    referential_columns
)

display(df_referential_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Validaity Validation

# COMMAND ----------

# Negative watch seconds
negative_watch = (
    engagements_df
    .filter(col("watch_seconds") < 0)
    .count()
)

# Missing engagement timestamps
missing_timestamp = (
    engagements_df
    .filter(col("engagement_timestamp").isNull())
    .count()
)

# Empty user IDs
empty_user_ids = (
    users_df
    .filter(
        col("user_id").isNull() |
        (col("user_id") == "")
    )
    .count()
)

validity_results = [
    ("Negative Watch Seconds", negative_watch),
    ("Missing Engagement Timestamps", missing_timestamp),
    ("Empty User IDs", empty_user_ids)
]

validity_report = []

for check_name, invalid_count in validity_results:

    status = "PASS" if invalid_count == 0 else "FAIL"

    validity_report.append((
        check_name,
        invalid_count,
        status
    ))

validity_columns = [
    "check_name",
    "invalid_records",
    "status"
]

df_validity_report = spark.createDataFrame(
    validity_report,
    validity_columns
)

display(df_validity_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer Validation

# COMMAND ----------

gold_tables = [
    gold_dau,
    gold_platform,
    gold_content,
    gold_posts
]

gold_results = []

for table_name in gold_tables:

    actual_count = spark.table(table_name).count()

    status = "PASS" if actual_count > 0 else "FAIL"

    gold_results.append((
        table_name.split(".")[-1],
        actual_count,
        status
    ))

gold_columns = [
    "table_name",
    "row_count",
    "status"
]

df_gold_report = spark.createDataFrame(
    gold_results,
    gold_columns
)

display(df_gold_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Consolidated Data Quality Report

# COMMAND ----------

from pyspark.sql.functions import lit, col

# Row count report
df1 = df_row_count_report.select(
    lit("Row Count").alias("check_type"),
    col("table_name"),
    col("status")
)

# Null report
df2 = df_null_report.select(
    lit("Null Check").alias("check_type"),
    col("table_name"),
    col("status")
)

# Duplicate report
df3 = df_duplicate_report.select(
    lit("Duplicate Check").alias("check_type"),
    col("table_name"),
    col("status")
)

# Referential integrity report
df4 = df_referential_report.select(
    lit("Referential Integrity").alias("check_type"),
    col("relationship").alias("table_name"),
    col("status")
)

# Data validity report
df5 = df_validity_report.select(
    lit("Data Validity").alias("check_type"),
    col("check_name").alias("table_name"),
    col("status")
)

# Gold report
df6 = df_gold_report.select(
    lit("Gold Validation").alias("check_type"),
    col("table_name"),
    col("status")
)

# Combine all reports
df_final_report = (
    df1
    .unionByName(df2)
    .unionByName(df3)
    .unionByName(df4)
    .unionByName(df5)
    .unionByName(df6)
)

display(
    df_final_report.orderBy(
        "status",
        "check_type",
        "table_name"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Data Quality Report

# COMMAND ----------

quality_report_table = (
    "Socialpulse_data_platform.gold.data_quality_results"
)

df_final_report.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(quality_report_table)

print("Data Quality Report saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Overall Pass / Fail Status

# COMMAND ----------

total_checks = df_final_report.count()

failed_checks = (
    df_final_report
    .filter(col("status") == "FAIL")
    .count()
)

passed_checks = total_checks - failed_checks

print("================================")
print("DATA QUALITY SUMMARY")
print("================================")

print("Total Checks:", total_checks)
print("Passed Checks:", passed_checks)
print("Failed Checks:", failed_checks)

if failed_checks == 0:
    print("OVERALL STATUS: PASS")
else:
    print("OVERALL STATUS: FAIL")
    raise Exception(
        f"Data Quality Failed: {failed_checks} checks failed"
    )

# COMMAND ----------

