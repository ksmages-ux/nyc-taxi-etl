# Databricks notebook source
# =============================================================================
# Project       : NYC Taxi ETL
# Script        : bronze_ingestion.py
# Purpose       : Incrementally ingest NYC Taxi Parquet files into Bronze Delta
#
# Environments  : DEV / STAGING
# Source        : Unity Catalog Volume
# Target        : Unity Catalog Managed Delta Table
# Ingestion     : Databricks Auto Loader
# Trigger       : AvailableNow
#
# =============================================================================


# COMMAND ----------
# MAGIC %md
# MAGIC # NYC Taxi ETL - Bronze Ingestion
# MAGIC
# MAGIC This notebook incrementally loads Parquet files into a Bronze
# MAGIC Delta table using Databricks Auto Loader.
# MAGIC
# MAGIC **Features**
# MAGIC - Incremental file discovery
# MAGIC - Schema evolution
# MAGIC - Checkpoint-based recovery
# MAGIC - Source file traceability
# MAGIC - Environment-specific configuration


# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Environment Configuration


# COMMAND ----------

from pyspark.sql.functions import (
    col,
    current_timestamp
)

# Environment parameter
dbutils.widgets.dropdown(
    "environment",
    "dev",
    ["dev", "staging"],
    "Target Environment"
)

environment = dbutils.widgets.get("environment").lower()

if environment not in ["dev", "staging"]:
    raise ValueError(
        f"Unsupported environment: {environment}"
    )

catalog_name = "workspace"

landing_schema = f"taxi_{environment}_landing"
bronze_schema = f"taxi_{environment}_bronze"

# Source Volume
source_path = (
    f"/Volumes/{catalog_name}/"
    f"{landing_schema}/raw_files/yellow_taxi"
)

# Auto Loader schema metadata
schema_path = (
    f"/Volumes/{catalog_name}/"
    f"{landing_schema}/etl_metadata/"
    "bronze_autoloader/schema"
)

# Auto Loader checkpoint
checkpoint_path = (
    f"/Volumes/{catalog_name}/"
    f"{landing_schema}/etl_metadata/"
    "bronze_autoloader/checkpoint"
)

# Target Bronze table
bronze_table = (
    f"{catalog_name}.{bronze_schema}.taxi_trips"
)

print("=" * 65)
print("NYC TAXI ETL - BRONZE INGESTION")
print("=" * 65)

print(f"Environment : {environment.upper()}")
print(f"Source      : {source_path}")
print(f"Schema      : {schema_path}")
print(f"Checkpoint  : {checkpoint_path}")
print(f"Target      : {bronze_table}")

print("=" * 65)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Validate Source Directory


# COMMAND ----------

source_files = dbutils.fs.ls(source_path)

parquet_files = [
    file for file in source_files
    if file.name.lower().endswith(".parquet")
]

print(f"Parquet files currently available: {len(parquet_files)}")

for file in parquet_files:
    print(
        f"{file.name} | "
        f"{file.size / (1024 * 1024):.2f} MB"
    )

if not parquet_files:
    raise FileNotFoundError(
        f"No Parquet files found in {source_path}"
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Define Auto Loader Streaming Source


# COMMAND ----------

bronze_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option(
        "cloudFiles.format",
        "parquet"
    )
    .option(
        "cloudFiles.schemaLocation",
        schema_path
    )
    .option(
        "cloudFiles.schemaEvolutionMode",
        "addNewColumns"
    )
    .load(source_path)

    # Capture file-level metadata
    .withColumn(
        "_source_file",
        col("_metadata.file_name")
    )
    .withColumn(
        "_source_file_path",
        col("_metadata.file_path")
    )
    .withColumn(
        "_source_file_modification_time",
        col("_metadata.file_modification_time")
    )
    .withColumn(
        "_ingestion_timestamp",
        current_timestamp()
    )
)

print("Auto Loader streaming source initialized.")

bronze_stream_df.printSchema()


# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Execute Incremental Bronze Ingestion


# COMMAND ----------

query = (
    bronze_stream_df.writeStream

    # Append only new records
    .format("delta")
    .outputMode("append")

    # Process currently available files and stop
    .trigger(availableNow=True)

    # Preserve processing progress
    .option(
        "checkpointLocation",
        checkpoint_path
    )

    # Allow target Delta table schema to evolve
    .option(
        "mergeSchema",
        "true"
    )

    # Write to managed Delta table
    .toTable(bronze_table)
)

# Wait until ingestion finishes
query.awaitTermination()

print("Bronze ingestion completed.")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Inspect Streaming Execution Metrics


# COMMAND ----------

progress = query.lastProgress

if progress:

    print("Streaming Execution Summary")
    print("-" * 65)

    print(
        f"Batch ID       : {progress.get('batchId')}"
    )

    print(
        f"Input Rows     : {progress.get('numInputRows')}"
    )

    print(
        f"Duration (ms)  : {progress.get('durationMs')}"
    )

else:

    print(
        "No streaming progress information available."
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Validate Bronze Table


# COMMAND ----------

bronze_df = spark.table(bronze_table)

total_rows = bronze_df.count()

print(f"Bronze Table: {bronze_table}")
print(f"Total Records: {total_rows:,}")

display(
    bronze_df.limit(10)
)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Validate Ingestion by Source File


# COMMAND ----------

file_summary_df = spark.sql(
    f"""
    SELECT
        _source_file,
        COUNT(*) AS rows_loaded,
        MIN(_ingestion_timestamp) AS first_ingestion_time,
        MAX(_ingestion_timestamp) AS last_ingestion_time
    FROM {bronze_table}
    GROUP BY _source_file
    ORDER BY _source_file
    """
)

display(file_summary_df)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Inspect Delta Table Metadata


# COMMAND ----------

display(
    spark.sql(
        f"DESCRIBE DETAIL {bronze_table}"
    )
)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Inspect Delta Table History


# COMMAND ----------

display(
    spark.sql(
        f"DESCRIBE HISTORY {bronze_table}"
    )
)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 10. Final Execution Summary


# COMMAND ----------

print("=" * 65)
print("BRONZE INGESTION EXECUTION COMPLETED")
print("=" * 65)

print(f"Environment : {environment.upper()}")
print(f"Target      : {bronze_table}")
print(f"Total Rows  : {total_rows:,}")

print("=" * 65)