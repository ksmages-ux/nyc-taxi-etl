# Databricks notebook source
# =============================================================================
# Project       : NYC Taxi ETL
# Script        : 01_environment_setup.py
# Purpose       : Initialize and validate Unity Catalog objects and storage
#                 directories for the NYC Taxi ETL pipeline.
#
# Environments  : DEV / STAGING
# Technology    : Databricks, Unity Catalog, Python, PySpark
#
# Execution     : Run once during environment setup.
#                 Safe to rerun because CREATE IF NOT EXISTS is used.
# =============================================================================


# COMMAND ----------
# MAGIC %md
# MAGIC # NYC Taxi ETL - Environment Setup
# MAGIC
# MAGIC This notebook initializes the environment required for the
# MAGIC Bronze, Silver, and Gold ETL pipeline.
# MAGIC
# MAGIC **Responsibilities**
# MAGIC - Create Unity Catalog schemas
# MAGIC - Create landing and metadata volumes
# MAGIC - Create required storage directories
# MAGIC - Validate the source Parquet file
# MAGIC - Verify the environment configuration


# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Environment Configuration


# COMMAND ----------

# Environment parameter
# Supported values: dev, staging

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

# Unity Catalog configuration
catalog_name = "workspace"

# Schema names
landing_schema = f"taxi_{environment}_landing"
bronze_schema = f"taxi_{environment}_bronze"
silver_schema = f"taxi_{environment}_silver"
gold_schema = f"taxi_{environment}_gold"

# Volume names
raw_volume = "raw_files"
metadata_volume = "etl_metadata"

# Fully qualified object names
landing_schema_fqn = f"{catalog_name}.{landing_schema}"
bronze_schema_fqn = f"{catalog_name}.{bronze_schema}"
silver_schema_fqn = f"{catalog_name}.{silver_schema}"
gold_schema_fqn = f"{catalog_name}.{gold_schema}"

raw_volume_fqn = f"{landing_schema_fqn}.{raw_volume}"
metadata_volume_fqn = f"{landing_schema_fqn}.{metadata_volume}"

print("=" * 65)
print("NYC TAXI ETL - ENVIRONMENT SETUP")
print("=" * 65)
print(f"Environment : {environment.upper()}")
print(f"Catalog     : {catalog_name}")
print(f"Landing     : {landing_schema_fqn}")
print(f"Bronze      : {bronze_schema_fqn}")
print(f"Silver      : {silver_schema_fqn}")
print(f"Gold        : {gold_schema_fqn}")
print("=" * 65)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Create Unity Catalog Schemas


# COMMAND ----------

schemas = [
    landing_schema_fqn,
    bronze_schema_fqn,
    silver_schema_fqn,
    gold_schema_fqn
]

for schema_name in schemas:

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {schema_name}"
    )

    print(f"Schema verified: {schema_name}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Create Unity Catalog Volumes


# COMMAND ----------

volumes = [
    raw_volume_fqn,
    metadata_volume_fqn
]

for volume_name in volumes:

    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {volume_name}"
    )

    print(f"Volume verified: {volume_name}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Define Storage Paths


# COMMAND ----------

# Landing Volume
landing_base_path = (
    f"/Volumes/{catalog_name}/"
    f"{landing_schema}/{raw_volume}"
)

# Metadata Volume
metadata_base_path = (
    f"/Volumes/{catalog_name}/"
    f"{landing_schema}/{metadata_volume}"
)

# Source data directory
source_path = (
    f"{landing_base_path}/yellow_taxi"
)

# Auto Loader schema metadata
schema_path = (
    f"{metadata_base_path}/"
    "bronze_autoloader/schema"
)

# Auto Loader checkpoint
checkpoint_path = (
    f"{metadata_base_path}/"
    "bronze_autoloader/checkpoint"
)

print("Storage Paths")
print("-" * 65)
print(f"Source     : {source_path}")
print(f"Schema     : {schema_path}")
print(f"Checkpoint : {checkpoint_path}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Create Required Directories


# COMMAND ----------

directories = [
    source_path,
    schema_path,
    checkpoint_path
]

for directory in directories:

    dbutils.fs.mkdirs(directory)

    print(f"Directory verified: {directory}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Verify Unity Catalog Schemas


# COMMAND ----------

schemas_df = spark.sql(
    f"SHOW SCHEMAS IN {catalog_name}"
)

display(
    schemas_df.filter(
        f"databaseName LIKE 'taxi_{environment}_%'"
    )
)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Verify Unity Catalog Volumes


# COMMAND ----------

volumes_df = spark.sql(
    f"SHOW VOLUMES IN {landing_schema_fqn}"
)

display(volumes_df)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Verify Landing Directory


# COMMAND ----------

landing_files = dbutils.fs.ls(source_path)

print(f"Landing Directory: {source_path}")
print(f"Number of entries: {len(landing_files)}")

for file in landing_files:

    print(
        f"File: {file.name} | "
        f"Size: {file.size:,} bytes"
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Validate January Source File
# MAGIC
# MAGIC This validation is applicable to the initial DEV setup.
# MAGIC STAGING may use a different set of input files.


# COMMAND ----------

if environment == "dev":

    january_file = (
        f"{source_path}/"
        "yellow_tripdata_2026-01.parquet"
    )

    source_files = [
        file.name
        for file in landing_files
    ]

    if "yellow_tripdata_2026-01.parquet" not in source_files:

        raise FileNotFoundError(
            f"January source file not found: {january_file}"
        )

    print("January Parquet file found.")

    # Read source file using Spark
    df_january = spark.read.parquet(january_file)

    # Display schema
    print("January Source Schema:")
    df_january.printSchema()

    # Validate record count
    january_count = df_january.count()

    print(
        f"January Source Record Count: "
        f"{january_count:,}"
    )

    if january_count == 0:

        raise ValueError(
            "January source file contains zero records."
        )

    # Display sample data
    display(df_january.limit(10))

else:

    print(
        "STAGING source validation skipped. "
        "Input files will be validated during ingestion."
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## 10. Verify Target Table Names


# COMMAND ----------

bronze_table = (
    f"{bronze_schema_fqn}.taxi_trips"
)

silver_table = (
    f"{silver_schema_fqn}.taxi_trips"
)

gold_table = (
    f"{gold_schema_fqn}.daily_taxi_metrics"
)

print("Target Delta Tables")
print("-" * 65)

print(f"Bronze : {bronze_table}")
print(f"Silver : {silver_table}")
print(f"Gold   : {gold_table}")

print(
    "\nNote: Tables are not created by this setup script."
)

print(
    "They will be created by the respective ETL scripts."
)


# COMMAND ----------
# MAGIC %md
# MAGIC ## 11. Final Environment Validation


# COMMAND ----------

# Validate required schemas
for schema_name in schemas:

    spark.sql(
        f"DESCRIBE SCHEMA {schema_name}"
    ).collect()

# Validate required volumes
for volume_name in volumes:

    spark.sql(
        f"DESCRIBE VOLUME {volume_name}"
    ).collect()

# Validate directories
for directory in directories:

    dbutils.fs.ls(directory)

print("=" * 65)
print("ENVIRONMENT SETUP COMPLETED SUCCESSFULLY")
print("=" * 65)

print(f"Environment : {environment.upper()}")
print(f"Catalog     : {catalog_name}")

print("\nStorage Configuration")
print(f"Landing     : {source_path}")
print(f"Schema      : {schema_path}")
print(f"Checkpoint  : {checkpoint_path}")

print("\nDelta Tables")
print(f"Bronze      : {bronze_table}")
print(f"Silver      : {silver_table}")
print(f"Gold        : {gold_table}")

print("=" * 65)