%python
base_path = "/Volumes/workspace/taxi_dev_landing"

dbutils.fs.mkdirs(
    f"{base_path}/raw_files/yellow_taxi"
)

dbutils.fs.mkdirs(
    f"{base_path}/etl_metadata/bronze_autoloader/checkpoint"
)

dbutils.fs.mkdirs(
    f"{base_path}/etl_metadata/bronze_autoloader/schema"
)