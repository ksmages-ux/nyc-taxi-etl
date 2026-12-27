-- 1
CREATE SCHEMA IF NOT EXISTS workspace.taxi_dev_landing;
CREATE SCHEMA IF NOT EXISTS workspace.taxi_dev_bronze;
CREATE SCHEMA IF NOT EXISTS workspace.taxi_dev_silver;
CREATE SCHEMA IF NOT EXISTS workspace.taxi_dev_gold;

-- 2
CREATE VOLUME IF NOT EXISTS workspace.taxi_dev_landing.raw_files;
CREATE VOLUME IF NOT EXISTS workspace.taxi_dev_landing.etl_metadata;