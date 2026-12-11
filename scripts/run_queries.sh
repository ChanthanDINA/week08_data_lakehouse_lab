#!/usr/bin/env bash
# Runs the five business queries in run_queries.py against the lab's Iceberg tables.
# Usage (inside the container): bash /workspace/scripts/run_queries.sh
set -euo pipefail

spark-submit \
  --master "local[2]" \
  --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  /workspace/scripts/run_queries.py
