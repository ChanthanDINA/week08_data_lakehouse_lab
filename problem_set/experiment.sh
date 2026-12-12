#!/usr/bin/env bash
# Runs experiment.py with Spark and Iceberg configured. Use inside the lab container.
set -euo pipefail

cd /tmp
LOG=/tmp/ps8_experiment.log
status=0
spark-submit \
  --master "local[2]" \
  --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///tmp/ps8_warehouse \
  /workspace/problem_set/experiment.py "$@" 2>"$LOG" | { grep -v '^:: loading settings' || true; } || status=$?
if [ "$status" -ne 0 ]; then
  echo "Finished with failures. Spark's full log: $LOG"
fi
exit "$status"
