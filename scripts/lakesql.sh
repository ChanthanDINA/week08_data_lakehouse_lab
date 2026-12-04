#!/usr/bin/env bash
# Spark SQL shell pre-configured for the lab's Iceberg catalog "lake".
# Usage (inside the container):
#   bash /workspace/scripts/lakesql.sh                      # interactive prompt, end statements with ;
#   bash /workspace/scripts/lakesql.sh -e "SHOW TABLES IN lake.silver;"
#   bash /workspace/scripts/lakesql.sh -f /workspace/scripts/student_queries.sql
set -euo pipefail

# spark-sql writes a small Derby metastore (metastore_db/, derby.log) into the
# current directory; keep it out of the project folder.
cd /tmp

exec spark-sql -S \
  --master "local[2]" \
  --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  "$@"
