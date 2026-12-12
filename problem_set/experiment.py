"""Exercise 7: what do many small files cost, and what does compaction buy?

Run with: bash /workspace/problem_set/experiment.sh [--files 400] [--rows 2000000]
Write down your prediction BEFORE you run it.
"""
import argparse
import shutil
import statistics
import tempfile
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLE = "lake.exp.events"
QUERIES = {
    "full scan": f"SELECT sum(amount) FROM {TABLE}",
    "filter on id": f"SELECT sum(amount) FROM {TABLE} WHERE id BETWEEN 1000 AND 2000",
}


def measure(spark, label, repeats):
    files, size = spark.sql(
        f"SELECT count(*), sum(file_size_in_bytes) FROM {TABLE}.files").first()
    for name, query in QUERIES.items():
        spark.sql(query).collect()  # warm-up, not recorded
        times = []
        for _ in range(repeats):
            start = time.perf_counter()
            spark.sql(query).collect()
            times.append((time.perf_counter() - start) * 1000)
        print(f"{label:<22}{name:<14}{files:>7}{size / 1e6:>10.1f}"
              f"{statistics.median(times):>12.0f}{min(times):>9.0f}{max(times):>9.0f}")


def main():
    parser = argparse.ArgumentParser(prog="experiment.sh")
    parser.add_argument("--files", type=int, default=400)
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--repeats", type=int, default=7)
    args = parser.parse_args()

    work = tempfile.mkdtemp(prefix="ps8_exp_")
    spark = (SparkSession.builder.appName("Week8-Experiment")
             .config("spark.sql.catalog.lake.warehouse", f"file://{work}/warehouse")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql("CREATE NAMESPACE lake.exp")
        # Rows are scattered at random, so every small file covers almost every id.
        (spark.range(args.rows)
         .select("id", (F.rand(8) * 800).alias("amount"), F.sha2(F.col("id").cast("string"), 256)
                 .alias("payload"))
         .repartition(args.files, F.rand(9))
         .writeTo(TABLE).using("iceberg")
         .tableProperty("write.distribution-mode", "none").create())

        print(f"\n{'layout':<22}{'query':<14}{'files':>7}{'MB':>10}"
              f"{'median ms':>12}{'min':>9}{'max':>9}\n" + "-" * 83)
        measure(spark, "1 small files", args.repeats)
        spark.sql("CALL lake.system.rewrite_data_files(table => 'exp.events', "
                  "options => map('target-file-size-bytes', '16777216', 'rewrite-all', 'true'))")
        measure(spark, "2 compacted", args.repeats)
        spark.sql("CALL lake.system.rewrite_data_files(table => 'exp.events', "
                  "strategy => 'sort', sort_order => 'id', "
                  "options => map('target-file-size-bytes', '16777216', 'rewrite-all', 'true'))")
        measure(spark, "3 compacted + sorted", args.repeats)
        print(f"\nSnapshots kept: {spark.table(TABLE + '.snapshots').count()}")
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
