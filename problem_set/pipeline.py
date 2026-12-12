"""Week 8 Problem Set: starter code. This is the only code file you submit.

Read HANDOUT.md first. Replace each `raise NotImplementedError` with your code.
Keep the function names, arguments and output columns: the autograder relies on them.

Check your work (inside the lab container):
    bash /workspace/problem_set/grade.sh                 # everything
    bash /workspace/problem_set/grade.sh --exercise 3    # one exercise
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: F401  (you will need it)
from pyspark.sql.window import Window  # noqa: F401

BRONZE = "lake.bronze.transactions"
SILVER = "lake.silver.transactions"
GOLD = "lake.gold.daily_revenue"

VALID_CURRENCIES = ["USD", "KHR"]


def create_silver_table(spark: SparkSession) -> None:
    """PROVIDED. Creates the empty Silver table. Do not change."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER} (
            transaction_id STRING, customer_id STRING, amount DECIMAL(18,2),
            currency STRING, status STRING, channel STRING,
            event_time TIMESTAMP, updated_at TIMESTAMP)
        USING iceberg PARTITIONED BY (days(event_time))""")


def ingest_bronze(spark: SparkSession, csv_path: str, batch_id: str) -> None:
    """Exercises 1 and 2. Load one CSV delivery into the BRONZE table.

    - Create the namespace and table if they do not exist.
    - Keep every source column as STRING, with its value unchanged.
    - Add _batch_id (STRING), _source_file (STRING), _ingested_at (TIMESTAMP).
    - Idempotent: loading the same batch_id again must not create duplicates.
    - Exercise 2: a later file may contain a NEW column. Add it to the table;
      rows from older batches then read as NULL in that column.
    """
    raise NotImplementedError("Exercises 1 and 2: ingest_bronze")


def split_valid(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Exercise 3. Split Bronze rows into (valid, rejected).

    valid:    exactly the columns of the SILVER table, with those types.
              currency and status are trimmed and upper-cased, ids are trimmed.
              channel is NULL if the input has no such column.
    rejected: all input columns unchanged, plus reject_reason (STRING), which is
              the FIRST rule that fails, in this order:
                MISSING_ID     transaction_id or customer_id is null or blank
                BAD_AMOUNT     amount is not a number, or is <= 0
                BAD_CURRENCY   currency is not in VALID_CURRENCIES after cleaning
                BAD_TIMESTAMP  event_time or updated_at is not a timestamp
    Every input row must appear in exactly one output. Do not deduplicate here.
    """
    raise NotImplementedError("Exercise 3: split_valid")


def upsert_silver(spark: SparkSession, valid: DataFrame) -> None:
    """Exercise 4. Merge valid rows into the existing SILVER table.

    - One row per transaction_id: the version with the latest updated_at wins.
    - `valid` may contain several versions of the same transaction.
    - A late, stale version must never overwrite a newer one.
    - Running it twice with the same input must leave the same table contents.
    """
    raise NotImplementedError("Exercise 4: upsert_silver")


def build_gold(spark: SparkSession, fx: DataFrame) -> None:
    """Exercise 5. Create or replace GOLD: daily successful revenue in USD.

    fx columns: rate_date DATE, khr_per_usd DECIMAL(18,4). Some days have no rate:
    use the most recent rate on or before the transaction date.
    Output: txn_date DATE, txn_count BIGINT, total_usd DECIMAL(18,2).
    Only status = 'SUCCESS'. Round the daily total, not each transaction.
    """
    raise NotImplementedError("Exercise 5: build_gold")


def status_changes(spark: SparkSession, from_snapshot: int, to_snapshot: int) -> DataFrame:
    """Exercise 6. Audit what changed between two snapshots of SILVER.

    Return transaction_id, old_status, new_status for every transaction that
    exists in BOTH snapshots with a different status.
    """
    raise NotImplementedError("Exercise 6: status_changes")
