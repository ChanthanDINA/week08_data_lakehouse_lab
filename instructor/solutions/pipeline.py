"""INSTRUCTOR ONLY: reference solution for the Week 8 problem set."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE = "lake.bronze.transactions"
SILVER = "lake.silver.transactions"
GOLD = "lake.gold.daily_revenue"

VALID_CURRENCIES = ["USD", "KHR"]


def create_silver_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER} (
            transaction_id STRING, customer_id STRING, amount DECIMAL(18,2),
            currency STRING, status STRING, channel STRING,
            event_time TIMESTAMP, updated_at TIMESTAMP)
        USING iceberg PARTITIONED BY (days(event_time))""")


def ingest_bronze(spark: SparkSession, csv_path: str, batch_id: str) -> None:
    batch = (spark.read.option("header", True).csv(csv_path)
             .withColumn("_batch_id", F.lit(batch_id))
             .withColumn("_source_file", F.input_file_name())
             .withColumn("_ingested_at", F.current_timestamp()))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    if not spark.catalog.tableExists(BRONZE):
        batch.writeTo(BRONZE).using("iceberg").partitionedBy(F.col("_batch_id")).create()
        return
    known = set(spark.table(BRONZE).columns)
    for name in batch.columns:
        if name not in known:
            spark.sql(f"ALTER TABLE {BRONZE} ADD COLUMN `{name}` STRING")
    for name in known - set(batch.columns):
        batch = batch.withColumn(name, F.lit(None).cast("string"))
    # Replacing the batch in one commit also repairs a partially wrong earlier load.
    batch.writeTo(BRONZE).overwrite(F.col("_batch_id") == batch_id)


def split_valid(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    def blank(name):
        return F.col(name).isNull() | (F.trim(F.col(name)) == "")

    amount = F.trim(F.col("amount")).cast("decimal(18,2)")
    currency = F.upper(F.trim(F.col("currency")))
    reason = (
        F.when(blank("transaction_id") | blank("customer_id"), "MISSING_ID")
        .when(amount.isNull() | (amount <= 0), "BAD_AMOUNT")
        # A NULL currency makes isin() NULL, so it must be tested separately.
        .when(currency.isNull() | ~currency.isin(VALID_CURRENCIES), "BAD_CURRENCY")
        .when(F.to_timestamp("event_time").isNull() | F.to_timestamp("updated_at").isNull(),
              "BAD_TIMESTAMP"))
    tagged = bronze.withColumn("reject_reason", reason)
    channel = F.col("channel") if "channel" in bronze.columns else F.lit(None)
    valid = tagged.where("reject_reason IS NULL").select(
        F.trim("transaction_id").alias("transaction_id"),
        F.trim("customer_id").alias("customer_id"),
        amount.alias("amount"),
        currency.alias("currency"),
        F.upper(F.trim("status")).alias("status"),
        channel.cast("string").alias("channel"),
        F.to_timestamp("event_time").alias("event_time"),
        F.to_timestamp("updated_at").alias("updated_at"))
    return valid, tagged.where("reject_reason IS NOT NULL")


def upsert_silver(spark: SparkSession, valid: DataFrame) -> None:
    newest_first = Window.partitionBy("transaction_id").orderBy(F.col("updated_at").desc())
    (valid.withColumn("_rank", F.row_number().over(newest_first))
     .where("_rank = 1").drop("_rank").createOrReplaceTempView("silver_updates"))
    spark.sql(f"""
        MERGE INTO {SILVER} t USING silver_updates s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def build_gold(spark: SparkSession, fx: DataFrame) -> None:
    # Turn each rate into a validity interval, so every transaction matches one rate.
    by_date = Window.orderBy("rate_date")
    rates = fx.withColumn("next_date", F.lead("rate_date").over(by_date))
    txns = (spark.table(SILVER).where("status = 'SUCCESS'")
            .withColumn("txn_date", F.to_date("event_time")))
    joined = txns.join(
        F.broadcast(rates),
        (F.col("txn_date") >= F.col("rate_date"))
        & (F.col("next_date").isNull() | (F.col("txn_date") < F.col("next_date"))),
        "left")
    usd = F.when(F.col("currency") == "USD", F.col("amount").cast("decimal(28,10)")).otherwise(
        (F.col("amount") / F.col("khr_per_usd")).cast("decimal(28,10)"))
    gold = (joined.groupBy("txn_date").agg(
        F.count("*").alias("txn_count"),
        F.round(F.sum(usd), 2).cast("decimal(18,2)").alias("total_usd")))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    gold.writeTo(GOLD).using("iceberg").createOrReplace()


def status_changes(spark: SparkSession, from_snapshot: int, to_snapshot: int) -> DataFrame:
    return spark.sql(f"""
        SELECT o.transaction_id, o.status AS old_status, n.status AS new_status
        FROM {SILVER} VERSION AS OF {from_snapshot} o
        JOIN {SILVER} VERSION AS OF {to_snapshot} n ON o.transaction_id = n.transaction_id
        WHERE o.status <> n.status""")
