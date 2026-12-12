"""Autograder for the Week 8 problem set. Run it through grade.sh.

Each exercise is graded on its own: the grader prepares the inputs itself, so a bug
in one exercise does not cost points in the next. Expected results are computed in
plain Python from the generated data, never with Spark.
"""
import argparse
import importlib.util
import json
import shutil
import sys
import tempfile
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import datagen  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

BRONZE, SILVER, GOLD = ("lake.bronze.transactions", "lake.silver.transactions",
                        "lake.gold.daily_revenue")
SILVER_SCHEMA = ("transaction_id string, customer_id string, amount decimal(18,2), "
                 "currency string, status string, channel string, "
                 "event_time timestamp, updated_at timestamp")


# --- plain-Python reference -------------------------------------------------
def ts(text):
    return datetime.fromisoformat(text)


def clean(row):
    return (row["transaction_id"], row["customer_id"], Decimal(row["amount"]),
            row["currency"].strip().upper(), row["status"].strip().upper(),
            row.get("channel"), ts(row["event_time"]), ts(row["updated_at"]))


def latest(rows):
    best = {}
    for r in rows:
        if r[0] not in best or r[7] > best[r[0]][7]:
            best[r[0]] = r
    return best


def equal(actual, expected, what):
    assert actual == expected, f"{what}: expected {expected}, got {actual}"


class Grader:
    def __init__(self, spark, student, data, folder):
        self.spark, self.student, self.data, self.folder = spark, student, data, folder
        bad = {tuple(r.values()) for r, _ in data["bad"]}
        self.good1 = [clean(r) for r in data["batch1"] if tuple(r.values()) not in bad]
        self.good2 = [clean(r) for r in data["batch2"]]

    def reset(self):
        for table in (BRONZE, SILVER, GOLD):
            self.spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")

    def load(self, name):
        self.student.ingest_bronze(self.spark, f"{self.folder}/{name}.csv", name)

    def silver(self, rows):
        return self.spark.createDataFrame(rows, SILVER_SCHEMA)

    def new_silver(self, rows=()):
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
        self.spark.sql(f"CREATE TABLE {SILVER} ({SILVER_SCHEMA}) USING iceberg "
                       "PARTITIONED BY (days(event_time))")
        if rows:
            self.silver(list(rows)).writeTo(SILVER).append()

    def read_silver(self):
        return [tuple(r) for r in self.spark.table(SILVER).select(
            *[c.split()[0] for c in SILVER_SCHEMA.split(", ")]).collect()]

    # Exercise 1
    def bronze_raw(self):
        self.load("batch1")
        table = self.spark.table(BRONZE)
        types = dict(table.dtypes)
        for c in datagen.COLUMNS:
            equal(types.get(c), "string", f"type of {c}")
        # An empty CSV field is read as NULL; both spellings count as unchanged.
        got = Counter(tuple(v or "" for v in r)
                      for r in table.select(*datagen.COLUMNS).collect())
        want = Counter(tuple(r[c] for c in datagen.COLUMNS) for r in self.data["batch1"])
        assert got == want, "Bronze must hold every source row with its values unchanged"

    def bronze_lineage(self):
        self.load("batch1")
        table = self.spark.table(BRONZE)
        types = dict(table.dtypes)
        for name, kind in (("_batch_id", "string"), ("_source_file", "string"),
                           ("_ingested_at", "timestamp")):
            equal(types.get(name), kind, f"type of {name}")
        equal(table.where("_batch_id <> 'batch1' OR _batch_id IS NULL OR _ingested_at IS NULL "
                          "OR _source_file IS NULL OR _source_file NOT LIKE '%batch1.csv'")
              .count(), 0, "rows with wrong lineage values")

    def bronze_idempotent(self):
        self.load("batch1")
        self.load("batch1")
        equal(self.spark.table(BRONZE).count(), len(self.data["batch1"]),
              "Bronze rows after loading the same batch twice")

    # Exercise 2
    def schema_evolution(self):
        self.load("batch1")
        self.load("batch2")
        table = self.spark.table(BRONZE)
        assert "channel" in table.columns, "the new column 'channel' was not added to Bronze"
        equal(table.count(), len(self.data["batch1"]) + len(self.data["batch2"]), "Bronze rows")
        equal(table.where("_batch_id = 'batch1' AND channel IS NOT NULL").count(), 0,
              "old rows with a channel")
        got = Counter((r[0], r[1], r[2]) for r in table.where("_batch_id = 'batch2'")
                      .select("transaction_id", "updated_at", "channel").collect())
        want = Counter((r["transaction_id"], r["updated_at"], r["channel"])
                       for r in self.data["batch2"])
        assert got == want, "batch2 values are wrong (are columns matched by name?)"

    def schema_old_file_again(self):
        self.load("batch1")
        self.load("batch2")
        self.load("batch1")
        equal(self.spark.table(BRONZE).count(),
              len(self.data["batch1"]) + len(self.data["batch2"]),
              "Bronze rows after reloading the OLD file into the evolved table")

    # Exercise 3
    def split(self):
        source = self.spark.read.option("header", True).csv(f"{self.folder}/batch1.csv")
        return self.student.split_valid(source)

    def quality_complete(self):
        valid, rejected = self.split()
        equal((valid.count(), rejected.count()), (len(self.good1), len(self.data["bad"])),
              "(valid, rejected) row counts")

    def quality_types(self):
        valid, _ = self.split()
        want = [tuple(c.split()) for c in SILVER_SCHEMA.split(", ")]
        equal(sorted(valid.dtypes), sorted(want), "columns and types of valid")
        got = Counter(tuple(r) for r in valid.select(*[c for c, _ in want]).collect())
        assert got == Counter(self.good1), "valid rows have wrong or uncleaned values"

    def quality_reasons(self):
        _, rejected = self.split()
        got = Counter(tuple(v or "" for v in r) for r in
                      rejected.select(*datagen.COLUMNS, "reject_reason").collect())
        want = Counter(tuple(r[c] for c in datagen.COLUMNS) + (reason,)
                       for r, reason in self.data["bad"])
        missing = [(k[0] or "(no id)", k[-1]) for k in want - got]
        assert got == want, f"wrong or missing (transaction, reason): {missing}"

    # Exercise 4
    def merge(self, *batches):
        for rows in batches:
            self.student.upsert_silver(self.spark, self.silver(rows))

    def merge_insert(self):
        self.new_silver()
        self.merge(self.good1)
        equal(sorted(self.read_silver()) == sorted(latest(self.good1).values()), True,
              "Silver has one correct row per transaction")

    def merge_latest(self):
        self.new_silver(latest(self.good1).values())
        self.merge(self.good2)
        got = {r[0]: r for r in self.read_silver()}
        want = latest(self.good1 + self.good2)
        wrong = sorted(k for k in want if got.get(k) != want[k])
        equal(self.spark.table(SILVER).count(), len(want), "Silver rows")
        assert not wrong, f"{len(wrong)} transactions are not at their latest version, e.g. {wrong[:3]}"

    def merge_idempotent(self):
        # Replaying an old delivery after a new one is the usual recovery scenario.
        self.new_silver()
        self.merge(self.good1, self.good2, self.good1, self.good2)
        want = sorted(latest(self.good1 + self.good2).values(), key=lambda r: r[0])
        assert sorted(self.read_silver(), key=lambda r: r[0]) == want, \
            "replaying both deliveries changed the table"

    # Exercise 5
    def gold(self):
        rows = list(latest(self.good1 + self.good2).values())
        self.new_silver(rows)
        fx = self.spark.createDataFrame(self.data["fx"],
                                        "rate_date date, khr_per_usd decimal(18,4)")
        self.student.build_gold(self.spark, fx)
        want = defaultdict(lambda: [0, Decimal(0)])
        for r in rows:
            if r[4] == "SUCCESS":
                day = r[6].date()
                rate = max((d, v) for d, v in self.data["fx"] if d <= day)[1]
                want[day][0] += 1
                want[day][1] += r[2] if r[3] == "USD" else r[2] / rate
        got = {r["txn_date"]: r for r in self.spark.table(GOLD).collect()}
        return got, want

    def gold_counts(self):
        got, want = self.gold()
        equal({str(d): r["txn_count"] for d, r in sorted(got.items())},
              {str(d): v[0] for d, v in sorted(want.items())}, "successful transactions per day")

    def gold_usd(self):
        got, want = self.gold()
        equal(dict(self.spark.table(GOLD).dtypes).get("total_usd"), "decimal(18,2)",
              "type of total_usd")
        wrong = [f"{d}: expected {v[1]:.2f}, got {got[d]['total_usd'] if d in got else None}"
                 for d, v in sorted(want.items())
                 if d not in got or abs(Decimal(got[d]["total_usd"]) - v[1]) > Decimal("0.02")]
        assert not wrong, f"{len(wrong)} days have a wrong total; {wrong[0]}"

    # Exercise 6
    def audit(self):
        old = latest(self.good1)
        new = latest(self.good1 + self.good2)
        self.new_silver(old.values())
        self.spark.sql(f"DELETE FROM {SILVER}")
        self.silver(list(new.values())).writeTo(SILVER).append()
        ids = [r[0] for r in self.spark.sql(
            f"SELECT snapshot_id FROM {SILVER}.snapshots ORDER BY committed_at").collect()]
        # A later change that must not leak into the answer.
        self.spark.sql(f"UPDATE {SILVER} SET status = 'REVERSED'")
        got = self.student.status_changes(self.spark, ids[0], ids[2])
        equal(sorted(got.columns), ["new_status", "old_status", "transaction_id"], "columns")
        got = sorted(tuple(r) for r in
                     got.select("transaction_id", "old_status", "new_status").collect())
        want = sorted((k, r[4], new[k][4]) for k, r in old.items() if r[4] != new[k][4])
        assert got == want, f"expected {len(want)} changes, got {len(got)} (or wrong values)"


TESTS = [
    (1, 4, "bronze_raw", "all source rows stored unchanged, as strings"),
    (1, 3, "bronze_lineage", "lineage columns are correct"),
    (1, 3, "bronze_idempotent", "loading a batch twice adds no duplicates"),
    (2, 6, "schema_evolution", "new source column is added without breaking old rows"),
    (2, 4, "schema_old_file_again", "an old-format file still loads afterwards"),
    (3, 6, "quality_complete", "no row is lost or counted twice"),
    (3, 6, "quality_types", "valid rows are cleaned and typed"),
    (3, 8, "quality_reasons", "each rejected row has the right reason"),
    (4, 6, "merge_insert", "first load keeps one row per transaction"),
    (4, 8, "merge_latest", "newest version wins, stale rows are ignored"),
    (4, 6, "merge_idempotent", "replaying deliveries changes nothing"),
    (5, 4, "gold_counts", "daily counts of successful transactions"),
    (5, 6, "gold_usd", "USD totals use the rate valid on each day"),
    (6, 10, "audit", "status changes between two snapshots"),
]


def explain(error):
    if isinstance(error, NotImplementedError):
        return "not implemented yet"
    text = str(error).strip().splitlines()
    return f"{type(error).__name__}: {text[0][:300] if text else ''}"


def main():
    parser = argparse.ArgumentParser(prog="grade.sh", description="Week 8 autograder")
    parser.add_argument("--submission", default=str(Path(__file__).parent / "pipeline.py"))
    parser.add_argument("--exercise", type=int, choices=range(1, 7))
    parser.add_argument("--seed", type=int, default=8, help="data seed; try several")
    parser.add_argument("--json", help="also write the result to this file")
    args = parser.parse_args()

    work = Path(tempfile.mkdtemp(prefix="ps8_"))
    data = datagen.generate(args.seed)
    datagen.write_files(data, work)
    spark = (SparkSession.builder.appName("Week8-Autograder")
             .config("spark.sql.catalog.lake.warehouse", f"file://{work}/warehouse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("OFF")

    results = []
    try:
        spec = importlib.util.spec_from_file_location("submission", args.submission)
        student = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(student)
        grader = Grader(spark, student, data, work)
        print(f"\nWeek 8 Problem Set autograder   seed={args.seed}\n" + "=" * 72)
        for exercise, points, name, title in TESTS:
            if args.exercise not in (None, exercise):
                continue
            grader.reset()
            try:
                getattr(grader, name)()
                error = None
            except Exception as exc:  # a crash in student code is a failed test
                error = explain(exc)
            earned = 0 if error else points
            results.append({"exercise": exercise, "test": name, "points": points,
                            "earned": earned, "error": error})
            print(f"[{'FAIL' if error else 'PASS'}] Ex {exercise}  {earned:>2}/{points:<2} {title}")
            if error:
                print(f"         {error}")
        total, possible = (sum(r[k] for r in results) for k in ("earned", "points"))
        print("=" * 72 + f"\nCode score: {total}/{possible}")
        if args.json:
            Path(args.json).write_text(json.dumps(
                {"seed": args.seed, "score": total, "possible": possible, "tests": results},
                indent=2))
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    sys.exit(0 if results and all(r["error"] is None for r in results) else 1)


if __name__ == "__main__":
    main()
