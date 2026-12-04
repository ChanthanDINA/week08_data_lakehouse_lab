# Student Lab Guide – Week 8
## Build a Mini Enterprise Data Lakehouse

**Duration:** 3 hours | **Team:** 3–4 students | **Equipment:** one 8 GB laptop per team

---

## 1. Why a data lakehouse? A short story

Meet **Dara**, the first data engineer at a fictional Cambodian payments company.

**Year 1: the data warehouse.** The company is small. Every night, a job copies yesterday's
payments from the banking database into a **data warehouse**. Managers love it: the reports
are fast, the numbers are trusted and the SQL is easy. But as the company grows, problems appear:

- The mobile app now produces JSON event logs, and the risk team wants scanned KYC documents.
  The warehouse only accepts neat tables, so this data has nowhere to go.
- Storage and compute are sold together, so the bill grows every month.
- The data science team wants to train a fraud model on *all* the raw history, but the
  warehouse holds only cleaned summaries, and exporting the data is slow and expensive.

**Year 2: the data lake.** To fix this, Dara builds a **data lake**: cheap object storage where
every file lands as it arrives (CSV, JSON, logs, images). Storage costs drop and data scientists
are happy. But six months later the lake has become a **data swamp**:

- A payment file was uploaded twice. Nobody noticed, and revenue was over-reported by 5%.
- A Spark job crashed halfway through writing, so analysts queried half-written files.
- A source system renamed a column, and every downstream report broke overnight.
- The finance team asks, "What did this table look like at month-end close?" Nobody can answer,
  because the files were overwritten.
- Now there are *two* copies of the data (lake for ML, warehouse for BI), and the two
  disagree. Every meeting starts with "which number is right?"

**Year 3: the data lakehouse.** Dara keeps the cheap, open storage of the lake, but adds an
**open table format** (Apache Iceberg) on top of the files. Now the same files behave like
warehouse tables:

- **ACID transactions:** a write either fully succeeds or is invisible. No half-written data.
- **Schema enforcement and evolution:** bad data is rejected, and columns can change safely.
- **Snapshots and time travel:** "show me the table as it was at month-end" is one SQL query,
  and a bad delete can be rolled back.
- **One copy of the data** serves both SQL dashboards and machine learning, through
  any engine (Spark, Trino, Flink, and others).
- **Bronze → Silver → Gold layers** make data quality visible: raw data is kept, and
  cleaned, trusted data is built from it step by step.

**That is why the lakehouse matters:** it combines the *low cost and flexibility of a data lake*
with the *reliability and performance of a data warehouse*, in one open platform.

In this lab you will relive Dara's story in miniature. You will load raw files with duplicates
(the "swamp" problem), clean them into trusted tables, answer business questions, and then
use Iceberg snapshots to travel back in time and undo a mistake.

---

## 2. Data warehouse vs data lake vs data lakehouse

| Aspect | Data warehouse | Data lake | Data lakehouse |
|---|---|---|---|
| **Main idea** | Central store of clean, structured data for reporting | Cheap storage for all raw data, in any format | Lake storage + warehouse-style table management |
| **Data types** | Structured (tables) | Structured, semi-structured (JSON, logs), unstructured (images, PDFs) | All types, with tables managed on top |
| **Schema** | Schema-on-write (defined before loading) | Schema-on-read (applied when queried) | Schema enforced on write, and can evolve safely |
| **Storage** | Proprietary, often bundled with compute | Low-cost object storage (S3, ADLS, GCS, MinIO, HDFS) | Low-cost object storage, open file formats (Parquet) |
| **Cost** | High | Low | Low to medium |
| **ACID transactions** | Yes | No (just files) | Yes, through the table format (Iceberg, Delta Lake, Hudi) |
| **Data quality / reliability** | High | Often low; risk of a "data swamp" | High: constraints, validation layers, atomic commits |
| **Time travel / versioning** | Limited, vendor-specific | No | Yes: snapshots, history, rollback |
| **BI / SQL performance** | Excellent | Poor to fair | Good to excellent (metadata pruning, partitioning, statistics) |
| **Machine learning / data science** | Weak: needs data exports | Strong: direct file access | Strong: same tables serve BI and ML |
| **Openness / vendor lock-in** | Often closed formats | Open files | Open table and file formats, many engines |
| **Typical users** | Business analysts, managers | Data scientists, data engineers | Everyone: analysts, data scientists, engineers |
| **Example technologies** | Oracle, Teradata, Amazon Redshift, Google BigQuery, Snowflake | Hadoop HDFS, Amazon S3 / Azure ADLS / MinIO with raw files | Apache Iceberg, Delta Lake or Apache Hudi + Spark / Trino; Databricks |
| **Main weakness** | Cost, rigidity, poor fit for non-tabular data | No transactions or governance; quality decays | More components to design and operate |

> **In this lab:** the local `warehouse/` folder plays the role of object storage, Parquet is the
> file format, **Apache Iceberg** is the table format and **Apache Spark** is the processing engine.

---

## 3. Scenario

A fictional Cambodian financial-services company wants to analyze payment activity by day,
currency, customer and city. Your team is the data engineering squad. Build a small lakehouse
that accepts raw CSV and JSON, cleans the data, stores managed Iceberg tables and answers
business questions.

```
 transactions.csv ─┐                 ┌──────────────┐     ┌────────────────┐     ┌─────────────────────────┐
 customers.json ───┼──▶  Spark  ──▶  │   BRONZE     │ ──▶ │    SILVER      │ ──▶ │         GOLD            │
 products.csv ─────┘                 │ raw, as-is   │     │ typed, valid,  │     │ daily & city summaries  │
                                     │ (1,205 txns) │     │ deduplicated   │     │ for managers            │
                                     └──────────────┘     │ (1,200 txns)   │     └─────────────────────────┘
                                                          └────────────────┘
                    All layers are Apache Iceberg tables (Parquet files + metadata) in ./warehouse
```

### Learning outcomes

By the end, your team can:
1. Explain the difference between a data warehouse, a data lake and a data lakehouse.
2. Explain the roles of a data lake, a table format and a query/processing engine.
3. Ingest CSV and JSON into a Bronze layer.
4. Use Spark to clean and standardize data into Silver.
5. Build Gold analytical tables.
6. Query the lakehouse and explain why duplicate removal matters.
7. Describe what Iceberg metadata and snapshots provide, and use time travel.

### Team roles

Assign roles quickly; rotate if time allows:
- **Platform engineer:** starts Docker and verifies the environment.
- **Data engineer:** runs and explains Spark transformations.
- **Analytics engineer:** runs SQL and validates business results.
- **Documentation lead:** captures evidence and prepares the 2-minute demo.

For a three-person team, combine documentation with analytics.

---

## 4. Step-by-step setup (do this first)

> **Where to type commands:**
> - 💻 **Host** = your laptop's terminal (PowerShell on Windows, Terminal on macOS/Linux).
> - 🐳 **Container** = the Linux shell *inside* the lab container (prompt looks like `root@...:/workspace#`).

### Step 1: Check your laptop (💻 Host)

| Requirement | How to check |
|---|---|
| 8 GB RAM or more | Close browsers, IDEs and chat apps you do not need |
| ~5 GB free disk | For the Docker image and Spark packages |
| Internet access | Needed on the first run (Docker image + Iceberg package download) |
| Docker Desktop installed | https://www.docker.com/products/docker-desktop/ |

On Windows, Docker Desktop uses WSL 2. Accept the WSL install prompt if it appears, then restart.

### Step 2: Start Docker Desktop and give it memory (💻 Host)

1. Open **Docker Desktop** and wait until it says **Engine running**.
2. Go to **Settings → Resources** and make sure Docker can use **at least 4 GB of memory**.
   (On Windows with WSL 2, memory is managed by WSL and is usually fine by default.)
3. Verify in a terminal:

```bash
docker --version
docker compose version
docker run --rm hello-world
```

✅ **Checkpoint:** `hello-world` prints *"Hello from Docker!"*.

### Step 3: Get the lab files (💻 Host)

Either clone the repository your instructor shared:

```bash
git clone <repository-url>
cd week08_data_lakehouse_lab
```

or download the ZIP, extract it, and open a terminal **in the extracted folder**.

Verify that you are in the right folder (you should see `compose.yaml`):

```bash
# PowerShell
dir compose.yaml
# macOS / Linux
ls compose.yaml
```

### Step 4: Build and start the lab container (💻 Host)

```bash
docker compose up -d --build
```

The first build downloads Python, Java 17 and PySpark, so it takes **3–10 minutes**.

```bash
docker compose ps
```

✅ **Checkpoint:** the `week8-lakehouse-lab` container shows status **Up** (or **running**).

### Step 5: Open a shell inside the container (💻 Host → 🐳 Container)

```bash
docker compose exec lakehouse-lab bash
```

Your prompt changes to something like `root@a1b2c3d4:/workspace#`. Every command from now on
runs **inside the container** until you type `exit`.

Quick sanity check:

```bash
java -version          # should show openjdk version "17..."
spark-submit --version # should show version 3.5.6
ls /workspace          # should list compose.yaml, scripts, student, ...
```

✅ **Checkpoint:** Java 17 and Spark 3.5.6 are reported. Your environment is ready.

---

## 5. Lab activities

### Part A – Generate the source data (10 minutes) (🐳 Container)

```bash
python /workspace/scripts/generate_data.py
ls -lh /workspace/data/generated
```

✅ **Checkpoint:** three files exist: `customers.json`, `products.csv`, `transactions.csv`.

Look at the raw data the company "received":

```bash
head -5 /workspace/data/generated/transactions.csv
head -3 /workspace/data/generated/customers.json
```

The generator deliberately adds **5 duplicate transactions**, like a file that was uploaded twice
(Dara's first "data swamp" problem).

### Part B – Build the lakehouse (55 minutes) (🐳 Container)

```bash
bash /workspace/scripts/run_lab.sh
```

The first run takes a few minutes while Spark downloads the Iceberg runtime. Lots of log lines
are normal. Wait for the `=== Row counts ===` section.

✅ **Checkpoint:** you should see

```
lake.bronze.transactions_raw 1205
lake.silver.transactions 1200
lake.silver.customers 80
lake.gold.daily_transaction_summary 62
lake.gold.city_transaction_summary 10
```

- Bronze has **1,205** rows: data exactly as received.
- Silver has **1,200** rows: the 5 duplicate transaction IDs were removed.
- Gold tables are small summaries that a manager can read directly.

Open [scripts/build_lakehouse.py](../scripts/build_lakehouse.py) and find the code that creates each layer.

Inspect what Iceberg actually wrote to "storage":

```bash
find /workspace/warehouse/silver/transactions -maxdepth 2 | head -30
```

You will see a `data/` folder (Parquet files, partitioned by day) and a `metadata/` folder
(JSON and Avro files that describe the table, its schema and its snapshots). **The metadata
folder is what turns a folder of files into a table.**

### Part C – Business analytics (35 minutes) (🐳 Container)

Run the five prepared queries:

```bash
spark-submit --master local[2] --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  /workspace/scripts/run_queries.py
```

You can also write your own SQL with the pre-configured SQL shell:

```bash
# one query
bash /workspace/scripts/lakesql.sh -e "SELECT * FROM lake.gold.city_transaction_summary ORDER BY total_amount DESC;"

# interactive prompt: type SQL ending with ; and type  exit;  to leave
bash /workspace/scripts/lakesql.sh
```

(Lines starting with `::` or mentioning `ivy` are Spark downloading packages; ignore them.)

Discuss:
1. Which transaction status occurs most often?
2. Which city has the highest transaction amount? Consider that USD and KHR must not be added together.
3. Why does the Silver table have fewer rows than Bronze?
4. Which Gold table would be useful to a business manager, and why?

### Part D – Iceberg metadata and time travel (25 minutes) (🐳 Container)

**1. Look at the table's metadata.** Iceberg exposes it as special tables:

```bash
bash /workspace/scripts/lakesql.sh -e "
SELECT snapshot_id, committed_at, operation FROM lake.silver.transactions.snapshots;
SELECT * FROM lake.silver.transactions.history;
SELECT file_path, record_count FROM lake.silver.transactions.files LIMIT 5;
"
```

Discuss what a snapshot represents and why a table format is more capable than a folder of
Parquet files alone.

**2. Time travel: "undo" a mistake.** Start the interactive shell:

```bash
bash /workspace/scripts/lakesql.sh
```

Then run these statements one by one:

```sql
-- a) Note the current snapshot id (copy the number it prints)
SELECT snapshot_id FROM lake.silver.transactions.snapshots ORDER BY committed_at DESC LIMIT 1;

-- b) Oops! Someone deletes all PENDING transactions by mistake
DELETE FROM lake.silver.transactions WHERE status = 'PENDING';
SELECT COUNT(*) FROM lake.silver.transactions;              -- 960: rows are gone

-- c) Travel back in time (replace 1234567890 with your snapshot id)
SELECT COUNT(*) FROM lake.silver.transactions VERSION AS OF 1234567890;   -- 1200

-- d) Roll the table back to the good version
CALL lake.system.rollback_to_snapshot('silver.transactions', 1234567890);
SELECT COUNT(*) FROM lake.silver.transactions;              -- 1200 again

exit;
```

✅ **Checkpoint:** the count goes 1200 → 960 → 1200. In a plain data lake, the deleted rows
would simply be lost. In a lakehouse, they are one SQL statement away.

> If anything goes wrong in Part D, rebuild everything with `bash /workspace/scripts/run_lab.sh`.

---

## 6. Deliverables

Submit one team folder containing:
- `team-name.txt` with team members and assigned roles.
- Screenshot of successful build output and Bronze/Silver row counts.
- Screenshot or copied output of at least three SQL queries.
- A short architecture diagram or written explanation of Bronze → Silver → Gold.
- Answers to the four business questions above.
- Screenshot of the time-travel checkpoint (1200 → 960 → 1200).
- A 2-minute demonstration.

### Submission questions

1. What is the difference between raw Bronze data and cleaned Silver data?
2. What problem did duplicate removal solve?
3. Why should the team not sum USD and KHR amounts into one total without currency conversion?
4. What additional services would be required to make this a shared enterprise platform?
5. Using the comparison table, explain in 3–4 sentences why the company in the story moved
   from a warehouse, to a lake, to a lakehouse.

---

## 7. Cleanup

Leave the container shell, then stop it (💻 Host):

```bash
exit
docker compose down
```

Keep the `warehouse` folder until your instructor has checked the submission.
To start completely fresh later, delete the `warehouse` and `data/generated` folders.

---

## 8. Troubleshooting

| Problem | Fix |
|---|---|
| `Cannot connect to the Docker daemon` / `docker: command not found` | Start Docker Desktop and wait for **Engine running**; reopen the terminal |
| `no configuration file provided: not found` | You are in the wrong folder; `cd` into the folder that contains `compose.yaml` |
| `service "lakehouse-lab" is not running` | Run `docker compose up -d --build` first, then `docker compose logs lakehouse-lab` if it still fails |
| `$'\r': command not found` when running a `.sh` script | Windows line endings. Run `sed -i 's/\r$//' /workspace/scripts/*.sh` inside the container |
| First Spark run hangs on `resolving dependencies` | It is downloading the Iceberg package; needs internet. Wait 1–3 minutes |
| `java.lang.OutOfMemoryError` / container exits | Close other apps; give Docker ≥ 4 GB; do not raise `local[2]` or `--driver-memory 2g` |
| `Table or view not found: lake.silver...` | Part B did not finish; re-run `bash /workspace/scripts/run_lab.sh` |
| Row counts differ from 1205 / 1200 / 80 | Delete `data/generated` and `warehouse`, then repeat Parts A and B |

---

## 9. Going further (optional, after class)

The [`lakehouse-platform/`](../lakehouse-platform/README.md) folder contains a production-style
version of the same idea: MinIO object storage, a Nessie catalog, Spark, dbt, Trino with access
control, Airflow orchestration, Superset dashboards and OpenMetadata governance.
It needs ~12 GB of RAM for Docker, so it is not part of the 3-hour lab.
