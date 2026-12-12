# Part 1 – Core Lab: Build a Mini Data Lakehouse

| Time | Team | Laptop | You work in |
|---|---|---|---|
| 3 hours | 3–4 students | one 8 GB laptop per team | the terminal (no web pages) |

**Your goal:** load raw payment files, clean them into trusted Iceberg tables, answer business
questions with SQL, and use time travel to undo a mistake.

### How to read this guide

| Symbol | Meaning |
|---|---|
| 💻 **Host** | Type in your laptop's terminal: **PowerShell** (Windows) or **Terminal** (macOS/Linux) |
| 🐳 **Container** | Type inside the lab container (the prompt looks like `root@a1b2c3d4:/workspace#`) |
| ✅ **Expected** | What you should see. Do not continue until you see it |

The guide has **5 stages and 14 steps**. Do them in order.

| Stage | Steps | Time |
|---|---|---|
| [Before you start: concepts](#before-you-start-concepts) | – | 15 min |
| [Stage A – Set up](#stage-a--set-up-steps-15) | 1–5 | 20 min |
| [Stage B – Build the lakehouse](#stage-b--build-the-lakehouse-steps-68) | 6–8 | 40 min |
| Break and checkpoint | – | 10 min |
| [Stage C – Analyze the data](#stage-c--analyze-the-data-steps-910) | 9–10 | 35 min |
| [Stage D – Iceberg metadata and time travel](#stage-d--iceberg-metadata-and-time-travel-steps-1112) | 11–12 | 25 min |
| [Stage E – Submit and clean up](#stage-e--submit-and-clean-up-steps-1314) | 13–14 | 35 min |

---

## Before you start: concepts

### Why a data lakehouse? A short story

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

In this lab you relive Dara's story in miniature. You load raw files with duplicates
(the "swamp" problem), clean them into trusted tables, answer business questions, and then
use Iceberg snapshots to travel back in time and undo a mistake.

### Data warehouse vs data lake vs data lakehouse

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

### What you will build

A fictional Cambodian financial-services company wants to analyze payment activity by day,
currency, customer and city. Your team is the data engineering squad.

```
 transactions.csv ─┐                 ┌──────────────┐     ┌────────────────┐     ┌─────────────────────────┐
 customers.json ───┼──▶  Spark  ──▶  │   BRONZE     │ ──▶ │    SILVER      │ ──▶ │         GOLD            │
 products.csv ─────┘                 │ raw, as-is   │     │ typed, valid,  │     │ daily & city summaries  │
                                     │ (1,205 txns) │     │ deduplicated   │     │ for managers            │
                                     └──────────────┘     │ (1,200 txns)   │     └─────────────────────────┘
                                                          └────────────────┘
                    All layers are Apache Iceberg tables (Parquet files + metadata) in ./warehouse
```

| Lakehouse building block | In this lab |
|---|---|
| Storage (the "lake") | the local `warehouse/` folder, standing in for S3-style object storage |
| File format | Apache Parquet |
| Table format | Apache Iceberg |
| Catalog | Iceberg Hadoop catalog named `lake` |
| Processing engine | Apache Spark 3.5 (local mode) |
| Query engine | Spark SQL |

### Learning outcomes

By the end, your team can:
1. Explain the difference between a data warehouse, a data lake and a data lakehouse.
2. Explain the roles of storage, a table format and a processing/query engine.
3. Ingest CSV and JSON into a Bronze layer.
4. Use Spark to clean and standardize data into Silver.
5. Build Gold analytical tables.
6. Query the lakehouse and explain why duplicate removal matters.
7. Describe what Iceberg metadata and snapshots provide, and use time travel.

### Team roles

Assign roles now; rotate if time allows. For a three-person team, combine documentation with analytics.

| Role | Responsibility |
|---|---|
| **Platform engineer** | Runs Stage A on the team laptop and keeps the environment working |
| **Data engineer** | Runs Stage B and explains the Spark transformations |
| **Analytics engineer** | Runs Stages C–D and checks the business results |
| **Documentation lead** | Takes screenshots at every ✅ and prepares the 2-minute demo |

---

## Stage A – Set up (Steps 1–5)

### Step 1 – Check your laptop 💻

| Requirement | Notes |
|---|---|
| 8 GB RAM or more | Close browsers, IDEs and chat apps you do not need |
| ~5 GB free disk | For the Docker image and Spark packages |
| Internet access | Needed on the first run only |
| Docker Desktop | Install from https://www.docker.com/products/docker-desktop/ (Windows: accept the WSL 2 prompt, then restart) |

✅ **Expected:** all four requirements are met.

### Step 2 – Start Docker Desktop 💻

1. Open **Docker Desktop** and wait until it shows **Engine running**.
2. In **Settings → Resources**, make sure Docker can use **at least 4 GB of memory**
   (on Windows with WSL 2 this is usually fine by default).
3. In your terminal, run:

```bash
docker --version
docker compose version
docker run --rm hello-world
```

✅ **Expected:** two version numbers, then *"Hello from Docker!"*.

### Step 3 – Get the lab files 💻

Clone the repository your instructor shared, **or** download the ZIP and extract it:

```bash
git clone <repository-url>
cd week08_data_lakehouse_lab
```

Check that you are in the right folder:

```bash
# Windows PowerShell
dir compose.yaml
# macOS / Linux
ls compose.yaml
```

Then create the settings file. `compose.yaml` describes **all** lab applications (Part 1 and
Part 2), and Docker reads this file even when you start only Part 1:

```bash
# Windows PowerShell
Copy-Item lakehouse-platform\.env.example lakehouse-platform\.env
# macOS / Linux
cp lakehouse-platform/.env.example lakehouse-platform/.env
```

✅ **Expected:** `compose.yaml` is listed and `lakehouse-platform/.env` exists. Run every 💻
command in this guide from this folder.

### Step 4 – Build and start the lab container 💻

Start **only** the Part 1 container. Do not forget `lakehouse-lab` at the end: without it, Docker
starts all Part 2 applications too, which needs about 12 GB of memory.

```bash
docker compose up -d --build lakehouse-lab
docker compose ps
```

The first build downloads Python, Java 17 and Spark, so it takes **3–10 minutes**.

✅ **Expected:** only the `week8-lakehouse-lab` container is listed, with status **Up**. The
**PORTS** column is empty, which is correct: Part 1 has no web interface.

### Step 5 – Open a shell inside the container 💻 → 🐳

```bash
docker compose exec lakehouse-lab bash
```

Your prompt changes to `root@...:/workspace#`. **From now on, commands run inside the container**
until Step 14. Check the tools:

```bash
java -version
spark-submit --version
```

✅ **Expected:** `openjdk version "17..."` and Spark `version 3.5.6`.

> If you close the terminal later, just repeat Step 5 to get back in. Your data is kept.

---

## Stage B – Build the lakehouse (Steps 6–8)

### Step 6 – Generate the source data 🐳

The script creates the files the company "received" from its systems.

```bash
python /workspace/scripts/generate_data.py
ls -lh /workspace/data/generated
head -5 /workspace/data/generated/transactions.csv
head -3 /workspace/data/generated/customers.json
```

✅ **Expected:** three files: `customers.json`, `products.csv`, `transactions.csv`.

The generator deliberately adds **5 duplicate transactions**, like a file uploaded twice:
Dara's first "data swamp" problem.

### Step 7 – Build Bronze, Silver and Gold 🐳

```bash
bash /workspace/scripts/run_lab.sh
```

The first run takes a few minutes while Spark downloads the Iceberg package. Many log lines are
normal. Wait for the `=== Row counts ===` section.

✅ **Expected:**

```
lake.bronze.transactions_raw 1205
lake.silver.transactions 1200
lake.silver.customers 80
lake.gold.daily_transaction_summary 62
lake.gold.city_transaction_summary 10
```

| Layer | What happened |
|---|---|
| Bronze (1,205 rows) | Data stored exactly as received, duplicates included |
| Silver (1,200 rows) | Types fixed, text standardized, invalid rows filtered, 5 duplicates removed |
| Gold (62 and 10 rows) | Small summaries a manager can read directly |

Open [scripts/build_lakehouse.py](../scripts/build_lakehouse.py) and find the code for each layer.

### Step 8 – Look inside the storage 🐳

```bash
find /workspace/warehouse/silver/transactions -maxdepth 2 | head -20
```

✅ **Expected:** a `data/` folder with Parquet files (one folder per day, because the table is
partitioned by date) and a `metadata/` folder with JSON and Avro files.

**The metadata folder is what turns a folder of files into a table:** it records the schema,
which files belong to the table, and every snapshot.

---

## Stage C – Analyze the data (Steps 9–10)

### Step 9 – Run the business queries 🐳

```bash
bash /workspace/scripts/run_queries.sh
```

✅ **Expected:** five result tables, Q1–Q5. Q1 starts with `SUCCESS 728`, `PENDING 240`, `FAILED 232`.

Discuss as a team, and write down your answers:
1. Which transaction status occurs most often?
2. Which city has the highest transaction amount? Note that USD and KHR must not be added together.
3. Why does the Silver table have fewer rows than Bronze?
4. Which Gold table would be useful to a business manager, and why?

### Step 10 – Write your own SQL 🐳

Open the SQL prompt (it is pre-configured for the `lake` catalog):

```bash
bash /workspace/scripts/lakesql.sh
```

Type SQL statements ending with `;`. Try these:

```sql
SHOW TABLES IN lake.gold;
SELECT * FROM lake.gold.city_transaction_summary ORDER BY total_amount DESC;
SELECT product_category, COUNT(*) AS txns
FROM lake.silver.transactions t JOIN lake.silver.products p ON t.product_id = p.product_id
GROUP BY product_category;
exit;
```

✅ **Expected:** a table of results after each query. Lines that start with `::` or mention
`ivy` are Spark loading packages; ignore them.

> Tip: to run a single query without opening the prompt:
> `bash /workspace/scripts/lakesql.sh -e "SELECT COUNT(*) FROM lake.silver.customers;"`

---

## Stage D – Iceberg metadata and time travel (Steps 11–12)

### Step 11 – Read the table's metadata 🐳

Iceberg exposes its metadata as special tables:

```bash
bash /workspace/scripts/lakesql.sh -e "
SELECT snapshot_id, committed_at, operation FROM lake.silver.transactions.snapshots;
SELECT * FROM lake.silver.transactions.history;
SELECT file_path, record_count FROM lake.silver.transactions.files LIMIT 5;
"
```

✅ **Expected:** at least one snapshot (a long number), its history row, and a list of Parquet
files with their row counts.

Discuss: what does a snapshot represent? Why is a table format more capable than a folder of
Parquet files alone?

### Step 12 – Time travel: undo a mistake 🐳

Open the SQL prompt:

```bash
bash /workspace/scripts/lakesql.sh
```

Run these statements **one at a time**:

```sql
-- a) Note the current snapshot id: copy the number it prints
SELECT snapshot_id FROM lake.silver.transactions.snapshots ORDER BY committed_at DESC LIMIT 1;

-- b) Oops! Someone deletes all PENDING transactions by mistake
DELETE FROM lake.silver.transactions WHERE status = 'PENDING';
SELECT COUNT(*) FROM lake.silver.transactions;

-- c) Travel back in time (replace 1234567890 with your snapshot id)
SELECT COUNT(*) FROM lake.silver.transactions VERSION AS OF 1234567890;

-- d) Roll the table back to the good version
CALL lake.system.rollback_to_snapshot('silver.transactions', 1234567890);
SELECT COUNT(*) FROM lake.silver.transactions;

exit;
```

✅ **Expected:** the count goes **1200 → 960** after the delete, shows **1200** in the past
version, and is **1200** again after the rollback.

In a plain data lake, the deleted rows would simply be lost. In a lakehouse, they are one SQL
statement away.

> If anything goes wrong in Stage D, rebuild everything with `bash /workspace/scripts/run_lab.sh`.

---

## Stage E – Submit and clean up (Steps 13–14)

### Step 13 – Prepare your submission

Submit one team folder containing:

| # | Item | Comes from |
|---|---|---|
| 1 | `team-name.txt` with team members and roles | Team roles |
| 2 | Screenshot of the row counts | Step 7 |
| 3 | Output of at least three SQL queries | Steps 9–10 |
| 4 | Answers to the four business questions | Step 9 |
| 5 | Screenshot of the time-travel result (1200 → 960 → 1200) | Step 12 |
| 6 | A short diagram or explanation of Bronze → Silver → Gold | Stage B |
| 7 | Answers to the five submission questions below | – |
| 8 | A 2-minute team demo | – |

**Submission questions**
1. What is the difference between raw Bronze data and cleaned Silver data?
2. What problem did duplicate removal solve?
3. Why should the team not sum USD and KHR amounts into one total without currency conversion?
4. What additional services would be required to make this a shared enterprise platform?
5. Using the comparison table, explain in 3–4 sentences why the company in the story moved
   from a warehouse, to a lake, to a lakehouse.

### Step 14 – Stop the lab 🐳 → 💻

Leave the container, then stop it from your laptop's terminal:

```bash
exit
docker compose down
```

✅ **Expected:** the container is removed and `docker compose ps` lists nothing. Your `warehouse/` and `data/` folders stay on your
laptop; keep them until your instructor has checked the submission.

To start completely fresh later, delete the `warehouse` and `data/generated` folders and
start again at Step 4.

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `Cannot connect to the Docker daemon` / `docker: command not found` | Start Docker Desktop, wait for **Engine running**, reopen the terminal |
| `no configuration file provided: not found` | Wrong folder: `cd` into the folder that contains `compose.yaml` (Step 3) |
| `...lakehouse-platform\.env: The system cannot find the file specified` | Create the settings file (Step 3) |
| Many containers start and the laptop becomes slow | You ran `docker compose up` without `lakehouse-lab`. Run `docker compose down`, then Step 4 again |
| `service "lakehouse-lab" is not running` | Run Step 4 again; if it still fails, check `docker compose logs lakehouse-lab` |
| No web page opens | Correct: Part 1 has no web interface. Browser tools are in [Part 2](PLATFORM_LAB_GUIDE.md) |
| `$'\r': command not found` when running a script | Windows line endings: run `sed -i 's/\r$//' /workspace/scripts/*.sh` in the container |
| Spark seems stuck on `resolving dependencies` | It is downloading the Iceberg package (needs internet); wait 1–3 minutes |
| `OutOfMemoryError` or the container exits | Close other apps; give Docker at least 4 GB; do not change `local[2]` or `--driver-memory 2g` |
| `Table or view not found: lake.silver...` | Step 7 did not finish: run `bash /workspace/scripts/run_lab.sh` again |
| Row counts differ from 1205 / 1200 / 80 | Delete `data/generated` and `warehouse`, then repeat Steps 6–7 |

---

## Next: Problem Set 8, then Part 2

In Part 1 you ran a finished pipeline. In [Problem Set 8](../problem_set/HANDOUT.md) you write one
yourself, and an autograder checks your work. It uses the same lab container.

After that, Part 2 is optional:

[Part 2 – Platform Lab](PLATFORM_LAB_GUIDE.md) builds the same kind of lakehouse with
production-style tools you use in the browser: MinIO object storage, Airflow pipelines, Trino SQL,
Superset dashboards and OpenMetadata governance. It uses the same folder and the same
`compose.yaml`; one command (`docker compose up -d --build --wait`) starts all applications.
It needs about 12 GB of memory for Docker.
