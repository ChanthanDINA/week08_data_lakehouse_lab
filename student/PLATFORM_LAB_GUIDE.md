# Part 2 – Platform Lab: The Lakehouse with Production-Style Tools

| Time | Team | Laptop | You work in |
|---|---|---|---|
| 2–3 hours (+ 20–40 min first build) | 3–4 students | 16 GB RAM or more | the browser, plus a few terminal commands |

**Your goal:** see the same Bronze → Silver → Gold lakehouse from [Part 1](STUDENT_LAB_GUIDE.md)
running on the kind of tools a real company uses: object storage, a scheduler, a SQL engine with
security, dashboards, and a data catalog.

### How to read this guide

| Symbol | Meaning |
|---|---|
| 💻 **Host** | Type in your laptop's terminal: **PowerShell** (Windows) or **Terminal** (macOS/Linux) |
| 🌐 **Browser** | Open the address in Chrome, Edge or Firefox |
| ✅ **Expected** | What you should see. Do not continue until you see it |

The guide has **4 stages and 14 steps**. Do them in order.

| Stage | Steps | Time |
|---|---|---|
| [Stage A – Set up](#stage-a--set-up-steps-15) | 1–5 | 30–50 min (mostly waiting for the first build) |
| [Stage B – Follow the data through the tools](#stage-b--follow-the-data-through-the-tools-steps-610) | 6–10 | 60 min |
| [Stage C – Experiments](#stage-c--experiments-steps-1113) | 11–13 | 40 min |
| [Stage D – Clean up](#stage-d--clean-up-step-14) | 14 | 5 min |

### From Part 1 to Part 2

Every building block from Part 1 is replaced by a production-style tool:

| Building block | Part 1 (laptop lab) | Part 2 (platform) | Web address |
|---|---|---|---|
| Storage | local `warehouse/` folder | **MinIO** (S3-compatible object storage) | http://localhost:19001 |
| Table format | Apache Iceberg | Apache Iceberg | – |
| Catalog | Iceberg Hadoop catalog | **Nessie** (catalog with git-like commits) | http://localhost:19120/api/v2/trees |
| Ingestion | you run `run_lab.sh` | **Spark** jobs started by Airflow | http://localhost:14040 |
| Transformation | PySpark code | **dbt** SQL models with data tests | – |
| Scheduling | you run scripts by hand | **Airflow** runs the pipeline daily | http://localhost:18080 |
| SQL queries | `spark-sql` | **Trino** with logins, masking and row filters | https://localhost:18443 |
| Dashboards | – | **Superset** | http://localhost:18088 |
| Governance | – | **OpenMetadata**: catalog, lineage, PII tags, data quality | http://localhost:18585 |

The data is also more realistic: a simulated core-banking database (PostgreSQL) plus CSV files
dropped into a landing bucket, including some **bad rows** that must be quarantined.

```
 corebank Postgres ─┐                                                                      ┌─▶ Superset dashboard
                    ├─▶ Spark ─▶ BRONZE ─dbt─▶ SILVER (+ QUARANTINE) ─dbt─▶ GOLD ─▶ Trino ─┤
 landing/*.csv ─────┘     (Iceberg tables in MinIO, catalogued by Nessie)                  └─▶ your SQL
                     └──────────────── scheduled by Airflow ────────────────┘
                     everything catalogued, tagged and lineage-traced in OpenMetadata
```

---

## Stage A – Set up (Steps 1–5)

### Step 1 – Check your laptop 💻

| Requirement | Notes |
|---|---|
| 16 GB RAM or more | The platform uses about 10.5 GB while running |
| Docker memory ≥ 12 GB | Docker Desktop → **Settings → Resources** (on Windows/WSL 2 the default is usually enough) |
| ~15 GB free disk | For the images |
| Internet access | For the first build |

✅ **Expected:** all four requirements are met. If not, stay with Part 1.

### Step 2 – Open a terminal in the lab folder 💻

Open a terminal in the `week08_data_lakehouse_lab` folder: the same folder as Part 1, the one
containing `compose.yaml`. **Run every 💻 command in this guide from this folder.**

```bash
# Windows PowerShell
dir compose.yaml
# macOS / Linux
ls compose.yaml
```

✅ **Expected:** `compose.yaml` is listed.

### Step 3 – Create the settings file 💻

The platform reads its ports and passwords from `lakehouse-platform/.env`. Skip this step if you
already created it in Part 1.

```bash
# Windows PowerShell
Copy-Item lakehouse-platform\.env.example lakehouse-platform\.env
# macOS / Linux
cp lakehouse-platform/.env.example lakehouse-platform/.env
```

✅ **Expected:** the file `lakehouse-platform/.env` exists. Open it: **the logins for every tool
are in this file** (for example `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD`).

### Step 4 – Start all applications with one command 💻

```bash
docker compose up -d --build --wait
```

This one command builds and starts **all** applications. `--wait` makes it return **only when
every service is healthy**, so you never open a page too early.

- **First time:** 20–40 minutes, because it downloads and builds the images.
- **Later starts:** about 3 minutes.

✅ **Expected:** the command finishes without an error, and the last lines show containers as
`Healthy` or `Exited` (`Exited` is correct for one-time setup jobs).

> If the build stops with `Failed to resolve ...`, `no such host` or another network error, just
> run the same command again. It continues from where it stopped.

### Step 5 – Check that everything is running 💻

```bash
docker compose ps -a
```

✅ **Expected:**

| Service type | Expected status |
|---|---|
| Applications (minio, nessie, spark, trino, airflow-*, superset, openmetadata-server, ...) | `Up ... (healthy)` |
| One-time setup jobs (`platform-init`, `minio-init`, `airflow-init`, `superset-init`, `openmetadata-migrate`) | `Exited (0)` |

`Exited (0)` means "finished successfully". Any other `Exited` number means a failure; see
[Troubleshooting](#troubleshooting).

---

## Stage B – Follow the data through the tools (Steps 6–10)

Visit the tools in the order the data flows through them.

### Step 6 – Airflow: watch the pipeline run 🌐

Open **http://localhost:18080** and log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`
from `.env`.

1. Click **Dags**. You see three pipelines:

   | DAG | What it does |
   |---|---|
   | `lakehouse_daily` | ingest → bronze → silver/quarantine → gold → tests → dashboards |
   | `governance_metadata_sync` | updates the catalog, lineage, tags and profiles in OpenMetadata |
   | `simulate_source_activity` | creates a new "business day" of data (used in Step 11) |

2. Click **`lakehouse_daily`**. It starts automatically right after setup. Open the latest run
   and the **Graph** view to see each task turn green.

✅ **Expected:** the `lakehouse_daily` run is **success** (green), about 10 minutes after Step 4.
It then starts `governance_metadata_sync` by itself.

### Step 7 – MinIO: see the files in object storage 🌐

Open **http://localhost:19001** and log in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

1. Open **Object Browser**. There are two buckets:
   - `landing`: raw CSV files as delivered by other systems (versioned)
   - `lakehouse`: the Iceberg warehouse
2. Browse `lakehouse` → `warehouse` → a table folder (for example `bronze` → `transactions...`).

✅ **Expected:** each table has a `data/` folder (Parquet files) and a `metadata/` folder,
exactly like the local `warehouse/` folder in Part 1. Same idea, real object storage.

### Step 8 – Trino: query the lakehouse with SQL 💻

#### Trino usernames and passwords

| Username | Default password | Setting in `.env` | What this user can see |
|---|---|---|---|
| `analyst` | `ChangeMe-Analyst-2026` | `TRINO_ANALYST_PASSWORD` | Silver and gold, personal data masked |
| `admin` | `ChangeMe-TrinoAdmin-2026` | `TRINO_ADMIN_PASSWORD` | Everything |
| `pp_branch_manager` | `ChangeMe-PPManager-2026` | `TRINO_BRANCH_MANAGER_PASSWORD` | Gold tables, Phnom Penh rows only |

These are the lab defaults. If you changed a password in `lakehouse-platform/.env`, use yours.
The other accounts (`svc_dbt`, `svc_superset`, `svc_openmetadata`) are used by the tools, not by people.

#### Run SQL

Open a SQL prompt as the **analyst** user (password: `ChangeMe-Analyst-2026`):

```bash
docker compose exec trino trino --server https://trino:8443 --truststore-path /certs/ca.pem --user analyst --password
```

Type the password when asked (it is not shown while you type), then run:

```sql
SHOW TABLES FROM lakehouse.gold;
SELECT count(*) FROM lakehouse.gold.fct_transactions;
SELECT customer_id, full_name, email FROM lakehouse.silver.customers LIMIT 3;
SELECT count(*) FROM lakehouse.bronze.transactions;
quit
```

✅ **Expected:**
- 5 gold tables: `agg_city_channel_performance`, `agg_daily_kpis`, `dim_customers`,
  `dim_products`, `fct_transactions`
- about **3,001** gold transactions
- customer names and emails are **masked**: analysts may not see personal data
- the bronze query is **denied**: analysts may not read raw data

That is governance in action: the same table gives different answers depending on who asks.

**Optional 🌐:** open **https://localhost:18443** (with `https`) and log in with the same username
and password to see the queries you ran. The browser warns about the certificate, because the lab
creates its own: choose **Advanced → Continue to localhost**.

### Step 9 – Superset: the business dashboard 🌐

Open **http://localhost:18088/superset/dashboard/retail-banking/** and log in with
`SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD`.

✅ **Expected:** the **Retail Banking** dashboard with charts built from the gold tables.
(If it is empty, `lakehouse_daily` has not finished yet; go back to Step 6.)

Discuss: which gold table feeds which chart? Why do dashboards read only gold, never bronze?

### Step 10 – OpenMetadata: catalog and lineage 🌐

Open **http://localhost:18585** and log in with `admin@open-metadata.org` / `admin`.
It needs the `governance_metadata_sync` run from Step 6 to be finished.

1. **Explore → Tables:** find the bronze, silver, gold and quarantine tables. Each has a
   description, an owner, a tier, and **PII** tags on personal columns.
2. Search for `transactions`, open `corebank_source.corebank.core.transactions` and click
   **Lineage**: follow the data from the source database → bronze → silver → gold → dashboard.
3. **Data Quality:** the results of the dbt data tests.
4. **Glossary → RetailBanking:** business terms linked to the KPI columns.

✅ **Expected:** a lineage graph that connects the source database to the Superset charts.

---

## Stage C – Experiments (Steps 11–13)

### Step 11 – A new business day (incremental loading) 🌐

1. In Airflow, open **`simulate_source_activity`** and click **Trigger** (▶). It inserts about
   150 new transactions, 2 bad rows, 2 new customers and 3 profile changes, and drops a new
   exchange-rate file into the `landing` bucket.
2. When it succeeds, trigger **`lakehouse_daily`** and wait for it to succeed.
3. Repeat the Step 8 query: `SELECT count(*) FROM lakehouse.gold.fct_transactions;`

✅ **Expected:** the gold count grows by about 150. Only the **new** rows were ingested (this is
called *incremental loading*), the 2 bad rows went to `quarantine.transactions_rejected`, and the
dashboard shows the new day.

### Step 12 – Test the security rules 💻

Windows PowerShell only. From the `lakehouse-platform` folder:

```powershell
cd lakehouse-platform
powershell -ExecutionPolicy Bypass -File scripts\verify_security.ps1
cd ..
```

✅ **Expected:** the same questions, asked as different users, return raw data, masked data,
**access denied**, or only **Phnom Penh** rows (row-level security).

### Step 13 – Time travel with Trino 💻

Open a SQL prompt as **admin** (password: `ChangeMe-TrinoAdmin-2026`):

```bash
docker compose exec trino trino --server https://trino:8443 --truststore-path /certs/ca.pem --user admin --password
```

```sql
-- 1. Every ingestion batch is a snapshot: copy the FIRST snapshot_id
SELECT snapshot_id, operation, committed_at
FROM lakehouse.bronze."transactions$snapshots" ORDER BY committed_at;

-- 2. Count rows now, and as they were at the first snapshot (paste your id)
SELECT count(*) FROM lakehouse.bronze.transactions;
SELECT count(*) FROM lakehouse.bronze.transactions FOR VERSION AS OF 1234567890;
quit
```

✅ **Expected:** after Step 11 there are at least two snapshots, and the old version has fewer
rows than the current one. Compare with Part 1: same Iceberg feature, different engine.

More examples: [lakehouse-platform/scripts/time_travel_demo.sql](../lakehouse-platform/scripts/time_travel_demo.sql).

---

## Stage D – Clean up (Step 14)

### Step 14 – Stop the applications 💻

| You want to... | Command |
|---|---|
| Pause and continue later (keeps all data) | `docker compose stop` |
| Continue after a pause | `docker compose up -d --wait` |
| Remove the containers but keep the data | `docker compose down` |
| Delete everything and start fresh | `docker compose down -v` |

✅ **Expected:** `docker compose ps` shows no running services.

> The platform uses a lot of memory. Stop it when you are not using it.

---

## Deliverables

Add to your team folder:

| # | Item | Comes from |
|---|---|---|
| 1 | Screenshot of the successful `lakehouse_daily` graph in Airflow | Step 6 |
| 2 | Screenshot of an Iceberg table's `data/` and `metadata/` folders in MinIO | Step 7 |
| 3 | Output showing masked PII and the denied bronze query | Step 8 |
| 4 | Screenshot of the Superset dashboard | Step 9 |
| 5 | Screenshot of the lineage graph in OpenMetadata | Step 10 |
| 6 | Gold row counts before and after the new business day | Step 11 |

**Questions**
1. For each row of the "From Part 1 to Part 2" table, explain in one sentence why a company
   needs the Part 2 tool instead of the Part 1 approach.
2. Why are bad rows sent to a quarantine table instead of being deleted or loaded into silver?
3. Why should the analyst see masked personal data, and the dashboard account only gold tables?
4. What is incremental loading, and why is it better than reloading all data every day?

---

## Troubleshooting

| Problem | Fix |
|---|---|
| A web page does not open | The service is not healthy yet. Run `docker compose ps -a` and wait for `(healthy)`. **OpenMetadata is always last** (up to 5 minutes after the others) |
| Build stops with `Failed to resolve`, `no such host`, `connection-failed` | Temporary network/DNS problem. Run `docker compose up -d --build --wait` again; it resumes |
| `...lakehouse-platform\.env: The system cannot find the file specified` | Do Step 3 |
| `superset-init` shows `(unhealthy)` while starting | Harmless: it is a setup job. Wait until it shows `Exited (0)` |
| A one-time job shows `Exited (1)` or another non-zero code | Read its log, e.g. `docker compose logs airflow-init`, then run Step 4 again |
| Trino says `Access Denied: Invalid credentials` | Check the username and password in [Step 8](#trino-usernames-and-passwords). The password is not shown while you type |
| Superset dashboard is empty | `lakehouse_daily` has not finished; check Airflow (Step 6) |
| OpenMetadata shows no tables or lineage | `governance_metadata_sync` has not finished; check Airflow |
| `lakehouse_daily` failed on its first run | Services were still starting. In Airflow, open the failed task and click **Clear** to retry |
| Port already in use | Another program uses that port: change the `PORT_*` value in `lakehouse-platform/.env` |
| Containers keep restarting / laptop very slow | Not enough memory: give Docker 12 GB, close other apps, or use Part 1 only |
| Need logs of one service | `docker compose logs -f <service>`, e.g. `docker compose logs -f trino` |

For the full technical reference, see [lakehouse-platform/README.md](../lakehouse-platform/README.md)
and [lakehouse-platform/docs/ARCHITECTURE.md](../lakehouse-platform/docs/ARCHITECTURE.md).
