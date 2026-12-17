# Week 8 – Enterprise Data Lakehouse Lab

Build a data lakehouse step by step: load raw files, clean them into trusted tables,
answer business questions with SQL, and use Apache Iceberg to travel back in time.

## Start here

This lab has **two parts and a problem set**. All are started from **this folder** with **one `compose.yaml`**.

| | **Part 1 – Core Lab** | **Part 2 – Platform Lab** |
|---|---|---|
| Status | **Required**, done in class | Optional, after class |
| Time | 3 hours | 2–3 hours (plus a 20–40 min first build) |
| Laptop | 8 GB RAM (Docker: 4 GB) | 16 GB RAM (Docker: 12 GB) |
| How you work | **Terminal only**, no web pages | **Browser tools**: Airflow, MinIO, Trino, Superset, OpenMetadata |
| Start command | `docker compose up -d --build lakehouse-lab` | `docker compose up -d --build --wait` (starts **all** applications) |
| Guide | 👉 [student/STUDENT_LAB_GUIDE.md](student/STUDENT_LAB_GUIDE.md) | 👉 [student/PLATFORM_LAB_GUIDE.md](student/PLATFORM_LAB_GUIDE.md) |

**Not sure? Start with Part 1.** Part 2 shows the same ideas with production-style tools.

**Recommended order:**

1. **Part 1** (class, guided): learn the concepts and run a lakehouse.
2. **[Problem Set 8](problem_set/HANDOUT.md)** (homework, graded): write the pipeline yourself, check it with the
   autograder, run a performance experiment and defend your design. It uses the Part 1 container, so
   an 8 GB laptop is enough.
3. **Part 2** (optional): see the same ideas on production-style tools.

> **"I ran `docker compose up -d --build lakehouse-lab` but no application runs."** That is correct:
> it starts only the Part 1 container, which has no web interface. To start **all applications**, run:
>
> ```bash
> docker compose up -d --build --wait
> ```
>
> Each web page opens only once its service is **healthy**. `--wait` handles that for you, or you can
> check with `docker compose ps`.

## First-time setup (both parts)

1. Install and start **Docker Desktop**.
2. Open a terminal in this folder (the one containing `compose.yaml`).
3. Create the settings file. Docker needs it for both parts:

   ```bash
   # Windows PowerShell
   Copy-Item lakehouse-platform\.env.example lakehouse-platform\.env
   # macOS / Linux
   cp lakehouse-platform/.env.example lakehouse-platform/.env
   ```

4. Start the lab. **Choose one** of these commands:

   ```bash
   # Start ALL applications (Part 2): Airflow, Superset, Trino, MinIO, OpenMetadata, ... (needs ~12 GB for Docker)
   docker compose up -d --build --wait

   # Start ONLY the Part 1 lab container: terminal only, no web pages (8 GB laptop)
   docker compose up -d --build lakehouse-lab
   ```

   | Command | What starts | Web pages? | Ready when |
   |---|---|---|---|
   | `docker compose up -d --build --wait` | **All 18 services** | Yes, see [All applications](#all-applications) | The command finishes (`--wait` waits until every service is healthy) |
   | `docker compose up -d --build lakehouse-lab` | 1 container, `lakehouse-lab` | **No**, use `docker compose exec lakehouse-lab bash` | A few seconds |

   The first start of all applications takes 20–40 minutes, because Docker builds the images.
   After that it takes about 3 minutes.

5. Check what is running:

   ```bash
   docker compose ps
   ```

6. Continue with the guide for your part.

## What you will learn

- Why companies moved from **data warehouses** to **data lakes** to **data lakehouses**
- The **Bronze → Silver → Gold** layers: raw data, cleaned data, business-ready data
- How a **table format** (Apache Iceberg) turns files into reliable tables with snapshots and time travel
- How a **processing engine** (Spark) and a **query engine** (Spark SQL / Trino) use those tables
- In Part 2: orchestration, dashboards, data quality, access control and lineage

## All applications

| Application | Part | Address | Login (from `lakehouse-platform/.env`) |
|---|---|---|---|
| Lab container (Spark + Iceberg) | 1 | terminal: `docker compose exec lakehouse-lab bash` | – |
| Airflow (pipelines) | 2 | http://localhost:18080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO (object storage) | 2 | http://localhost:19001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Trino (SQL engine) | 2 | https://localhost:18443 (monitoring), SQL in the terminal: Part 2 Step 8 | `analyst` / `ChangeMe-Analyst-2026`, [all Trino users](student/PLATFORM_LAB_GUIDE.md#trino-usernames-and-passwords) |
| Superset (dashboards) | 2 | http://localhost:18088/superset/dashboard/retail-banking/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| OpenMetadata (catalog, lineage) | 2 | http://localhost:18585 | `admin@open-metadata.org` / `admin` |
| Spark UI | 2 | http://localhost:14040 | – |
| Nessie (catalog API) | 2 | http://localhost:19120/api/v2/trees | – |

## Quick reference

Run from this folder. 🐳 = run inside the lab container shell.

| Task | Command |
|---|---|
| Start **Part 1 only** | `docker compose up -d --build lakehouse-lab` |
| Start **all** applications, wait until healthy | `docker compose up -d --build --wait` |
| Show status | `docker compose ps -a` |
| Open the lab container shell | `docker compose exec lakehouse-lab bash` |
| Generate data 🐳 | `python /workspace/scripts/generate_data.py` |
| Build the lakehouse 🐳 | `bash /workspace/scripts/run_lab.sh` |
| Run the business queries 🐳 | `bash /workspace/scripts/run_queries.sh` |
| Open a SQL prompt 🐳 | `bash /workspace/scripts/lakesql.sh` |
| Grade the problem set 🐳 | `bash /workspace/problem_set/grade.sh` |
| Logs of one service | `docker compose logs -f <service>` |
| Stop everything, keep data | `docker compose stop` |
| Remove containers, keep data | `docker compose down` |
| Delete everything incl. Part 2 data | `docker compose down -v` |

## Folder map

```
week08_data_lakehouse_lab/
├── README.md                 ← you are here
├── compose.yaml              ← ONE file for all applications (includes lakehouse-platform)
├── Dockerfile                ← Part 1 lab container (Spark + Iceberg)
├── student/
│   ├── STUDENT_LAB_GUIDE.md  ← Part 1 guide (start here)
│   └── PLATFORM_LAB_GUIDE.md ← Part 2 guide
├── scripts/                  ← Part 1 scripts (generate data, build, query)
├── problem_set/              ← Problem Set 8: handout, starter code, autograder, experiment
├── data/, warehouse/         ← Part 1 generated files and Iceberg tables (created by the lab)
├── lakehouse-platform/       ← Part 2 platform: services, pipelines, dbt, settings (.env)
└── instructor/               ← runbook, assessment checklist, architecture notes
```

## For instructors

- Delivery plan, answer guide and rubric: [instructor/INSTRUCTOR_RUNBOOK.md](instructor/INSTRUCTOR_RUNBOOK.md)
- Marking sheet: [instructor/ASSESSMENT_CHECKLIST.md](instructor/ASSESSMENT_CHECKLIST.md)
- Problem set marking guide, solution and student release: [instructor/PROBLEM_SET_GUIDE.md](instructor/PROBLEM_SET_GUIDE.md)
- Part 1 design notes: [instructor/ARCHITECTURE_NOTES.md](instructor/ARCHITECTURE_NOTES.md)
- Part 2 technical reference: [lakehouse-platform/README.md](lakehouse-platform/README.md) and
  [lakehouse-platform/docs/ARCHITECTURE.md](lakehouse-platform/docs/ARCHITECTURE.md)

Test Part 1 on a representative 8 GB laptop before class. The first run needs internet access
to download the Docker image and the Iceberg package from Maven Central.

### Technical notes

- `compose.yaml` uses Compose `include:` (Docker Compose v2.20 or newer) to pull in
  `lakehouse-platform/docker-compose.yml`. Both files use the project name `lakehouse`, so running
  compose from either folder manages the same containers and volumes.
- Part 1 pins **Spark 3.5.6** with **`iceberg-spark-runtime-3.5_2.12:1.9.1`**, a matched pair.
  Never upgrade only one of them.
- The Part 1 image is pinned to `python:3.11-slim-bookworm` (Debian 12), because Debian 13 no
  longer ships OpenJDK 17, which Spark 3.5 requires.
- `.gitattributes` keeps `.sh` files with Linux (LF) line endings, so they run in the container
  even when the repository is cloned on Windows.

All data is synthetic and contains no real customer information.
