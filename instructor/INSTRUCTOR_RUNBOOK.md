# Instructor Runbook – Week 8 Data Lakehouse
## Three-hour delivery plan

### Class constraints
- 3 hours total.
- Teams of 3–4.
- One laptop per team, 8 GB RAM.
- Recommended: pre-pull/build the container and pre-download Spark's Iceberg package before class.

### Teaching position

This is a deliberately small, single-node implementation for teaching. It demonstrates the lakehouse pattern, not a production-ready distributed deployment. The data lake folder is local filesystem storage, not S3 object storage. The catalog is a local HadoopCatalog. Spark runs in local mode. Trino, Airflow, Kafka, access-control services and a remote object store are excluded to protect the 8 GB memory budget and the 3-hour learning objective.

### Before class (30–45 minutes, instructor preparation)

1. Test on a representative 8 GB laptop.
2. Install Docker Desktop and ensure Docker has at least 4 GB memory available.
3. Create `lakehouse-platform/.env` from `.env.example` (the root `compose.yaml` needs it), then build only the Part 1 image: `docker compose build lakehouse-lab`. A plain `docker compose build` would also build all Part 2 images.
4. Start once and follow Steps 4–12 of the student guide (generate data, `bash /workspace/scripts/run_lab.sh`, `bash /workspace/scripts/run_queries.sh`, time travel).
5. Confirm expected counts: Bronze transactions = 1,205; Silver transactions = 1,200; customers = 80.
6. Keep a known-good copy of the generated `warehouse` directory as a fallback.
7. Ask teams to nominate one laptop as the execution host.

### Three-hour agenda

The agenda follows the stages and steps of [student/STUDENT_LAB_GUIDE.md](../student/STUDENT_LAB_GUIDE.md).

| Time | Student guide section | Instructor action |
|---|---|---|
| 00:00–00:15 | Before you start: concepts | Tell the warehouse → lake → lakehouse story, walk through the comparison table, assign roles |
| 00:15–00:35 | Stage A – Set up (Steps 1–5) | Help teams start Docker and open the container shell |
| 00:35–01:15 | Stage B – Build (Steps 6–8) | Teams generate data and run the Spark + Iceberg pipeline |
| 01:15–01:25 | Break / checkpoint | Confirm row counts (1,205 / 1,200 / 80) and resolve blockers |
| 01:25–02:00 | Stage C – Analyze (Steps 9–10) | Teams run the queries and interpret results |
| 02:00–02:25 | Stage D – Iceberg (Steps 11–12) | Teams inspect snapshots and do the time-travel rollback |
| 02:25–03:00 | Stage E – Submit (Steps 13–14) | 2-minute demo per team; connect to production architecture; collect evidence |

### Instructor explanation

- **Bronze:** raw source data is retained with minimal changes.
- **Silver:** data is standardized, typed, validated and deduplicated.
- **Gold:** business-oriented aggregates support reporting and analysis.
- **Parquet:** columnar file format used for efficient analytical storage.
- **Iceberg:** table format that tracks schemas, manifests, snapshots and table metadata.
- **Spark:** distributed processing engine; here it runs in local mode.
- **Catalog:** resolves table names to table metadata and storage locations.

### Expected checkpoints

| Checkpoint | Expected |
|---|---:|
| Generated transaction rows | 1,205 |
| Bronze transaction rows | 1,205 |
| Silver transaction rows | 1,200 |
| Customer rows | 80 |
| Product rows | 4 |
| Duplicate transaction IDs removed | 5 |
| Gold daily / city summary rows | 62 / 10 |
| Q1 status counts (SUCCESS / PENDING / FAILED) | 728 / 240 / 232 |
| Time travel (Step 12): after delete → past version → after rollback | 960 → 1,200 → 1,200 |

### Answer guide

1. **Most frequent status:** the generated data is random but weighted toward SUCCESS (three of five choices), so SUCCESS should normally be the largest category. Exact counts are reproducible with the fixed seed.
2. **Highest-value city:** results are generated deterministically. Students should group by both city and currency; never combine KHR and USD without an explicit conversion policy.
3. **Bronze vs Silver:** five duplicated transaction rows are present in the source; Silver drops duplicate transaction IDs and filters invalid records.
4. **Useful Gold table:** daily summary supports operational trend reporting; city summary supports geographic performance comparisons.
5. **Enterprise additions:** S3-compatible object storage, shared REST catalog, distributed Spark, Trino, orchestration (Airflow), data quality checks, lineage/catalog, IAM/RBAC, secrets, encryption, monitoring, CI/CD, backup and lifecycle management.

### Assessment rubric (100 points)

| Criterion | Marks | Evidence |
|---|---:|---|
| Environment and reproducibility | 10 | Compose runs; team can explain setup |
| Ingestion and Bronze | 15 | CSV/JSON inputs and Bronze tables |
| Spark transformation | 20 | Type casting, standardization, validation, deduplication |
| Iceberg tables | 20 | Silver/Gold tables and metadata inspection |
| Analytics | 20 | Correct SQL and interpretation; currency handled correctly |
| Communication | 15 | Architecture explanation, evidence and team demo |

### Common troubleshooting

- **Maven download failure:** check internet access; pre-run once before class. If class network blocks Maven Central, use a prepared image/cache or distribute a tested offline image.
- **Docker memory pressure:** use one laptop per team, `local[2]`, 2 GB driver heap, and 4 GB container limit. Close IDEs and browser tabs.
- **Build takes too long:** instructor provides a prebuilt warehouse as a fallback, but students must still explain the pipeline and query tables.
- **Iceberg class not found:** verify the package coordinate exactly matches Spark 3.5 / Scala 2.12.
- **Port conflicts:** none expected; no host ports are published.

### Homework

Problem Set 8 follows this session. See [PROBLEM_SET_GUIDE.md](PROBLEM_SET_GUIDE.md) for the solution,
the marking guide and the script that builds a student copy without solutions.

### Scope boundary

Do not attempt to add Kafka, Trino, Airflow, MinIO/SeaweedFS or a dashboard during this 3-hour session. Present them as next-stage architecture components. The optional [Part 2 – Platform Lab](../student/PLATFORM_LAB_GUIDE.md) covers them after class on laptops with 16 GB or more.
