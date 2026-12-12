# Problem Set 8: Building a Reliable Lakehouse Pipeline

| Work | Points | Expected effort | Before you start |
|---|---|---|---|
| Individual | 100 (80 code, 20 written) | 6–10 hours | Finish [Part 1](../student/STUDENT_LAB_GUIDE.md) |

Your instructor announces the due date and the late policy.

In Part 1 you ran a pipeline that someone else wrote, on data that arrived once and almost clean.
Real data is not like that. Files are delivered twice. A source system adds a column without
telling you. Corrections arrive late and out of order. In this problem set you **write** the
pipeline that survives all of this, and you measure why table layout matters.

## Learning objectives

After this problem set you can:

1. Design ingestion that is **idempotent** and keeps **lineage**.
2. Handle **schema evolution** without rewriting old data.
3. Turn data quality rules into code that never loses a row silently.
4. Use `MERGE` to apply late and out-of-order updates correctly.
5. Join facts to the reference value that was valid **at that time** (an as-of join).
6. Use snapshots to audit a change.
7. Run a small performance experiment and argue from evidence.

## Readings

Read 1 before you start. Use the others as references.

1. Armbrust et al., [Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf), CIDR 2021
2. Armbrust et al., [Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf), VLDB 2020
3. [Apache Iceberg table specification](https://iceberg.apache.org/spec/)
4. Iceberg 1.9.1 with Spark: [writes](https://iceberg.apache.org/docs/1.9.1/spark-writes/) and [procedures](https://iceberg.apache.org/docs/1.9.1/spark-procedures/)

## Getting started

Start the lab container and open a shell in it (Part 1, Steps 4 and 5), then run:

```bash
bash /workspace/problem_set/grade.sh
```

✅ **Expected:** 14 tests, all `not implemented yet`, and `Code score: 0/80`. Your setup works.

| File | Purpose | Do you edit it? |
|---|---|---|
| `pipeline.py` | Starter code: your solution goes here | **Yes, submit** |
| `answers.md` | Template for the written answers | **Yes, submit** |
| `grade.sh`, `grade.py` | Autograder | No |
| `datagen.py` | Creates the test data | No |
| `experiment.sh`, `experiment.py` | Performance experiment for Exercise 7 | No |

Edit the files on your laptop with any editor; the container sees the changes at once.
To look at the input files:

```bash
python /workspace/problem_set/datagen.py
head -5 /tmp/ps8_data/batch1.csv /tmp/ps8_data/batch2.csv /tmp/ps8_data/fx.csv
```

### The autograder

```bash
bash /workspace/problem_set/grade.sh --exercise 3    # grade one exercise
bash /workspace/problem_set/grade.sh --seed 123      # use different data
```

- Each exercise is graded **independently**. If you are stuck, go on to the next one.
- Your final grade uses a **seed you do not know**. Code that only works for the default data
  will fail, so try several seeds.
- The grader works in its own temporary warehouse. Your Part 1 tables are safe.

---

## The data

A fictional payments company sends you two deliveries and a table of exchange rates.

| File | Content |
|---|---|
| `batch1.csv` | First delivery, with untidy text, duplicated rows and invalid rows |
| `batch2.csv` | Second delivery: new transactions, status updates, **late stale versions**, and a **new column** `channel` |
| `fx.csv` | KHR per 1 USD for each date, but **not for every date** |

Each transaction row has `transaction_id`, `customer_id`, `amount`, `currency`, `status`,
`event_time` (when the payment happened) and `updated_at` (when this version was written).
The same transaction can arrive several times with different `updated_at` values.

The docstring of each function in `pipeline.py` is the **exact specification**. This handout
explains the ideas behind it.

---

## Exercise 1: Idempotent ingestion (10 points)

Implement `ingest_bronze`. Bronze is your evidence of what the source really sent, so store every
value as a string, unchanged, and record where each row came from.

Jobs crash and get restarted, so the same file *will* be loaded twice. Loading a batch again must
leave the table as if it had been loaded once.

> **Hint.** Reading the table to see whether the batch exists, then appending, is not safe if a
> job failed halfway. Can you *replace* a batch in a single commit?

## Exercise 2: Schema evolution (10 points)

The second delivery has a column that Bronze does not know. Extend `ingest_bronze` to add it. Old
rows must read as NULL there. An old-format file must still load afterwards.

> **Think about it.** Why does Iceberg not need to rewrite the old Parquet files? Look for
> "column ids" in the specification.

## Exercise 3: Data quality with a quarantine (20 points)

Implement `split_valid`. Deleting bad rows silently hides problems; failing the whole load stops
the business. The middle way is to quarantine each bad row **with a reason**.

The important property is an invariant: every input row is in *exactly one* output.

> **Hint.** SQL has three-valued logic. What is `NULL IN ('USD', 'KHR')`? What is its negation?
> What does a filter do with the answer?

> **Think about it.** Why is `amount` a `DECIMAL(18,2)` and not a `DOUBLE`?

## Exercise 4: Late and out-of-order updates (20 points)

Implement `upsert_silver` with `MERGE INTO`. Silver has one row per transaction: the version with
the latest `updated_at`, whatever order the versions arrive in.

Test your idea on paper first. A transaction is SUCCESS with `updated_at` 10:05. Then a delayed
message arrives that says PENDING with `updated_at` 10:02. What must Silver contain? And what if
both versions are in the same delivery?

> **Hint.** `MERGE` fails if several source rows match the same target row.

## Exercise 5: Revenue in one currency (10 points)

Implement `build_gold`. In Part 1 you learned not to add USD and KHR. Now convert properly: each
transaction uses the most recent rate **on or before** its date.

> **Hint.** A join on equal dates loses the days without a rate. Try to turn each rate into an
> interval: valid from its own date until the next rate.

## Exercise 6: Audit with time travel (10 points)

Implement `status_changes`. An auditor asks: *"Which payments changed status between these two
versions of the table?"* Answer from the snapshots, without any log table.

## Exercise 7: Experiment on small files (10 points, written)

Frequent small loads create many small files. Measure what they cost. The script stores the same
two million rows in three layouts (many small files, compacted, compacted and sorted) and times
two queries on each.

1. **Predict first.** Before running anything, write in `answers.md` which layout wins for each
   query, and roughly by how much.
2. Run it (about 2–4 minutes) and record the table:

   ```bash
   bash /workspace/problem_set/experiment.sh
   ```

3. Run it twice more with a different `--files` value (for example 50 and 800).
4. Explain the results. Use these ideas: the cost of opening a file, the minimum and maximum
   statistics that Iceberg keeps per file, and file skipping.
5. Name **one weakness** of this experiment and how you would fix it.

Wrong predictions cost no points. Results without an explanation do.

## Exercise 8: Design questions (10 points, written)

Answer each in **at most 150 words**.

1. **(3)** Two jobs commit to the same Iceberg table at the same moment. Explain what happens, and
   why readers never see a half-finished write.
2. **(3)** Your `MERGE` uses `updated_at` from the source system. Describe a realistic situation
   where this gives a wrong result, and propose a fix.
3. **(4)** Someone proposes: "Skip Bronze and load straight into Silver. It saves storage." Give
   the strongest argument **for** this, the strongest argument **against**, and your decision for
   a payments company.

## Challenge (optional, no points)

**Write–audit–publish.** Extend your pipeline so that new data is written to an Iceberg *branch*,
checked there, and only then published to `main`. Readers of `main` must never see data that
failed a check. Describe your design and show that it works.

---

## Submission

Submit two files: `pipeline.py` and `answers.md`. Before you submit:

- [ ] `grade.sh` passes with the default seed **and** at least two others
- [ ] `pipeline.py` contains no absolute paths, no prints and no test code
- [ ] `answers.md` is complete, including your prediction and your collaboration statement

## Grading

| Part | Points | How |
|---|---|---|
| Exercises 1–6 | 80 | Autograder, with an unknown seed |
| Exercise 7 | 10 | Prediction 2, data 3, explanation 4, weakness 1 |
| Exercise 8 | 10 | Correct (about half) and well argued (about half) |

The instructor may reduce the code score if the code passes only because it is tailored to the
tests.

## Collaboration and academic integrity

Unless your instructor says otherwise:

- **Allowed:** discussing ideas and the handout with classmates, reading documentation, and asking
  for help with an error message.
- **Not allowed:** sharing or copying code or written answers, or looking at a solution.
- **You must be able to explain every line you submit.** Your instructor may ask you to.
- **State your help.** In `answers.md`, name the people you worked with and the tools you used,
  including AI assistants, and what you used them for.

## If you are stuck

| Symptom | What to check |
|---|---|
| A test fails and the message is too short | The full Spark log is in `/tmp/ps8_grade.log` |
| `MERGE` complains that several source rows match | Exercise 4 hint |
| Row counts are off by one in Exercise 3 | A NULL made a condition neither true nor false |
| `CANNOT_FIND_DATA` in Exercise 2 | The file lacks a column that the table already has |
| Passes with seed 8 but not with another | Your code depends on the order of rows |

When you ask for help, bring the failing test, the message, and what you already tried.
