# Instructor Guide: Problem Set 8

**Do not give this folder to students.** It contains the solution. Create a clean student copy:

```bash
docker compose exec lakehouse-lab python /workspace/instructor/make_student_release.py
```

This writes `dist/week08_student_release.zip` without `instructor/`, your `.env` and generated
data. If you share the lab through Git instead, keep `instructor/` in a separate private repository:
deleting it later does not remove it from the history.

## Before you assign it

1. Set the due date, the late policy and the weight against the Part 1 lab.
2. Review the collaboration policy in [HANDOUT.md](../problem_set/HANDOUT.md), especially the AI rule.
3. The 6–10 hours is an estimate. The answer template asks for hours spent, so adjust it next year.

## Grading the code (80 points)

Choose one secret seed and use it for everybody. Copy submissions to a folder inside the project,
for example `submissions/` (ignored by Git), then run in the lab container:

```bash
# Check that the reference solution gets 80/80 with your seed
bash /workspace/problem_set/grade.sh --seed 4242 --submission /workspace/instructor/solutions/pipeline.py

# Grade a student and keep the details
bash /workspace/problem_set/grade.sh --seed 4242 \
  --submission /workspace/submissions/alice/pipeline.py --json /workspace/submissions/alice/result.json
```

> Submissions are programs that run with access to the mounted project folder, and the result is
> written by the same process that runs the student's code. Skim each file first, and grade in a
> copy of the project that does not contain other students' work.

Expected values are computed in plain Python in `grade.py`, independently of Spark.

### Mistakes each exercise is designed to reveal

| Ex | Typical mistake | Lesson |
|---|---|---|
| 1 | Plain append, or `inferSchema` | Retries are normal; Bronze is evidence |
| 2 | Only handles new columns, not a later old-format file | Evolution works in both directions |
| 3 | `~isin(...)` without a NULL check, so a row disappears or is accepted | Three-valued logic; check the invariant |
| 4 | Update without comparing `updated_at`; no deduplication of the source | Arrival order is not event order |
| 5 | Equality join on date; adding KHR to USD | Reference data is valid over intervals |
| 6 | Comparing with the current table instead of the given snapshot | Snapshots are explicit versions |

## Marking Exercise 7 (10 points)

One run on the development machine (2 CPUs, 400 files, 2 million rows). Absolute times differ per
laptop; the ranking should not.

| Layout | Files | Full scan (median ms) | Filter on id (median ms) |
|---|---:|---:|---:|
| Small files | 400 | 2443 | 2264 |
| Compacted | 6 | 349 | 465 |
| Compacted and sorted | 5 | 148 | 84 |

With `--files 50`, the small-file layout took 740 / 941 ms; with `--files 800`, 3653 / 3270 ms. The
compacted layouts stayed between 240 and 510 ms, and the ranking was the same.

| Points | Look for |
|---|---|
| 2 | A specific prediction for both queries, right or wrong |
| 3 | Complete results for three values of `--files` |
| 4 | Each file costs an open, a footer read and scheduling, so 400 files are slow although the bytes are equal. Compaction alone does not help file skipping, because ids are scattered and every file's min–max range covers the filter. After sorting, the ranges hardly overlap, so most files are skipped |
| 1 | A real weakness (below) |

Good weaknesses: the layouts always run in the **same order**, so later ones profit from a warm JVM
and cache (visible here: the sorted full scan is faster although it skips nothing); one machine and
a local disk, while object storage has higher latency per request and would punish small files more;
few repetitions; only one data size. Fixes: random order, a fresh process per layout, more repeats.

## Marking Exercise 8 (10 points)

**8.1 (3)** Iceberg uses optimistic concurrency. Each writer prepares new data and metadata files,
then atomically swaps the pointer to the current metadata. One wins. The other detects that the
base version changed, checks for conflicts, and retries or fails. Readers use the snapshot that was
current when they started, so they see all of a commit or nothing. *Excellent answers* note that
the atomic swap is the catalog's job, and that the Hadoop catalog in this lab relies on an atomic
rename, which object stores often do not provide.

**8.2 (3)** For example: clock differences between servers, two updates with equal timestamps, a
correction that does not change `updated_at`, or time zone errors. Fixes: a sequence number or
database log position (CDC), or a deterministic tie-breaker. Simply using arrival time is not a
fix: that is the problem Exercise 4 solves.

**8.3 (4)** *For:* less storage and delay, and fewer copies of personal data to protect. *Against:*
without the raw data you cannot replay after a bug in the cleaning code, or prove what the source
sent. For payments most students will keep Bronze, perhaps with a retention period. Accept the
other decision if it answers the replay and audit arguments.

## Discussion in class (20 minutes)

1. Show the Exercise 3 NULL bug and ask who lost a row without noticing.
2. Compare predictions for Exercise 7 before showing results.
3. Ask which tests are missing. Examples: two writers at once, or ties in `updated_at`.
