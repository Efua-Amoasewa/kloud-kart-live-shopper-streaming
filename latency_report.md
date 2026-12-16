# Landed-to-queryable report

## Target

A file's rows must be queryable in PostgreSQL **within 30 seconds of the
file landing** in the folder, shown on a real run. The bar applies to every
file, so the report gives the median, the 95th percentile and the worst file.

## Method

- **Hardware / container spec:**
  * Intel Core i7-10510U laptop, Windows 11, Docker 29.9.3 on WSL2 (kernel 6.18.58.1).
  * The Spark container is pinned to **2 CPUs and 4 GB** (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, driver memory 2 GB). The job runs Spark 4.1.3 as `local[2]`, matching the 2 CPUs: the JVM sees all 8 host CPUs.
  * PostgreSQL 16.16 runs in its own container (no limit set by the bundle).
  * The feed simulator runs in its own container with the same 2-CPU / 4 GB limits, so it never takes the job's CPUs.
  * Every run log records the CPU model, the container's CPU and memory limits and the Python version (`evidence/run_logs/`).
- **What was timed, from which event to which event:**
  * From the moment the file **landed**: its modification time, set as the simulator finishes writing it, just before it renames the file into place.
  * To the moment its rows were **visible to queries**: the commit time of the database transaction that stored them, read from the database clock in the same transaction (`live.file_freshness`).
  * Both clocks are the same machine's clock (one WSL2 kernel).
  * An **outside probe** (`jobs/probe_freshness.py`) checks this without trusting it. From its own container and database connection it notes when each file appears in the folder and when its rows become visible, every 0.2 s.
- **Runs, warm or cold, and which figure is reported:**
  * Every file of every run is reported, warm and cold alike. The first batch after a start includes Spark's ~10 s warm-up, and it stays in the figures.
  * Median, p95 and worst are over files, not batches.
  * The drill outage is reported separately as its own scenario.
- **How to reproduce:**
  * `runbook.md` "Start everything"; then a feed (`README.md` Quick start).
  * Afterwards: `SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds_to_queryable) ... FROM live.file_freshness`.
  * The load test: `docker compose run --rm --no-deps spark python3 /opt/kloudkart/jobs/load_test.py`.

## Results

Every scenario below ran on the Spark job at the settings in
`jobs/settings.py`: a 5 s trigger and at most 200 files per batch.
"Runs" counts the runs and the files measured.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Normal feed (26 events/s), official run, every file outside the drill outage | 1 run, 366 files | 3.63 s | 5.96 s | 9.74 s | **Yes**: 0 of 366 files over 30 s |
| Same run, checked by the outside probe (its last 6 minutes) | 1 run, 119 files | 3.29 s | 5.54 s | 6.37 s | **Yes** |
| Re-upload of the afternoon during that run (200 re-sent files, plus the last normal file the query also caught) | 1 run, 201 files | 3.40 s | 5.59 s | 5.98 s | **Yes** |
| Flash sale (double traffic, ~59 events/s), official run on a fresh state | 1 run, 200 files | 3.68 s | 5.91 s | 15.55 s | **Yes**: the worst is the first file after the job's start, Spark's warm-up included |
| Same flash sale, checked by the outside probe | 1 run, 200 files | 3.67 s | 5.91 s | 15.6 s | **Yes** |
| Drill 1 rehearsal: job killed mid-batch, restarted from the runbook | 1 run, the 33 files that landed between the last commit before the kill and the moment the job was fresh again (32 of them waited for the restart) | 50.02 s | 91.66 s | 94.35 s | **No**, as expected: the job was down from the kill until the runbook restart 67 s later. The alert fired 31 s after the kill (postmortem.md) |
| Drill 2 rehearsal: planned switch to a new scoreboard and a new checkpoint | 1 run, the 16 files that landed during the switch | 24.95 s | 45.25 s | 47.51 s | **No** for 6 of the 16, as expected during a planned stop of about 50 s. The alert fired and cleared (`evidence/drill2_rehearsal/`) |
| Load test, Spark: highest rate held (2,560 events/s) | 1 run (a 3-minute step), 5,715 files | 8.96 s | 14.57 s | 18.38 s | **Yes**; broke at 5,120 (below) |

Sources:

- `evidence/official_run/freshness_normal_run.csv`, `freshness_replay.csv` and `freshness_flash_sale.csv`;
- `evidence/probe/20261216T104243Z-outside_probe.json` and `20261216T105528Z-outside_probe.json`;
- for the load-test row, `evidence/load_test/20261216T092045Z-load_test.json`.

**The 30-second bar held on every real run**, normal, re-upload and flash
sale, with the worst file at 15.6 s. It failed only while the job was dead
in the Drill 1 rehearsal: freshness depends on the job running, and the
alert is what covers that.

The outside probe and the pipeline's own timing agree to within half a
second at the median and at p95. On the flash sale, where both measured the
same 200 files, the median and p95 match to 0.02 s and the worst to 0.05 s. The
self-reported numbers can be trusted.

### Load test: the Spark job against rising rates

`jobs/load_test.py` asked the simulator for a rate for 3 minutes, waited for
the job to catch up, and measured every file of the step. Each step used its
own seed (`cohort_1-load-<rate>`): re-running one cohort re-sends the same
event ids (data_findings F-11), and the job would then be measuring duplicates.
Source: `evidence/load_test/20261216T092045Z-load_test.json`.

| Rate asked (events/s) | Rate achieved by the simulator | Committed by the job | Median | p95 | Worst | Backlog cleared after the step | Held 30 s? |
|---|---|---|---|---|---|---|---|
| 26 (today's normal feed) | 26.0 | 26.0 | 4.18 s | 6.52 s | 8.56 s | at once | yes |
| 80 (tripled) | 80.0 | 80.0 | 3.60 s | 5.71 s | 6.59 s | 6.0 s | yes |
| 160 (tripled, plus a flash sale) | 160.0 | 159.9 | 3.50 s | 5.66 s | 7.99 s | 4.0 s | yes |
| 320 | 320.0 | 319.8 | 3.50 s | 5.72 s | 6.50 s | 4.0 s | yes |
| 640 | 640.0 | 639.8 | 4.11 s | 6.43 s | 7.77 s | 6.1 s | yes |
| 1,280 | 1,280.0 | 1,278.8 | 5.67 s | 8.29 s | 9.94 s | 8.2 s | yes |
| 2,560 | 2,560.0 | 2,557.9 | 8.96 s | 14.57 s | 18.38 s | 8.2 s | yes |
| **5,120** | 5,120.0 | **3,889.2** | 103.55 s | 151.65 s | 159.00 s | **not within 2 min** (2,747 files waiting) | **no** |

**The breaking point is between 2,560 and 5,120 events a second**, 100 to 200
times today's feed. The simulator reached every rate it was asked for, so
this is the job's limit, not the generator's.

At 5,120 the container's CPU reached 204% of its 200% allowance (both
CPUs full, `evidence/load_test/container_usage_during_load_test.csv`). The
job committed full 200-file batches back to back: about 16,000 lines a
batch, a median 6.5 s apart (3.2-9.2 s), each written to the database in a
median 1.3 s (at most 3.0 s), from the job's log between 09:42:50 and
09:46:00 (`evidence/run_logs/20261216T091850Z-stream_events.jsonl`). The backlog cleared once the feed slowed. The reconciliation
afterwards still found every one of the 1,916,736 lines in exactly one place
(`evidence/reconciliation/20261216T095035Z-reconciliation.json`).

The same test against the simpler design is in ADR-004. The plain-Python
poller held 5,120 events a second and broke at 10,240.

## Before / after

The same load steps, the Spark job (before) against the plain-Python poller
(after). Both ran on the same 2 CPUs / 4 GB, committing through the same
database transaction. p95 seconds to queryable:

| Query / stage | Before (Spark) | After (poller) | Change |
|---|---|---|---|
| 26 events/s, p95 | 6.52 s | 4.68 s | -28% |
| 160 events/s (tripled flash sale), p95 | 5.66 s | 4.92 s | -13% |
| 2,560 events/s, p95 | 14.57 s | 3.60 s | -75% |
| 5,120 events/s | broke (p95 151.65 s) | held (p95 1.57 s) | Spark's limit; not the poller's |
| Container memory at 160 events/s | 885 MiB | 24 MiB | -97% |

## Caveats

- **One machine, one feed.** Every figure is from one laptop (above),
  pinned to 2 CPUs and 4 GB for the job. The simulator sends the same feed
  on every run of a cohort, which makes runs comparable but is not a
  sample of real days.
- **PostgreSQL had no CPU limit.** The bundle sets none for the database.
  Its work is outside the job's 2 CPUs, as it would be on a separate
  database server. At the breaking point the database was not the
  bottleneck: each ~16,000-line batch took a median 1.3 s to write, while
  both of the job's CPUs were full (204%).
- **The 5 s trigger sets the floor.** At low volume a file waits for the next
  batch (0-5 s) and then about 1 s of work: hence a median near 3.5 s
  whatever the rate. A 1-2 s trigger would lower that, at the cost of more
  batches with nothing to do. It was not measured, because the bar is met with room.
- **The first batch after a start is slow.** About 10-15 s for Spark to warm
  up (the flash sale's worst file, 15.55 s). After a restart, freshness
  briefly runs worse than in steady state.
- **The landing folder grows.**
  * At the end of the 2,560 events-a-second step it held 12,051 files, and the job still held the bar. By the end of the load test it held 23,522.
  * A day at today's rate is about 28,800 files. The job lists the whole folder on every batch, and how listing time grows over weeks was not measured.
  * Moving processed files to an archive folder each night keeps the folder small (runbook, Known gaps).
- **A frozen job does not survive a long freeze.** Frozen for 16.5 minutes in the regression run (to show the alert's 15-minute reminder), Spark's internal worker stopped itself on resuming, after missing its heartbeats for more than about 10 minutes. The job had to be restarted (runbook, "Is it healthy?"). A 75-second freeze, in the pause test, recovered by itself.
- **Three-minute load steps.** They show capacity and the breaking point, not
  hours of sustained load. Memory stayed between 0.9 and 1.4 GB across all steps,
  so nothing suggests a slow leak, but a day-long run was not done.
- **The landing folder is a Docker volume**, not a Windows folder (README).
  On a Windows bind mount, listing tens of thousands of small files is
  slower. That cost was not measured, because the volume avoids it.
- **"Landed" is the file's modification time**, set when the storefront finishes writing it, a moment before it renames the file into the folder. The measured wait is therefore a few milliseconds longer than the truth, never shorter.
