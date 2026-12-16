# Lab 05B walkthrough: each step, its files, and the question it answers

For presenting the work. Each step says which files hold it, how to run
it, and the question a reviewer is likely to ask, with the answer and where
the proof is. Run every command from the repository folder.

Every time and rate below was measured on one laptop (Intel i7-10510U),
with the streaming job pinned to 2 CPUs and 4 GB.

## Step 1: Set up without writing a password down

**Files:**

- `.env.example` (provided), `.env` (yours, never committed), `.gitignore`;
- `docker-compose.override.yml`, `environment.lock.txt`.

**Run:** `docker compose up -d --build`, then `docker compose --profile alerts up -d`.

**Likely question:** *Where is the database password?*
Only in `.env`, which git ignores. The job reads it from the environment,
which docker-compose fills from `.env`. No password is in code, a report or
a commit; a search of every commit for the value finds nothing.

**Likely question:** *Why are the landing folder and checkpoints Docker volumes?*
This repository sits in a synced Windows folder. Tens of thousands of small
files there would be slow to list and would all be uploaded. The compose
file's own comments suggest volumes (README, "Two setup choices").

## Step 2: Look at the feed before building anything

**Files:** `jobs/profile_feed.py`, `evidence/diagnosis/*-feed_profile.json`, `data_findings.md`.

**Run:** `docker compose exec spark python3 /opt/kloudkart/jobs/profile_feed.py`

**Likely question:** *How did you detect each problem?*
The profiler reads the raw files with Python's CSV reader and none of the
pipeline's rules. For example:

- pesewa prices are exactly 100.0 times the product's cedi price on all 356 comparable rows;
- re-sends are old ids whose content equals another row of the same file.

Each finding's "How I detected it" names the measurement.

## Step 3: Make the database the judge of what is counted

**Files:** `jobs/sql/001_live_schema.sql`, `jobs/sql/002_views.sql`, `jobs/sql/003_product_catalogue.sql`, ADR-002.

**Likely question:** *Why not de-duplicate in Spark?*

- Spark's de-duplication state forgets old ids after a watermark, and the outage re-sent an afternoon.
- It also disappears with a lost checkpoint.

Here, `event_id` is the primary key, and every line is recorded once by
(file, line). Re-reading anything adds nothing (ADR-002).

## Step 4: Parse every line and give it one outcome

**Files:** `jobs/parse_events.py`, `jobs/settings.py`.

**Likely question:** *Why read whole files as text instead of using Spark's CSV reader?*

- 2.3% of files have no header, so "first line is the header" would eat a real event.
- 1.5% of files have an extra column.
- Whole files give every line a stable number, which is the key that makes re-reads harmless.

Only built-in Spark functions are used; there are no Python UDFs.

**Likely question:** *Why does the catalogue decide the category?*
71.2% of oddly written categories name **another** category, such as a phone
charger labelled "fashion". Normally written ones agree with their product
31,083 times out of 31,083 (F-06).

## Step 5: Write each batch in one transaction

**Files:** `jobs/postgres_sink.py`, ADR-001.

**Likely question:** *What if the job dies while writing?*
The batch's transaction never commits, and Spark re-runs the batch with the
same files. The Drill 1 rehearsal re-ran batch 96: its 153 lines inserted
152 events and found 0 already stored (`postmortem.md`).

## Step 6: The streaming job

**Files:** `jobs/stream_events.py`, `jobs/runlog.py`.

**Run:** see `runbook.md`, "Start the job". Stop it cleanly with the stop file.

**Likely question:** *Why a 5-second trigger and 200 files per batch?*
- **5 s:** leaves most of the 30 s budget for the work. A file waits a median of about 3.6 s.
- **200 files:** bounds a backlog batch to about 35,000 lines, which commits in about 1.5 s.
- **`local[2]`:** the JVM sees 8 CPUs, but the container allows 2.

## Step 7: Prove every line is accounted for

**Files:** `jobs/reconcile_feed.py`, `evidence/reconciliation/`.

**Run:** `docker compose exec spark python3 /opt/kloudkart/jobs/reconcile_feed.py`

**Likely question:** *How do you know nothing was lost or doubled?*
The reconciliation counts the files itself, in plain Python, and checks
every file line by line. It also checks both scoreboards against a fresh
recount of the events. It passed after every completed run, after the
overload (1,916,736 lines) and after both drills. Two early checks
(`084806Z`, `091942Z`) were taken while files were still waiting, before the
job had caught up, and failed `every_landed_file_ingested`, as they
should.

## Step 8: Late data

**Files:** ADR-003, `jobs/settings.py` (`MAX_SECONDS_LATE`, `LATE_AFTER_SECONDS`).

**Likely question:** *What is your late-data threshold, and why?*
48 hours. The latest real event measured was 30.0 hours late, and nothing
fell between 30 minutes and 2 hours. A 30-minute watermark would lose
0.42% of events, so every day's purchases would fall short of Finance's.
Events count in the minute they happened.

## Step 9: Measure freshness, and check the measurement

**Files:**

- `latency_report.md`;
- `jobs/probe_freshness.py`, `evidence/probe/`;
- `evidence/official_run/freshness_*.csv`.

**Likely question:** *Did 30 seconds hold?*
Yes, on every run with the job up:

| Run | Median | p95 | Worst |
|---|---|---|---|
| Normal | 3.63 s | 5.96 s | 9.74 s |
| Re-upload | 3.40 s | 5.59 s | 5.98 s |
| Flash sale | 3.68 s | 5.91 s | 15.55 s (Spark's warm-up) |

An outside probe watching the folder and the database agreed within half a
second, and on the flash sale to 0.02 s at the median and p95.

## Step 10: The freshness alert

**Files:** `jobs/freshness_monitor.py`, `runbook.md` ("The freshness alert fired"), `evidence/alerts/`.

**Likely question:** *Won't it fire every minute of a bad flash sale?*
No. It sends one email when the oldest waiting file passes 30 s, a reminder
every 15 minutes, and one all-clear after 30 s of healthy checks. During
the 5,120-a-second overload it sent exactly two emails. It runs in its own
container, so it still works when the job is dead.

## Step 11: Is Spark justified? Load test both designs

**Files:**

- `jobs/load_test.py`, `jobs/simple_poller.py`, `jobs/compare_implementations.py`;
- ADR-004, `evidence/load_test/`, `evidence/simple_poller/`.

**Likely question:** *So does Kloud Kart need Spark?*
No, not at this volume. On the same 2 CPUs:

| | Held up to | Broke at | Memory |
|---|---|---|---|
| Spark job | 2,560 events/s | 5,120 | about 1.4 GB |
| Plain-Python poller | 5,120 events/s | 10,240 | under 50 MB |

Today's feed is 26 a second. The two designs gave identical results on all
1,916,736 lines. Spark earns its place past about 5,000 a second on a
machine with more cores, or for heavy processing. The developer's
"poll every minute" fails the 30 s bar by design.

## Step 12: The drills

**Files:**

- `runbook.md`, `postmortem.md`;
- `evidence/official_run/drill1_*`, `evidence/drill2_rehearsal/`;
- `jobs/rebuild_scoreboard.py`, `jobs/sql/004_scoreboard_by_device.sql`.

**Likely question:** *What was in flight when it died?*
Batch 96: two files. Spark had recorded them in its offset log but not its
commit log. On restart it ran batch 96 again with exactly those files.

**Likely question:** *How do you ship a change the checkpoint cannot absorb?*

1. Stop cleanly.
2. Fill the new scoreboard from the stored events in one transaction (5,891 = 5,891 = 5,891).
3. Start on a new checkpoint folder, keeping the old one.
4. The new query re-read all 240 files and inserted only what was new: 5,891 + 12,460 = 18,351, the stored total.

Both scoreboards equal a fresh recount.

## Step 13: What reaches Nana

**Files:** `client_memo.md`, `improvement.md`, `jobs/conversion_watch.py`, `jobs/demo_conversion_drop.py`.

**Likely question:** *What is the improvement worth to her?*
It catches the failure she described while the sale is still running:
carts filling while purchases stop. In the drill it emailed the promotions
team 77 s after the test file landed. Phones fell to 11.3 purchases per 100
cart adds against a normal 23.6.
