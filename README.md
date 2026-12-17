# Kloud Kart: live shopper activity

Module 5B lab: Spark Structured Streaming to PostgreSQL, on ordinary hardware.

The storefront drops a CSV file of shopper events (views, cart adds,
purchases) into a folder every few seconds. A streaming job picks up each
file, checks every line, and commits it to PostgreSQL. There, Nana's
analyst can query the events and a live per-category scoreboard.

- Every file is queryable within seconds of landing: the bar is 30 s.
- Nothing is counted twice, even when a whole afternoon is re-uploaded.
- An email goes out when the numbers fall behind.

**Results at a glance**: see `latency_report.md` (freshness and the load
test), `data_findings.md` (what is wrong with the feed and how every row is
accounted for), and `client_memo.md` (the one-page answer for Nana).

## Quick start

Needs Docker (with Compose v2). Exact versions: `environment.lock.txt`.

```
cp .env.example .env          # then put a long random password in POSTGRES_PASSWORD and PGPASSWORD
docker compose up -d --build
docker compose --profile alerts up -d
docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/stream_events.py --quiet >> /opt/kloudkart/evidence/run_logs/stream_events_console.log 2>&1"
docker compose run -d --no-deps --name kk_monitor spark python3 /opt/kloudkart/jobs/freshness_monitor.py --quiet
docker compose run -d --no-deps --name kk_conversion spark python3 /opt/kloudkart/jobs/conversion_watch.py --quiet
docker compose run --rm --no-deps --name kk_feed spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 20
```

Then query, for example:

```
docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT * FROM live.scoreboard_today;"
```

Prove the result (every line accounted for, the scoreboard equal to a recount):

```
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile_feed.py
```

Day-to-day operation, both incident drills and recovery are in `runbook.md`.

### Two setup choices, and why

- **The landing folder and checkpoints are Docker volumes**: `.env` sets
  `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints`, as
  `docker-compose.yml`'s own comments suggest. This repository sits in a
  synced Windows folder, where tens of thousands of small files would be
  slow to list and would all be uploaded by the sync client. The feed
  simulator therefore runs in its own container on the same volume, using
  the Spark image but not the Spark container's 2 CPUs.
- **`docker-compose.override.yml`** adds one mount, `./evidence`, so the
  jobs' run logs land in this repository. Images, limits and passwords are
  unchanged. Docker Compose merges the file automatically.

## How it works

```
storefront ──CSV every ~3 s──> landing folder ──> stream_events.py (Spark, 2 CPUs / 4 GB)
                                                     │ every 5 s: whole files, line by line,
                                                     │ check, repair, classify
                                                     ▼
                                    one PostgreSQL transaction per micro-batch
                         ┌───────────────┬──────────┴───────┬──────────────────┐
                  shopper_events   scoreboard_minute   duplicate_events   quarantine
                  (one per event)  (only what was       (kept, never       (kept, with
                                    actually stored)     counted)           its reason)
                         ▲
   freshness_monitor.py ─┘ every 10 s: any landed file waiting > 30 s?  ──> email (Mailpit)
   conversion_watch.py  ── every minute: carts not turning into purchases? ──> email
```

The scoreboard also exists per category **and device**
(`live.scoreboard_device_minute`): the change shipped in the Drill 2 rehearsal.

The decisions behind it are in `decisions/`:

| ADR | Decision |
|---|---|
| ADR-001 | How the job writes to PostgreSQL: one transaction per batch, `COPY` plus set-based SQL |
| ADR-002 | How raw events and scoreboard counts stay duplicate-safe: the database's keys decide |
| ADR-003 | How late data is handled: counted in its own minute, accepted up to 48 h |
| ADR-004 | Is Spark justified at this volume? Measured against a plain-Python poller |

## Repository map

| Path | What it is |
|---|---|
| `docker-compose.yml`, `spark/Dockerfile`, `event_generator.py`, `.env.example` | The provided bundle, unchanged |
| `docker-compose.override.yml` | Adds the `./evidence` mount (see above) |
| `environment.lock.txt` | Exact versions and image digests the evidence was produced with |
| `jobs/settings.py` | Every setting, each with the reason for its value |
| `jobs/sql/001_live_schema.sql` | Every table the job writes, with the keys that make it duplicate-safe |
| `jobs/sql/002_views.sql` | What the analyst queries: scoreboard, daily purchases, freshness |
| `jobs/sql/003_product_catalogue.sql` | Each product's category (data_findings F-06) |
| `jobs/sql/004_scoreboard_by_device.sql` | The scoreboard per category and device: the change shipped in the Drill 2 rehearsal |
| `jobs/stream_events.py` | **The streaming job** |
| `jobs/parse_events.py` | Turns a landed file into numbered, classified lines (built-in Spark functions only) |
| `jobs/postgres_sink.py` | Commits one micro-batch in one transaction |
| `jobs/runlog.py` | The run log every job writes, with the machine it ran on |
| `jobs/job_control.py` | Helpers shared by several jobs: is the streaming job running, the schema files, which landed files count |
| `jobs/reconcile_feed.py` | Proves every landed line is in exactly one place and the scoreboard equals a recount |
| `jobs/profile_feed.py` | Measures what is in the raw files: how every finding was detected |
| `jobs/summarize_outcomes.py` | Counts what the pipeline did with every line, for the findings |
| `jobs/freshness_monitor.py` | The freshness alert |
| `jobs/conversion_watch.py` | The improvement beyond the brief (`improvement.md`) |
| `jobs/demo_conversion_drop.py` | Labelled test data to show the conversion watch firing |
| `jobs/load_test.py` | Steps the feed rate until freshness breaks |
| `jobs/simple_poller.py` | The simpler design (no Spark), built to be measured (ADR-004) |
| `jobs/compare_implementations.py` | Checks line by line that Spark and the poller apply the same rules |
| `jobs/rebuild_scoreboard.py` | Fills a scoreboard from the stored events in one transaction (Drill 2, step 4) |
| `jobs/probe_freshness.py` | Measures landed-to-queryable from outside the pipeline |
| `jobs/reset_test_state.py` | Test runs only: empties tables, checkpoint and (optionally) the landing folder |
| `data_findings.md` | The diagnosis of the feed, with every row reconciled |
| `latency_report.md` | Landed-to-queryable time and the load test |
| `decisions/ADR-001-writing-to-postgresql.md` … `ADR-004-is-spark-justified.md` | The decision records listed above |
| `runbook.md` | Operating the pipeline and recovering from both drills |
| `postmortem.md` | Blameless post-mortem of a drill |
| `client_memo.md` | One page for Nana |
| `improvement.md` | The improvement beyond the brief |
| `docs/lab_walkthrough.md` | The lab step by step, each step with its files and the question it answers |
| `docs/requirements_checklist.md` | Every requirement of the brief and the rubric, and where it is met |
| `evidence/run_logs/` | Every job's run log: stages, counts, errors, and the machine it ran on |
| `evidence/official_run/` | The official 20-minute run: feed log, Drill 1 rehearsal, freshness, re-upload, flash sale |
| `evidence/drill2_rehearsal/` | The Drill 2 rehearsal: timeline, rebuild, proof of the switch-over |
| `evidence/regression_run/` | The run after the independent review's fixes: same counts as the official run, and the 15-minute reminder shown |
| `evidence/diagnosis/` | Feed profiles, pipeline outcome counts, product-category evidence |
| `evidence/reconciliation/` | Every reconciliation result |
| `evidence/load_test/` | Both load tests, with CPU and memory samples |
| `evidence/probe/` | The outside freshness probe's results |
| `evidence/simple_poller/` | Spark against the plain-Python rules, line by line |
| `evidence/replay/`, `evidence/feed/`, `evidence/alerts/` | The morning's first runs, the first re-upload rehearsal, and the alert emails exported from the inbox (every alert sent is also in the monitors' run logs) |

## Environment

Every figure in this repository was measured on one laptop:

- Intel Core i7-10510U, Windows 11, Docker 29.9.3 with Compose v5.7.0 on WSL2 (kernel 6.18.58.1).
- Spark 4.1.3 container pinned to **2 CPUs and 4 GB** (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, driver memory 2 GB). The job runs `local[2]` to match.
- PostgreSQL 16.16.

Each run log in `evidence/run_logs/` records the CPU model, the container's CPU and memory limits, and the Python version it ran with.

The work was done on 2026-12-16, two days before the 2026-12-18 deadline.
