# Drill 2 rehearsal: shipping a scoreboard change the checkpoint cannot absorb

2026-12-16, on a 12-minute live feed (cohort_1, from a reset state), Spark job on 2 CPUs / 4 GB.

**The change:** the scoreboard per category *and device*, per minute (`jobs/sql/004_scoreboard_by_device.sql`).

- Code before: commit `a74eb57` (`code_before_change.txt`).
- Code after: commit `52138f7` (`code_after_change.txt`).
- Shipped on a **new checkpoint folder** (`shopper_events_v2`), as the brief's premise demands. The old folder was kept.

## Timeline (UTC)

| Time | Step (runbook, Drill 2) |
|---|---|
| 11:11:58 | Feed starts (`feed_started_at.txt`); job running on the old code (checkpoint v1) |
| 11:15:50.737 | Last batch committed on the old code: batch 45, 5,891 events stored |
| 11:15:52.725 | Step 3: clean stop requested (stop file) |
| 11:15:56.250 | Job stopped (`run_finished: stopped` in its log; `timeline.txt`'s 11:16:02.779 is when a check confirmed it) |
| 11:16:08.715 | Step 4: scoreboard by device filled from the stored events in one transaction: 5,891 = stored events = old scoreboard (`*-rebuild_by_device.json`) |
| 11:16:16.427 | Step 5: job started on the new code and the new checkpoint |
| 11:16:23 | Freshness alert fires (files waited during the switch) |
| 11:16:38.475 | First batch on the new checkpoint: re-read 88 files (7,005 lines), inserted only the 972 events that landed during the stop |
| 11:17:03 | Freshness alert clears |
| 11:24 | Feed ends; step 6: reconciliation passes (`20261216T112443Z-reconciliation.json`) |

## Proof

| Check | Result |
|---|---|
| Lines landed (240 files, as the simulator reported) | 18,767 |
| Every line in exactly one place (events, duplicates, quarantine) | 18,351 + 211 + 205 = 18,767 |
| Events inserted by the old query + by the new query | 5,891 + 12,460 = 18,351, the stored total |
| The new query re-read all 240 files, including the 76 the old query had already committed | It inserted nothing from them: 12,460 is exactly the events the old query had not stored |
| No event_id stored twice | 0 |
| Scoreboard by category = fresh count; scoreboard by device = fresh count | both equal, total 18,351 each |
| History for the day so far in the new scoreboard | Filled from stored events at the stop (5,891), then grown by inserted rows only |

Sources: `totals_after_switch.txt`, `timeline.txt`.

## What it cost

- **Freshness during the switch:** 16 files landed between the last commit on the old code and the first commit on the new one. 6 of them waited more than 30 s, the worst 47.5 s. The freshness alert fired and cleared (`evidence/run_logs/*-freshness_monitor.jsonl`).
- **Warn on-call before a planned change:** this is now step 2 in the runbook.
- **The log's latency figure:** for the first batch on a new checkpoint, the job's `oldest_file_seconds_to_queryable` counts from files committed long before (275.987 s). The per-file figure in `live.file_freshness` keeps each file's first commit and is the one to read.
