# Runbook: Kloud Kart live shopper pipeline

For whoever is on call. You do not need to know the code. Every step is a
command to copy and a sign to check. Run every command from the repository
folder (the one holding `docker-compose.yml`).

## What is running

| Piece | Container | What it does |
|---|---|---|
| The storefront feed | `kk_feed` (or the real storefront) | Drops a CSV file into the landing folder every ~3 s |
| The streaming job | inside `lab5b-spark-1` | Picks up each file, checks every line, commits it to the database |
| The database | `kloudkart_analytics` | Holds the events, the scoreboard and the audit tables (schema `live`) |
| The freshness monitor | `kk_monitor` | Every 10 s, checks no landed file waits more than 30 s; emails if one does |
| The mail inbox | `lab5b-mailpit-1` | Where alerts arrive: open http://localhost:8025 |

Two facts make recovery simple, and every step below relies on them:

1. **The database decides what has been counted, not Spark.** Every event is
   stored once under its `event_id`. Every line of every file is recorded in
   exactly one place (`shopper_events`, `duplicate_events` or `quarantine`).
   The scoreboard only grows by events that were actually stored, in the
   same database transaction. Reading a file twice, or running a batch
   twice, therefore changes nothing.
2. **A batch is all or nothing.** If the job dies mid-batch, that batch's
   transaction never commits. Spark runs the same batch again on restart.

## Start everything

```
docker compose up -d
docker compose --profile alerts up -d
docker compose run -d --no-deps --name kk_monitor spark python3 /opt/kloudkart/jobs/freshness_monitor.py --quiet
docker compose run -d --no-deps --name kk_conversion spark python3 /opt/kloudkart/jobs/conversion_watch.py --quiet
```

If the two watchers already exist from an earlier start (after a restart of
the laptop, for example), start them again with
`docker start kk_monitor kk_conversion` instead.

Then start the job (next section). The job creates any missing tables itself.

## Start the job

```
docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/stream_events.py --quiet >> /opt/kloudkart/evidence/run_logs/stream_events_console.log 2>&1"
```

It resumes from its checkpoint: files it already committed are not read again.

## Stop the job

**Cleanly** (the normal way). This finishes the current check and stops within 5 s:

```
docker compose exec spark touch /opt/kloudkart/checkpoints/STOP_shopper_events
```

**Forcibly**, only if the clean stop has not worked after 30 s:

```
docker compose exec spark pkill -TERM -f stream_events.py
```

Both are safe. A batch that was running is discarded and runs again at the next start.

## Is it healthy?

Run these three checks. Healthy means all three are true.

1. **The job is running.** This prints process numbers; nothing printed means it is not running.
   ```
   docker compose exec spark pgrep -f stream_events.py
   ```
2. **Batches are committing.** The last commit should be seconds old while the feed is sending.
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT max(committed_at), now() - max(committed_at) AS age FROM live.stream_batches;"
   ```
3. **Files become queryable within 30 s.**
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT file_name, round(seconds_to_queryable::numeric, 1) AS seconds FROM live.file_freshness ORDER BY landed_at DESC LIMIT 5;"
   ```

| You see | It means | Do |
|---|---|---|
| Process running, commits seconds old, files under 30 s | Healthy | Nothing |
| Process running, last commit minutes old, **feed still sending** | Stuck | Open the Spark UI at http://localhost:4040. If no batch is active or one has run for minutes, stop forcibly and start again |
| Process running, last commit minutes old, **feed silent** | Healthy, nothing to do | Check that the storefront is sending (the landing folder's newest file) |
| No process | Dead | Start the job. It catches up by itself (a backlog of 800 files took about a minute) |
| The job's log ends with `stage_failed` after the machine slept or the job was frozen for over ~10 minutes | Spark stopped itself: its internal worker gives up after 60 missed heartbeats | Start the job. In the regression run a 16.5-minute freeze ended this way; a restart resumed the unfinished batch and reconciled cleanly (`evidence/regression_run/reminder_test.txt`) |

The job's own log is `evidence/run_logs/<time>-stream_events.jsonl`, one line per
stage, per batch committed (with `oldest_file_seconds_to_queryable`) and per error.

## The freshness alert fired

The email says which file has waited longest and for how long. The
scoreboard's numbers are still **correct**; they are only **behind**.

1. Run health check 1. **If the job is not running, start it.** The alert
   clears by itself within about 30 s once the backlog is committed.
2. If it is running, run health check 2. If commits are still happening,
   the job is slow, not stuck: the backlog will clear. Note the time it
   cleared. If this happens during a flash sale, record the rate in the
   incident note: it is a capacity signal (latency_report.md).
3. If commits have stopped, the job is stuck: stop it forcibly, then start it.
4. If the database is down (`docker compose ps` shows `kloudkart_analytics`
   not healthy), start it with `docker compose up -d db`. The job retries a
   lost connection once and otherwise stops. Start the job again after the
   database is healthy.

### How the alert is set, and why

| Setting | Value | Why |
|---|---|---|
| Fires when | a landed file's rows are still not queryable after 30 s | The brief's bar. In normal running the worst file took 9.7 s (15.6 s in the flash sale, the job's warm-up), so 30 s does not trip by accident |
| Checks | every 10 s | An alert goes out at most ~40 s after a file lands; one folder listing and one query cost milliseconds |
| Clears | after 3 healthy checks in a row (30 s) | A backlog hovering around the bar does not send fire/clear/fire |
| Repeats | a reminder every 15 minutes while still stale | A two-hour flash-sale problem sends 1 alert, 7 reminders and 1 all-clear, not 720 emails. In the overload test (6 minutes stale) it sent exactly one alert and one all-clear |
| Database unreachable | also alerts | Freshness cannot be confirmed, and nobody can read new numbers either |
| Who acts | the on-call data engineer (the `data-on-call` inbox) | They own the first response above. During a promotion, Nana's operations lead is told when it fires (follow-up: deliver it to a phone, `postmortem.md`) |

Shown working:

- firing and clearing on the paused job, the Drill 1 kill and the overload (`evidence/alerts/`, the monitor's run logs);
- the 15-minute reminder in the regression run: FIRING at 12:59:46, STILL STALE at 13:14:48, CLEARED at 13:20:29 (`evidence/regression_run/mailpit_regression_run.json`).

## Drill 1: the job died mid-batch

1. **Confirm it is dead** (health check 1 prints nothing).
2. **Start the job** (section above). Do **not** delete the checkpoint.
3. **Watch it catch up.** Health check 2 shows fresh commits within a minute.
4. **Prove nothing was lost or counted twice:**
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/reconcile_feed.py
   ```
   It must end with `status=passed`. It checks every landed file line by
   line against the database, and the scoreboard against a fresh count of
   the stored events. The result is saved in `evidence/reconciliation/`.
5. **What was in flight.** The job's run log ends with `batch_started` for
   the batch that was running; the `batch_committed` line before it is the
   last batch that committed. The running batch did not commit. Spark's checkpoint already listed its files, so on
   restart Spark ran that batch again with exactly the same files. Confirm
   it with:
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT query_id, batch_id, files, data_lines, events_inserted, committed_at FROM live.stream_batches ORDER BY committed_at DESC LIMIT 5;"
   ```

## Drill 2: a change the checkpoint cannot absorb

A change to how the scoreboard is aggregated (another window, another
grouping, a distinct count). The scoreboard is not kept in Spark's memory:
it is a database table built from `live.shopper_events`, which keeps every
field of every event. So the new scoreboard can always be built exactly
from what is already stored, history included.

**Rehearsed on 2026-12-16** with "the scoreboard per category *and device*"
(commit `52138f7`; record in `evidence/drill2_rehearsal/`). Use it as the
worked example.

1. **Write the new version next to the old one.** Never edit the old table.
   * A new SQL file `jobs/sql/00N_<name>.sql` with `CREATE TABLE IF NOT EXISTS` (example: `004_scoreboard_by_device.sql`).
   * In `jobs/postgres_sink.py`, a new step in the insert statement that adds the **inserted** rows to the new table (example: `scored_by_device`).
   * A fill statement in `jobs/rebuild_scoreboard.py` (example: `by_device`).
   * A check in `jobs/reconcile_feed.py` that the new table equals a fresh count.
   * In `jobs/settings.py`, raise the checkpoint version (`STREAM_CHECKPOINT` from `..._v1` to `..._v2`).
   * Commit it. The running job is not affected until it restarts.
2. **Warn the on-call inbox.** The switch takes about a minute and the freshness alert will fire. In the rehearsal: 16 files landed during the switch, 6 waited over 30 s (worst 47.5 s), and the alert fired and cleared.
3. **Stop the job cleanly** (stop file). Note the last committed batch:
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT query_id, max(batch_id), max(committed_at), sum(events_inserted) FROM live.stream_batches GROUP BY query_id;"
   ```
4. **Fill the new scoreboard from the stored events, in one transaction.** This gives the history for the day so far, and every earlier day. It refuses to run while the job is running:
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py --scoreboard by_device
   ```
   Its record (`evidence/drill2_rehearsal/*-rebuild_*.json`) must show the new table's total equal to the stored events and to the old scoreboard's total. In the rehearsal: 5,891 = 5,891 = 5,891.
5. **Start the job.** It uses the new checkpoint folder, so Spark re-reads every landed file. That is safe: every line already recorded is skipped by the database's keys. Only files that landed during the switch add anything. In the rehearsal the first batch re-read 88 files and inserted only the 972 events that had landed while the job was stopped.
   **Keep the old checkpoint folder** (`shopper_events_v1`) until step 6 passes; it is the way back.
6. **Prove the switch-over.**
   * Run the reconciliation. It must pass, including `device_scoreboard_equals_fresh_count` (the new table equals a fresh count of every stored event) and `no_event_id_stored_twice`.
   * Both scoreboards' totals must equal the stored events.
   Only then point any views or reports at the new table.

To go back: stop the job, set `STREAM_CHECKPOINT` to the old folder, start it. The old scoreboard kept counting throughout, so nothing needs rebuilding.

## Checkpoints: when it is safe to delete one

| Situation | Safe? | Why |
|---|---|---|
| The job is running | **No, never** | Spark is writing to it; a half-deleted checkpoint can corrupt it |
| Job stopped, you want a clean re-read | Yes, but slow | Correctness does not depend on it (the database keys block every duplicate), but the job re-reads every landed file before new files become queryable. 798 files took about a minute; a day of files (~28,000) would take much longer and break freshness meanwhile |
| Spark refuses the checkpoint after a code change | Do not delete; **start a new folder** (Drill 2, steps 1 and 5) | Keep the old one until the switch-over is proven |
| The checkpoint is corrupt (Spark fails at start reading it) | Yes, after moving it aside | Rename it, start the job; it re-reads the landing folder and the database ignores everything already recorded |

## A re-upload happened (files re-sent under new names)

Nothing to do. Every re-sent event is recorded in `live.duplicate_events` as
`identical_content` and is not counted. To confirm, run the reconciliation
and look at the scoreboard: its totals do not move. In the rehearsal, 199
re-sent files (15,981 lines) left every total unchanged (`evidence/official_run/`).

## Reconciliation report: how to read it

`reconcile_feed.py` prints one line ending in `status=passed` or `status=failed`.
Each check is named, so a failure says what is wrong:

| Check | If it fails |
|---|---|
| `every_landed_file_ingested` | Files have waited more than 30 s: the job is stopped, stuck or behind. See "Is it healthy?" |
| `file_line_counts_agree` | A file changed after it was read, or was read while half-written. Escalate to the data engineer with the file names in the report. Do not edit tables by hand: the scoreboard would no longer match the events |
| `every_line_in_exactly_one_place` | A bug: escalate to the data engineer with the file names in the report |
| `scoreboard_equals_fresh_count` | A bug: escalate; the scoreboard can be rebuilt from `live.shopper_events` (Drill 2, step 4) |

`id_collisions_not_counted` should be **0** on a real feed. If it is not,
the storefront is giving two different events the same id. Those events are
kept in `live.duplicate_events`, not counted, and must be raised with the web
team (data_findings F-03).

## Test runs only: start from nothing

Never on real data. It deletes every event, the scoreboard, the checkpoint
and (without `--keep-landing`) every landed file. The job must be stopped first.

```
docker compose exec spark python3 /opt/kloudkart/jobs/reset_test_state.py --yes-delete-everything
```

Use it before a measured run, because re-running the simulator under the
same cohort re-sends the same event ids (data_findings F-11).

## Known gaps

* **A silent feed does not alert.** The monitor alerts when landed files
  wait. If the storefront stops sending, nothing waits and nothing fires.
  Follow-up: alert when no file has landed for 5 minutes during trading hours.
* **The monitor itself is not watched.** If `kk_monitor` dies, no alert can
  fire. Check it with `docker ps` at the start of each shift until a heartbeat check exists.
