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
```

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

The alert mails once when it fires, once every 15 minutes while it stays
stale, and once when it clears (after 30 s of healthy checks). One long
problem does not flood the inbox.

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
5. **What was in flight.** The last line of the job's run log before the
   kill shows the last committed batch. The batch after it was running and
   did not commit. Spark's checkpoint already listed its files, so on
   restart Spark ran that batch again with exactly the same files. Confirm
   it with:
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT query_id, batch_id, files, data_lines, events_inserted, committed_at FROM live.stream_batches ORDER BY committed_at DESC LIMIT 5;"
   ```

## Drill 2: a change the checkpoint cannot absorb

A change to how the scoreboard is aggregated (another window, another
grouping, a distinct count). The scoreboard is not kept in Spark's memory:
it is a database table built from `live.shopper_events`, which keeps every
field of every event. So the new scoreboard can always be rebuilt exactly
from what is already stored.

1. **Write the new version** next to the old one:
   * a new table in a new file `jobs/sql/00N_<name>.sql`, created with `CREATE TABLE IF NOT EXISTS`;
   * the job's scoreboard statement (`jobs/postgres_sink.py`) changed to maintain the new table.
2. **Stop the job cleanly** (stop file). Everything committed is now in `live.shopper_events`, and nothing is in flight.
3. **Fill the new table from the stored events, in one transaction.** That
   covers the history for the day so far, and every earlier day. The old
   table stays as it was at the stop, for comparison.
4. **Decide about the checkpoint.** The checkpoint only records which files
   have been read. It holds no counts.
   * If only the SQL changed, **keep the checkpoint**: the job resumes at the next file.
   * If Spark refuses the old checkpoint (the query itself changed), **start a new checkpoint folder**:
     change `STREAM_CHECKPOINT` in `jobs/settings.py` to `..._v2`. Spark then re-reads every landed
     file. That is safe: every line is already recorded, so nothing is inserted or counted again.
     **Keep the old checkpoint folder** until step 6 passes.
5. **Start the job.**
6. **Prove the switch-over.**
   * Reconcile (Drill 1, step 4).
   * The new table must equal a fresh count of `live.shopper_events`.
   * The new table's total at the stop must equal the old table's total.
   Only then point the views Nana's analyst uses at the new table (`CREATE OR REPLACE VIEW`).

## Checkpoints: when it is safe to delete one

| Situation | Safe? | Why |
|---|---|---|
| The job is running | **No, never** | Spark is writing to it; a half-deleted checkpoint can corrupt it |
| Job stopped, you want a clean re-read | Yes, but slow | Correctness does not depend on it (the database keys block every duplicate), but the job re-reads every landed file before new files become queryable. 798 files took about a minute; a day of files (~28,000) would take much longer and break freshness meanwhile |
| Spark refuses the checkpoint after a code change | Do not delete; **start a new folder** (Drill 2, step 4) | Keep the old one until the switch-over is proven |
| The checkpoint is corrupt (Spark fails at start reading it) | Yes, after moving it aside | Rename it, start the job; it re-reads the landing folder and the database ignores everything already recorded |

## A re-upload happened (files re-sent under new names)

Nothing to do. Every re-sent event is recorded in `live.duplicate_events` as
`identical_content` and is not counted. To confirm, run the reconciliation
and look at the scoreboard: its totals do not move. In the rehearsal, 199
re-sent files (15,899 lines) left every total unchanged (`evidence/replay/`).

## Reconciliation report: how to read it

`reconcile_feed.py` prints one line ending in `status=passed` or `status=failed`.
Each check is named, so a failure says what is wrong:

| Check | If it fails |
|---|---|
| `every_landed_file_ingested` | Files have waited more than 30 s: the job is stopped, stuck or behind. See "Is it healthy?" |
| `file_line_counts_agree` | A file changed after it was read, or was read while half-written. Escalate to the data engineer with the file names in the report. Do not edit tables by hand: the scoreboard would no longer match the events |
| `every_line_in_exactly_one_place` | A bug: escalate to the data engineer with the file names in the report |
| `scoreboard_equals_fresh_count` | A bug: escalate; the scoreboard can be rebuilt from `live.shopper_events` (Drill 2, step 3) |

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
