"""
rebuild_scoreboard.py -- fill a scoreboard from the stored events, in one
transaction, while the streaming job is stopped.

Drill 2, step 3 (runbook.md). A change to how the scoreboard is aggregated
cannot be replayed from Spark's checkpoint: the checkpoint holds no counts.
It does not need to be. live.shopper_events holds every field of every
event ever counted, so any scoreboard, including the history for the day so
far, can be built from it exactly. The job then adds only the rows it
inserts from that point on.

It refuses to run while the streaming job is running: a batch committing in
the middle would be counted twice (once by the rebuild, once by the job).

    docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py --scoreboard by_device
"""

import argparse
import glob
import json
import os
import subprocess
import sys

import postgres_sink
import runlog
import settings

REBUILD_DIR = os.path.join(settings.RUN_LOG_DIR, "..", "drill2_rehearsal")

SCOREBOARDS = {
    "by_category": {
        "table": "live.scoreboard_minute",
        "fill": """
            INSERT INTO live.scoreboard_minute (category, minute_start, views, cart_adds,
                                                purchases, late_events, updated_at)
            SELECT category, date_trunc('minute', event_time),
                   count(*) FILTER (WHERE event_type = 'view'),
                   count(*) FILTER (WHERE event_type = 'add_to_cart'),
                   count(*) FILTER (WHERE event_type = 'purchase'),
                   count(*) FILTER (WHERE is_late),
                   clock_timestamp()
            FROM live.shopper_events
            GROUP BY category, date_trunc('minute', event_time);""",
    },
    "by_device": {
        "table": "live.scoreboard_device_minute",
        "fill": """
            INSERT INTO live.scoreboard_device_minute (category, device, minute_start, views,
                                                       cart_adds, purchases, late_events, updated_at)
            SELECT category, coalesce(nullif(device, ''), 'unknown'), date_trunc('minute', event_time),
                   count(*) FILTER (WHERE event_type = 'view'),
                   count(*) FILTER (WHERE event_type = 'add_to_cart'),
                   count(*) FILTER (WHERE event_type = 'purchase'),
                   count(*) FILTER (WHERE is_late),
                   clock_timestamp()
            FROM live.shopper_events
            GROUP BY category, coalesce(nullif(device, ''), 'unknown'), date_trunc('minute', event_time);""",
    },
}

TOTALS = """
SELECT (SELECT count(*) FROM live.shopper_events) AS stored_events,
       (SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM live.scoreboard_minute)
           AS scoreboard_by_category_total,
       (SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM live.scoreboard_device_minute)
           AS scoreboard_by_device_total,
       (SELECT max(batch_id) FROM live.stream_batches) AS last_committed_batch,
       (SELECT max(committed_at) FROM live.stream_batches) AS last_commit;
"""


def streaming_job_running() -> bool:
    finished = subprocess.run(["pgrep", "-f", "stream_events.py"], capture_output=True, text=True)
    return finished.returncode == 0


def read_totals(cursor) -> dict:
    cursor.execute(TOTALS)
    columns = [column.name for column in cursor.description]
    return dict(zip(columns, cursor.fetchone()))


def run(scoreboard: str, quiet: bool) -> None:
    log = runlog.RunLog("rebuild_scoreboard", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"scoreboard": scoreboard})
    if streaming_job_running():
        log.write("run_finished", status="refused", reason="the streaming job is running; stop it first")
        sys.exit(1)
    target = SCOREBOARDS[scoreboard]
    with log.stage("apply_schema"):
        connection = postgres_sink.connect()
        postgres_sink.apply_schema(connection, sorted(glob.glob(os.path.join(settings.SQL_DIR, "*.sql"))))
    with log.stage("rebuild_in_one_transaction", table=target["table"]):
        with connection.cursor() as cursor:
            before = read_totals(cursor)
            cursor.execute(f"TRUNCATE {target['table']};")
            cursor.execute(target["fill"])
            after = read_totals(cursor)
        connection.commit()
        connection.close()
    result = {"run_id": log.run_id, "scoreboard": scoreboard, "table": target["table"],
              "before": before, "after": after}
    os.makedirs(REBUILD_DIR, exist_ok=True)
    result_path = os.path.join(REBUILD_DIR, f"{log.run_id}-rebuild_{scoreboard}.json")
    with open(result_path, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2, default=str)
    log.write("run_finished", status="rebuilt", before=before, after=after, result_file=result_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Fill a scoreboard from the stored events.")
    parser.add_argument("--scoreboard", choices=sorted(SCOREBOARDS), required=True)
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    arguments = parser.parse_args()
    run(arguments.scoreboard, arguments.quiet)


if __name__ == "__main__":
    main()
