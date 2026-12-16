"""
reset_test_state.py -- start a test from nothing: empty tables, no
checkpoint, empty landing folder.

For tests and lab runs only, never for real data: it deletes every stored
event, the scoreboard, the checkpoint and the landed files. It refuses to run
while the streaming job is running, and only runs with --yes-delete-everything.

Why tests need it: the simulator is seeded by the cohort name, so every run
of a cohort re-sends the same event ids. On a database that has already seen
them, a new run is (correctly) all duplicates (data_findings F-11).

Tables are emptied with TRUNCATE, not dropped, so their definitions, keys
and views stay exactly as jobs/sql/ created them.

    docker compose exec spark python3 /opt/kloudkart/jobs/reset_test_state.py --yes-delete-everything

With --keep-landing the landed files stay: restarting the job then rebuilds
every table from them, which is how a fix to the parsing rules is applied to
data already received.
"""

import argparse
import glob
import os
import shutil
import sys

import job_control
import postgres_sink
import runlog
import settings

# Every table the job writes. The product catalogue is reference data and stays.
LIVE_TABLES = [
    "live.shopper_events", "live.duplicate_events", "live.quarantine",
    "live.ingested_files", "live.stream_batches", "live.scoreboard_minute",
    "live.scoreboard_device_minute",
]


def run(keep_landing: bool, quiet: bool) -> None:
    log = runlog.RunLog("reset_test_state", settings.RUN_LOG_DIR, quiet=quiet)
    with log.stage("check_job_stopped"):
        job_running = job_control.streaming_job_running()
    if job_running:
        log.write("run_finished", status="refused", reason="the streaming job is running; stop it first")
        sys.exit(1)
    with log.stage("truncate_tables", tables=LIVE_TABLES):
        connection = postgres_sink.connect()
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM live.shopper_events;")
                (events_before,) = cursor.fetchone()
                cursor.execute(f"TRUNCATE {', '.join(LIVE_TABLES)};")
            connection.commit()
        finally:
            connection.close()
    with log.stage("delete_checkpoint", path=settings.STREAM_CHECKPOINT):
        # A missing checkpoint is fine; one that cannot be deleted is an error.
        if os.path.exists(settings.STREAM_CHECKPOINT):
            shutil.rmtree(settings.STREAM_CHECKPOINT)
    files_deleted = 0
    if not keep_landing:
        with log.stage("empty_landing_folder", path=settings.LANDING_DIR):
            landed = glob.glob(os.path.join(settings.LANDING_DIR, "*.csv"))
            hidden_partials = glob.glob(os.path.join(settings.LANDING_DIR, ".*.partial"))
            for path in landed + hidden_partials:
                os.remove(path)
            files_deleted = len(landed) + len(hidden_partials)
    log.write("run_finished", status="reset", events_deleted=events_before,
              landing_kept=keep_landing, files_deleted=files_deleted)


def main() -> None:
    parser = argparse.ArgumentParser(description="Reset the live tables, checkpoint and landing folder.")
    parser.add_argument("--yes-delete-everything", action="store_true",
                        help="required: confirms you mean to delete all test data")
    parser.add_argument("--keep-landing", action="store_true",
                        help="keep the landed files, so the job rebuilds the tables from them")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    arguments = parser.parse_args()
    if not arguments.yes_delete_everything:
        parser.error("refusing to reset without --yes-delete-everything")
    run(arguments.keep_landing, arguments.quiet)


if __name__ == "__main__":
    main()
