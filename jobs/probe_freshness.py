"""
probe_freshness.py -- measure landed-to-queryable from the outside.

The pipeline records its own times: when a file was modified (landed_at)
and when its batch committed (committed_at). This probe checks those numbers
without trusting them. From its own container and its own database
connection it:
  1. lists the landing folder every 0.2 s and notes when each new file
     first appears;
  2. asks the database every 0.2 s whether that file's rows are visible yet;
  3. records the seconds between the two, as a reader would experience them.

Each figure can be off by up to one 0.2 s probe tick at each end: a file
noticed a tick after it landed makes the figure shorter, rows noticed a tick
after they became visible make it longer. So each file's figure is within
about 0.2 s of the truth, in either direction.

    docker compose run --rm --no-deps spark python3 /opt/kloudkart/jobs/probe_freshness.py --minutes 10
"""

import argparse
import json
import os
import statistics
import time

import job_control
import postgres_sink
import runlog
import settings

PROBE_TICK_SECONDS = 0.2
PERCENTILE_95 = 0.95

VISIBLE_FILES = """
SELECT file_name FROM live.ingested_files WHERE file_name = ANY(%(names)s);
"""


def landed_names() -> set:
    return {entry.name for entry in os.scandir(settings.LANDING_DIR)
            if job_control.is_landed_file(entry.name)}


def percentile(values: list, share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))]


def run(minutes: float, quiet: bool) -> None:
    log = runlog.RunLog("probe_freshness", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"tick_seconds": PROBE_TICK_SECONDS, "minutes": minutes})
    first_seen = {}
    visible_after = {}
    connection = None
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
        already_there = landed_names()
        deadline = time.monotonic() + minutes * 60
        with log.stage("probe"):
            while time.monotonic() < deadline:
                now = time.monotonic()
                for name in landed_names() - already_there:
                    first_seen.setdefault(name, now)
                waiting = [name for name in first_seen if name not in visible_after]
                if waiting:
                    with connection.cursor() as cursor:
                        cursor.execute(VISIBLE_FILES, {"names": waiting})
                        visible = [row[0] for row in cursor.fetchall()]
                    connection.commit()
                    seen_visible_at = time.monotonic()
                    for name in visible:
                        visible_after[name] = round(seen_visible_at - first_seen[name], 2)
                time.sleep(PROBE_TICK_SECONDS)
    finally:
        if connection is not None:
            connection.close()
    seconds = list(visible_after.values())
    summary = {"files_seen": len(first_seen), "files_seen_visible": len(seconds),
               "median_seconds": statistics.median(seconds) if seconds else None,
               "p95_seconds": percentile(seconds, PERCENTILE_95) if seconds else None,
               "worst_seconds": max(seconds) if seconds else None,
               "over_30_seconds": sum(1 for value in seconds if value > settings.FRESHNESS_LIMIT_SECONDS)}
    os.makedirs(settings.PROBE_DIR, exist_ok=True)
    result_path = os.path.join(settings.PROBE_DIR, f"{log.run_id}-outside_probe.json")
    with open(result_path, "w", encoding="utf-8") as handle:
        json.dump({"run_id": log.run_id, "environment": runlog.environment(), **summary,
                   "seconds_per_file": visible_after}, handle, indent=2)
    log.write("run_finished", status="succeeded", result_file=result_path, **summary)


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure landed-to-queryable from outside the pipeline.")
    parser.add_argument("--minutes", type=float, required=True, help="how long to probe")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    arguments = parser.parse_args()
    run(arguments.minutes, arguments.quiet)


if __name__ == "__main__":
    main()
