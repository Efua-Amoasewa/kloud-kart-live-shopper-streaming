"""
load_test.py -- drive the feed at rising rates and measure freshness at each.

For each step it runs the storefront simulator at --rate N for a few
minutes, waits for the pipeline to catch up, and records:
  * the rate asked for and the rate the simulator actually achieved;
  * the rate the pipeline committed (data lines per second);
  * landed-to-queryable time per file: median, p95 and worst;
  * how long the backlog took to clear after the step ended.
It stops after the first step where freshness breaks (p95 above 30 s, or a
backlog that does not clear), or where the simulator cannot reach the rate.

Each step uses its own seed, "<cohort>-load-<rate>". The simulator is seeded
by the cohort name only, so re-running cohort_1 would re-send the same event
ids and the database would be measuring duplicates, not new events
(data_findings F-11). Run it on a state you can reset afterwards (runbook.md).

Run it in its own container, next to the running streaming job:
    docker compose run --rm --no-deps spark python3 /opt/kloudkart/jobs/load_test.py
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time

import job_control
import postgres_sink
import runlog
import settings

GENERATOR = "/opt/kloudkart/event_generator.py"
# The simulator ends with its achieved rate and file count: keep those lines.
GENERATOR_SUMMARY_LINES = 3
# Enough of the simulator's error output to see the failure, without flooding the log.
STDERR_TAIL_CHARACTERS = 2000
# Today's measured feed is about 26 events/s (data_findings Summary). The
# steps double from there: tripled growth is ~80/s and a flash sale on top of
# tripling is ~160/s, so the ladder passes both and keeps going until it breaks.
RATE_STEPS = [26, 80, 160, 320, 640, 1280, 2560, 5120, 10240]
# Long enough for many micro-batches at each rate (36 batches of 5 s).
STEP_MINUTES = 3
# After a step ends, how long the backlog may take to clear before the step
# counts as "did not keep up". Twice the freshness bar plus a batch of slack.
DRAIN_TIMEOUT_SECONDS = 120
DRAIN_POLL_SECONDS = 2
# A step is a generator ceiling, not a pipeline result, below 90% of the ask.
GENERATOR_SHORTFALL_SHARE = 0.9
ACHIEVED_PATTERN = re.compile(r"achieved ([0-9,.]+) events/s")

STEP_FRESHNESS = """
SELECT count(*)                                                     AS files,
       coalesce(sum(data_lines), 0)                                 AS data_lines,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY seconds_to_queryable) AS median_seconds,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds_to_queryable) AS p95_seconds,
       max(seconds_to_queryable)                                    AS worst_seconds,
       min(landed_at) AS first_landed, max(committed_at) AS last_committed
FROM (SELECT files.data_lines, files.landed_at, files.committed_at,
             extract(epoch FROM files.committed_at - files.landed_at) AS seconds_to_queryable
      FROM live.ingested_files AS files
      WHERE files.landed_at BETWEEN %(started)s AND %(ended)s) AS step_files;
"""
FILES_STILL_WAITING = """
SELECT count(*) FROM unnest(%(names)s::text[]) AS landed(file_name)
WHERE NOT EXISTS (SELECT 1 FROM live.ingested_files AS files
                  WHERE files.file_name = landed.file_name);
"""


def run_generator(cohort: str, rate: int) -> dict:
    command = [sys.executable, GENERATOR, "--cohort", cohort, "--out", settings.LANDING_DIR,
               "--rate", str(rate), "--minutes", str(STEP_MINUTES)]
    finished = subprocess.run(command, capture_output=True, text=True)
    if finished.returncode != 0:
        # Surface the simulator's own error, not just its exit code.
        raise RuntimeError(f"the simulator failed (exit {finished.returncode}): "
                           f"{finished.stderr.strip()[-STDERR_TAIL_CHARACTERS:]}")
    match = ACHIEVED_PATTERN.search(finished.stdout)
    achieved = float(match.group(1).replace(",", "")) if match else None
    summary_lines = finished.stdout.strip().splitlines()[-GENERATOR_SUMMARY_LINES:]
    return {"achieved_events_per_second": achieved, "generator_summary": summary_lines,
            "generator_stderr": finished.stderr.strip()}


def files_landed_between(started, ended) -> list:
    names = []
    for entry in os.scandir(settings.LANDING_DIR):
        if not job_control.is_landed_file(entry.name):
            continue
        modified = entry.stat().st_mtime
        if started.timestamp() <= modified <= ended.timestamp():
            names.append(entry.name)
    return names


def wait_for_drain(connection, file_names: list) -> dict:
    """Seconds after the step ended until every file it wrote was committed."""
    started_waiting = time.monotonic()
    while True:
        with connection.cursor() as cursor:
            cursor.execute(FILES_STILL_WAITING, {"names": file_names})
            (waiting,) = cursor.fetchone()
        connection.commit()
        elapsed = time.monotonic() - started_waiting
        if waiting == 0:
            return {"drained": True, "drain_seconds": round(elapsed, 1), "files_still_waiting": 0}
        if elapsed > DRAIN_TIMEOUT_SECONDS:
            return {"drained": False, "drain_seconds": round(elapsed, 1),
                    "files_still_waiting": waiting}
        time.sleep(DRAIN_POLL_SECONDS)


def measure_step(connection, started, ended) -> dict:
    with connection.cursor() as cursor:
        cursor.execute(STEP_FRESHNESS, {"started": started, "ended": ended})
        columns = [column.name for column in cursor.description]
        values = dict(zip(columns, cursor.fetchone()))
    connection.commit()
    step_seconds = (ended - started).total_seconds()
    return {"files": values["files"], "data_lines": values["data_lines"],
            "landed_lines_per_second": round(values["data_lines"] / step_seconds, 1),
            "median_seconds": round(values["median_seconds"] or 0, 2),
            "p95_seconds": round(values["p95_seconds"] or 0, 2),
            "worst_seconds": round(values["worst_seconds"] or 0, 2)}


def run(cohort: str, rates: list, quiet: bool) -> None:
    log = runlog.RunLog("load_test", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"rates": rates, "step_minutes": STEP_MINUTES,
                               "cohort_prefix": cohort,
                               "spark_container_limits": "see the stream_events run log"})
    steps = []
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
        for rate in rates:
            step_cohort = f"{cohort}-load-{rate}"
            started = runlog.utc_now()
            with log.stage("generate", rate=rate):
                generated = run_generator(step_cohort, rate)
            ended = runlog.utc_now()
            names = files_landed_between(started, ended)
            with log.stage("wait_for_drain", rate=rate):
                drain = wait_for_drain(connection, names)
            measured = measure_step(connection, started, ended)
            achieved = generated["achieved_events_per_second"] or 0
            step = {"rate_asked": rate, **generated, **measured, **drain,
                    "seed": step_cohort, "started": started, "ended": ended,
                    "generator_reached_rate": achieved >= GENERATOR_SHORTFALL_SHARE * rate,
                    "freshness_held": drain["drained"]
                    and measured["p95_seconds"] <= settings.FRESHNESS_LIMIT_SECONDS}
            steps.append(step)
            log.write("step_finished", **step)
            if not step["freshness_held"] or not step["generator_reached_rate"]:
                break
        os.makedirs(settings.LOAD_TEST_DIR, exist_ok=True)
        result_path = os.path.join(settings.LOAD_TEST_DIR, f"{log.run_id}-load_test.json")
        with open(result_path, "w", encoding="utf-8") as handle:
            json.dump({"run_id": log.run_id, "environment": runlog.environment(),
                       "steps": steps}, handle, indent=2, default=str)
        log.write("run_finished", status="succeeded", steps=len(steps), result_file=result_path)
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error), steps=len(steps))
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Step the feed rate until freshness breaks.")
    parser.add_argument("--cohort", default="cohort_1", help="prefix for each step's seed")
    parser.add_argument("--rates", type=int, nargs="+", default=RATE_STEPS,
                        help="events per second to ask for, in order")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    arguments = parser.parse_args()
    run(arguments.cohort, arguments.rates, arguments.quiet)


if __name__ == "__main__":
    main()
