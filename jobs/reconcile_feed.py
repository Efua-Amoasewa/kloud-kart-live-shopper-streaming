"""
reconcile_feed.py -- prove that the database holds exactly what the feed sent.

It counts the landed files itself, with plain Python and no Spark, so it does
not share the pipeline's code or its mistakes. Then it checks, file by file
and line by line:

  1. every landed file has been ingested (files that landed in the last few
     seconds are reported as "still in flight", not as failures);
  2. the database agrees with the file on how many data lines it holds;
  3. every data line is in exactly one place: shopper_events,
     duplicate_events or quarantine (the counts add up, and no line is in two);
  4. no event_id is stored twice;
  5. the scoreboard, and the scoreboard by device, equal a fresh count of
     shopper_events, for every category (and device), minute and event type;
  6. every duplicate points at a stored event, or at a quarantined line with
     the same id.

It exits with code 1 if any check fails, and writes its result to
evidence/reconciliation/. Run inside the Spark container:
    python3 /opt/kloudkart/jobs/reconcile_feed.py
"""

import argparse
import datetime as dt
import json
import os
import re
import sys

import psycopg

import job_control
import postgres_sink
import runlog
import settings

# Files younger than this may still be waiting for the next micro-batch: the
# trigger runs every 5 s and a batch takes a few seconds, so 30 s (the
# freshness bar itself) is the age after which a missing file is a failure.
IN_FLIGHT_SECONDS = settings.FRESHNESS_LIMIT_SECONDS
FAILED_FILES_SHOWN = 10
# Lines break on CRLF or LF, as the pipeline splits them.
LINE_BREAK = re.compile(r"\r?\n")

DATABASE_COUNTS_PER_FILE = """
SELECT files.file_name,
       files.data_lines,
       coalesce(events.lines, 0)      AS events,
       coalesce(duplicates.lines, 0)  AS duplicates,
       coalesce(quarantined.lines, 0) AS quarantined
FROM live.ingested_files AS files
LEFT JOIN (SELECT source_file, count(*) AS lines FROM live.shopper_events
           GROUP BY source_file) AS events ON events.source_file = files.file_name
LEFT JOIN (SELECT source_file, count(*) AS lines FROM live.duplicate_events
           GROUP BY source_file) AS duplicates ON duplicates.source_file = files.file_name
LEFT JOIN (SELECT source_file, count(*) AS lines FROM live.quarantine
           GROUP BY source_file) AS quarantined ON quarantined.source_file = files.file_name;
"""

EVENT_IDS_STORED_TWICE = """
SELECT count(*) - count(DISTINCT event_id) FROM live.shopper_events;
"""

# Any category/minute where the scoreboard and a fresh count disagree.
SCOREBOARD_DIFFERENCES = """
WITH fresh AS (
    SELECT category, date_trunc('minute', event_time) AS minute_start,
           count(*) FILTER (WHERE event_type = 'view')        AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
           count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
           count(*) FILTER (WHERE is_late)                    AS late_events
    FROM live.shopper_events
    GROUP BY category, date_trunc('minute', event_time)
)
SELECT count(*)
FROM fresh
FULL OUTER JOIN live.scoreboard_minute AS board
  ON board.category = fresh.category AND board.minute_start = fresh.minute_start
WHERE (fresh.views, fresh.cart_adds, fresh.purchases, fresh.late_events)
      IS DISTINCT FROM (board.views, board.cart_adds, board.purchases, board.late_events);
"""

# The same for the scoreboard by device (jobs/sql/004_scoreboard_by_device.sql).
DEVICE_SCOREBOARD_DIFFERENCES = """
WITH fresh AS (
    SELECT category, coalesce(nullif(device, ''), 'unknown') AS device,
           date_trunc('minute', event_time) AS minute_start,
           count(*) FILTER (WHERE event_type = 'view')        AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
           count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
           count(*) FILTER (WHERE is_late)                    AS late_events
    FROM live.shopper_events
    GROUP BY category, coalesce(nullif(device, ''), 'unknown'), date_trunc('minute', event_time)
)
SELECT count(*)
FROM fresh
FULL OUTER JOIN live.scoreboard_device_minute AS board
  ON board.category = fresh.category AND board.device = fresh.device
 AND board.minute_start = fresh.minute_start
WHERE (fresh.views, fresh.cart_adds, fresh.purchases, fresh.late_events)
      IS DISTINCT FROM (board.views, board.cart_adds, board.purchases, board.late_events);
"""

# A line recorded in more than one of the three line tables.
LINES_IN_TWO_PLACES = """
SELECT count(*) FROM (
    SELECT source_file, source_line FROM live.shopper_events
    UNION ALL SELECT source_file, source_line FROM live.duplicate_events
    UNION ALL SELECT source_file, source_line FROM live.quarantine
) AS every_line
GROUP BY source_file, source_line
HAVING count(*) > 1;
"""

# A duplicate must point at an event that is stored, or at a quarantined
# line carrying the same id (a re-send of an id whose original was malformed).
DUPLICATES_WITHOUT_KNOWN_EVENT = """
SELECT count(*)
FROM live.duplicate_events AS duplicate
WHERE NOT EXISTS (SELECT 1 FROM live.shopper_events AS stored
                  WHERE stored.event_id = duplicate.event_id)
  AND NOT EXISTS (SELECT 1 FROM live.quarantine AS seen
                  WHERE seen.event_id = duplicate.event_id);
"""

# Different events sharing one id: never counted, always reported.
ID_COLLISIONS = """
SELECT count(*) FROM live.duplicate_events WHERE duplicate_kind = 'different_content';
"""

TOTALS = """
SELECT (SELECT count(*) FROM live.shopper_events)   AS events,
       (SELECT count(*) FROM live.duplicate_events) AS duplicates,
       (SELECT count(*) FROM live.quarantine)       AS quarantined,
       (SELECT coalesce(sum(views + cart_adds + purchases), 0)
          FROM live.scoreboard_minute)              AS scoreboard_events;
"""

PURCHASES_PER_DAY = """
SELECT (event_time AT TIME ZONE 'UTC')::date AS day_utc,
       count(*)                              AS purchases,
       sum(quantity)                         AS units,
       sum(quantity * unit_price_ghs)        AS revenue_ghs_known_prices,
       count(*) FILTER (WHERE unit_price_ghs IS NULL) AS purchases_without_price
FROM live.shopper_events
WHERE event_type = 'purchase'
GROUP BY (event_time AT TIME ZONE 'UTC')::date
ORDER BY day_utc;
"""


def count_landed_files(landing_dir: str) -> dict:
    """Data lines per landed file, counted independently of the pipeline but
    by the same definition: non-empty lines, minus the first line when it is
    the header."""
    counts = {}
    for path in job_control.landed_file_paths(landing_dir):
        with open(path, encoding="utf-8", newline="") as handle:
            all_lines = LINE_BREAK.split(handle.read())
        non_empty = [line for line in all_lines if line != ""]
        has_header = all_lines[0].startswith(settings.HEADER_PREFIX)
        modified_at = dt.datetime.fromtimestamp(os.path.getmtime(path), dt.timezone.utc)
        counts[os.path.basename(path)] = {"data_lines": len(non_empty) - int(has_header),
                                          "landed_at": modified_at}
    return counts


def compare_files(landed: dict, database_rows: list, now: dt.datetime) -> dict:
    in_database = {row[0]: row for row in database_rows}
    not_ingested = []
    in_flight = []
    line_count_mismatch = []
    lines_unaccounted = []
    for file_name, landed_file in landed.items():
        row = in_database.get(file_name)
        if row is None:
            age_seconds = (now - landed_file["landed_at"]).total_seconds()
            if age_seconds < IN_FLIGHT_SECONDS:
                in_flight.append(file_name)
            else:
                not_ingested.append(file_name)
            continue
        _name, data_lines, events, duplicates, quarantined = row
        if data_lines != landed_file["data_lines"]:
            line_count_mismatch.append(file_name)
        if events + duplicates + quarantined != data_lines:
            lines_unaccounted.append(file_name)
    ingested_but_missing = sorted(set(in_database) - set(landed))
    return {"files_landed": len(landed),
            "data_lines_landed": sum(item["data_lines"] for item in landed.values()),
            "files_ingested": len(in_database),
            "files_in_flight": len(in_flight),
            "files_not_ingested": not_ingested[:FAILED_FILES_SHOWN],
            "files_not_ingested_count": len(not_ingested),
            "files_with_line_count_mismatch": line_count_mismatch[:FAILED_FILES_SHOWN],
            "files_with_line_count_mismatch_count": len(line_count_mismatch),
            "files_with_unaccounted_lines": lines_unaccounted[:FAILED_FILES_SHOWN],
            "files_with_unaccounted_lines_count": len(lines_unaccounted),
            "ingested_files_no_longer_in_landing": ingested_but_missing[:FAILED_FILES_SHOWN]}


def query_one(cursor, sql: str):
    cursor.execute(sql)
    return cursor.fetchone()


def query_all(cursor, sql: str) -> list:
    cursor.execute(sql)
    return cursor.fetchall()


def run(quiet: bool) -> int:
    log = runlog.RunLog("reconcile_feed", settings.RUN_LOG_DIR, quiet=quiet)
    connection = None
    try:
        with log.stage("count_landed_files"):
            landed = count_landed_files(settings.LANDING_DIR)
        with log.stage("read_database"):
            connection = postgres_sink.connect()
            # One snapshot for every query below, so a batch committing while
            # the checks run cannot make them disagree with each other.
            connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            with connection.cursor() as cursor:
                now = runlog.utc_now()
                cursor.execute(DATABASE_COUNTS_PER_FILE)
                per_file = cursor.fetchall()
                (stored_twice,) = query_one(cursor, EVENT_IDS_STORED_TWICE)
                (scoreboard_differences,) = query_one(cursor, SCOREBOARD_DIFFERENCES)
                (device_scoreboard_differences,) = query_one(cursor, DEVICE_SCOREBOARD_DIFFERENCES)
                lines_in_two_places = len(query_all(cursor, LINES_IN_TWO_PLACES))
                (orphan_duplicates,) = query_one(cursor, DUPLICATES_WITHOUT_KNOWN_EVENT)
                (id_collisions,) = query_one(cursor, ID_COLLISIONS)
                cursor.execute(TOTALS)
                totals = dict(zip([column.name for column in cursor.description],
                                  cursor.fetchone()))
                cursor.execute(PURCHASES_PER_DAY)
                purchases_per_day = [dict(zip([column.name for column in cursor.description], row))
                                     for row in cursor.fetchall()]
            connection.commit()
        files = compare_files(landed, per_file, now)
        checks = {
            "every_landed_file_ingested": files["files_not_ingested_count"] == 0,
            "file_line_counts_agree": files["files_with_line_count_mismatch_count"] == 0,
            "every_line_in_exactly_one_place": files["files_with_unaccounted_lines_count"] == 0
                                               and lines_in_two_places == 0,
            "no_event_id_stored_twice": stored_twice == 0,
            "scoreboard_equals_fresh_count": scoreboard_differences == 0,
            "device_scoreboard_equals_fresh_count": device_scoreboard_differences == 0,
            "every_duplicate_points_at_a_known_event": orphan_duplicates == 0,
        }
        result = {"run_id": log.run_id, "checked_at": now, "checks": checks,
                  "all_passed": all(checks.values()), "files": files, "totals": totals,
                  "scoreboard_cells_that_differ": scoreboard_differences,
                  "event_ids_stored_twice": stored_twice,
                  "lines_recorded_in_two_places": lines_in_two_places,
                  "id_collisions_not_counted": id_collisions,
                  "purchases_per_day_utc": purchases_per_day}
        os.makedirs(settings.RECONCILIATION_DIR, exist_ok=True)
        result_path = os.path.join(settings.RECONCILIATION_DIR, f"{log.run_id}-reconciliation.json")
        with open(result_path, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2, default=str)
        log.write("run_finished", status="passed" if result["all_passed"] else "failed",
                  checks=checks, totals=totals, id_collisions_not_counted=id_collisions,
                  files_landed=files["files_landed"],
                  data_lines_landed=files["data_lines_landed"],
                  files_in_flight=files["files_in_flight"], result_file=result_path)
        return 0 if result["all_passed"] else 1
    except Exception as error:
        log.write("run_finished", status="error", error=repr(error))
        raise
    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconcile the landed feed with the database.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    sys.exit(run(parser.parse_args().quiet))


if __name__ == "__main__":
    main()
