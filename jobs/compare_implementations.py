"""
compare_implementations.py -- do the Spark job and the plain-Python poller
apply the same rules?

For every line of every file the SPARK job ingested, it classifies the line
with the poller's plain-Python rules (simple_poller.py) and compares the
result with what Spark stored for that (file, line):
  * a line Spark quarantined must be quarantined by Python, for the same reason;
  * a line Spark kept (as an event or a duplicate) must be kept by Python;
  * for every stored event, every column must be equal;
  * no line may be known to only one of the two.
Only files a Spark query wrote are compared: on files the poller itself
wrote, the comparison would be Python against Python and prove nothing, so
the script refuses to run when Spark wrote none.

Two independent implementations agreeing is the evidence that the simpler
design measured in ADR-004 does the same job, not an easier one.

    docker compose exec spark python3 /opt/kloudkart/jobs/compare_implementations.py
"""

import argparse
import json
import os
import sys

import postgres_sink
import runlog
import settings
import simple_poller

EXAMPLES_SHOWN = 10
# Every stage column except the last, content_fingerprint, which is not stored.
COMPARED_COLUMNS = postgres_sink.STAGE_EVENT_COLUMNS[:-1]
SOURCE_FILE_POSITION = COMPARED_COLUMNS.index("source_file")
SOURCE_LINE_POSITION = COMPARED_COLUMNS.index("source_line")
QUARANTINE_FILE_POSITION = postgres_sink.STAGE_QUARANTINE_COLUMNS.index("source_file")
QUARANTINE_LINE_POSITION = postgres_sink.STAGE_QUARANTINE_COLUMNS.index("source_line")
QUARANTINE_REASON_POSITION = postgres_sink.STAGE_QUARANTINE_COLUMNS.index("reason")

SPARK_FILES = """
SELECT file_name FROM live.ingested_files WHERE query_id <> %(poller)s;
"""
SPARK_OUTCOMES = """
WITH spark_files AS (
    SELECT file_name FROM live.ingested_files WHERE query_id <> %(poller)s
)
SELECT source_file, source_line, 'event' AS outcome, NULL AS reason
FROM live.shopper_events WHERE source_file IN (SELECT file_name FROM spark_files)
UNION ALL
SELECT source_file, source_line, 'event', NULL
FROM live.duplicate_events WHERE source_file IN (SELECT file_name FROM spark_files)
UNION ALL
SELECT source_file, source_line, 'quarantine', reason
FROM live.quarantine WHERE source_file IN (SELECT file_name FROM spark_files);
"""
SPARK_EVENTS = f"""
SELECT {', '.join(COMPARED_COLUMNS)}
FROM live.shopper_events
WHERE source_file IN (SELECT file_name FROM live.ingested_files WHERE query_id <> %(poller)s);
"""


def comparable(value):
    """Timestamps from the database carry a zone; the poller's are naive UTC."""
    if hasattr(value, "tzinfo") and value.tzinfo is not None:
        return value.replace(tzinfo=None)
    return value


def read_spark_results(connection) -> tuple:
    keys = {"poller": simple_poller.POLLER_ID}
    with connection.cursor() as cursor:
        cursor.execute(SPARK_FILES, keys)
        spark_files = {row[0] for row in cursor.fetchall()}
        cursor.execute(SPARK_OUTCOMES, keys)
        outcomes = {(row[0], row[1]): (row[2], row[3]) for row in cursor.fetchall()}
        cursor.execute(SPARK_EVENTS, keys)
        events = {}
        for row in cursor.fetchall():
            events[(row[SOURCE_FILE_POSITION], row[SOURCE_LINE_POSITION])] = row
    connection.commit()
    return spark_files, outcomes, events


def python_outcomes_for(path: str, catalogue: dict) -> dict:
    """(file, line) -> (outcome, reason, row) by the plain-Python rules."""
    _file_row, events, quarantined = simple_poller.read_file(path, catalogue)
    outcomes = {}
    for row in events:
        outcomes[(row[SOURCE_FILE_POSITION], row[SOURCE_LINE_POSITION])] = ("event", None, row)
    for row in quarantined:
        key = (row[QUARANTINE_FILE_POSITION], row[QUARANTINE_LINE_POSITION])
        outcomes[key] = ("quarantine", row[QUARANTINE_REASON_POSITION], None)
    return outcomes


def run(quiet: bool) -> int:
    log = runlog.RunLog("compare_implementations", settings.RUN_LOG_DIR, quiet=quiet)
    connection = None
    try:
        with log.stage("read_database"):
            connection = postgres_sink.connect()
            catalogue = postgres_sink.load_catalogue(connection)
            spark_files, spark_outcomes, spark_events = read_spark_results(connection)
        if not spark_files:
            log.write("run_finished", status="refused",
                      reason="no file was written by the Spark job: nothing to compare against")
            return 1
        outcome_mismatches = []
        column_mismatches = {}
        python_keys = set()
        events_compared = 0
        with log.stage("classify_in_python_and_compare", files=len(spark_files)):
            for file_name in sorted(spark_files):
                path = os.path.join(settings.LANDING_DIR, file_name)
                for key, (outcome, reason, python_row) in python_outcomes_for(path, catalogue).items():
                    python_keys.add(key)
                    if spark_outcomes.get(key) != (outcome, reason):
                        outcome_mismatches.append({"line": key, "python": [outcome, reason],
                                                   "spark": spark_outcomes.get(key)})
                        continue
                    spark_row = spark_events.get(key)
                    if python_row is None or spark_row is None:
                        continue
                    events_compared += 1
                    for position, column in enumerate(COMPARED_COLUMNS):
                        if comparable(spark_row[position]) != comparable(python_row[position]):
                            column_mismatches.setdefault(column, []).append(
                                {"line": key, "spark": str(spark_row[position]),
                                 "python": str(python_row[position])})
        only_in_spark = sorted(set(spark_outcomes) - python_keys)
        agree = not outcome_mismatches and not column_mismatches and not only_in_spark
        result = {"run_id": log.run_id, "files_compared": len(spark_files),
                  "lines_compared": len(python_keys),
                  "stored_events_compared_column_by_column": events_compared,
                  "columns_compared": COMPARED_COLUMNS,
                  "outcome_mismatches": len(outcome_mismatches),
                  "outcome_mismatch_examples": outcome_mismatches[:EXAMPLES_SHOWN],
                  "lines_only_spark_recorded": len(only_in_spark),
                  "lines_only_spark_recorded_examples": only_in_spark[:EXAMPLES_SHOWN],
                  "column_mismatches": {column: len(items) for column, items in column_mismatches.items()},
                  "column_mismatch_examples": {column: items[:EXAMPLES_SHOWN]
                                               for column, items in column_mismatches.items()},
                  "implementations_agree": agree}
        os.makedirs(settings.COMPARISON_DIR, exist_ok=True)
        result_path = os.path.join(settings.COMPARISON_DIR, f"{log.run_id}-spark_vs_python.json")
        with open(result_path, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2, default=str)
        log.write("run_finished", status="agree" if agree else "differ",
                  lines_compared=len(python_keys), events_compared=events_compared,
                  outcome_mismatches=len(outcome_mismatches),
                  lines_only_spark_recorded=len(only_in_spark),
                  column_mismatches=result["column_mismatches"], result_file=result_path)
        return 0 if agree else 1
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise
    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare the Spark job's results with the plain-Python rules.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    sys.exit(run(parser.parse_args().quiet))


if __name__ == "__main__":
    main()
