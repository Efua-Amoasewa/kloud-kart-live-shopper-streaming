"""
compare_implementations.py -- do the Spark job and the plain-Python poller
apply the same rules?

For every line of every landed file it classifies the line with the poller's
plain-Python rules (simple_poller.py) and compares the result with what the
Spark job stored for that (file, line):
  * a line Spark quarantined must be quarantined by Python, for the same reason;
  * a line Spark kept (as an event or a duplicate) must be kept by Python;
  * for every stored event, every column must be equal.
Two independent implementations agreeing is the evidence that the simpler
design measured in ADR-004 does the same job, not an easier one.

    docker compose exec spark python3 /opt/kloudkart/jobs/compare_implementations.py
"""

import argparse
import glob
import json
import os
import sys

import postgres_sink
import runlog
import settings
import simple_poller

COMPARISON_DIR = os.path.join(settings.RUN_LOG_DIR, "..", "simple_poller")
EXAMPLES_SHOWN = 10

SPARK_OUTCOMES = """
SELECT source_file, source_line, 'event' AS outcome, NULL AS reason FROM live.shopper_events
UNION ALL
SELECT source_file, source_line, 'event', NULL FROM live.duplicate_events
UNION ALL
SELECT source_file, source_line, 'quarantine', reason FROM live.quarantine;
"""
SPARK_EVENTS = f"""
SELECT {', '.join(postgres_sink.STAGE_EVENT_COLUMNS[:-1])}
FROM live.shopper_events;
"""


def comparable(value):
    """Timestamps from the database carry a zone; the poller's are naive UTC."""
    if hasattr(value, "tzinfo") and value.tzinfo is not None:
        return value.replace(tzinfo=None)
    return value


def run(quiet: bool) -> int:
    log = runlog.RunLog("compare_implementations", settings.RUN_LOG_DIR, quiet=quiet)
    with log.stage("read_database"):
        connection = postgres_sink.connect()
        catalogue = postgres_sink.load_catalogue(connection)
        with connection.cursor() as cursor:
            cursor.execute(SPARK_OUTCOMES)
            spark_outcomes = {(row[0], row[1]): (row[2], row[3]) for row in cursor.fetchall()}
            cursor.execute(SPARK_EVENTS)
            spark_events = {(row[16], row[17]): row for row in cursor.fetchall()}
        connection.close()
    compared_columns = postgres_sink.STAGE_EVENT_COLUMNS[:-1]  # all but content_fingerprint
    outcome_mismatches = []
    column_mismatches = {}
    lines_compared = 0
    events_compared = 0
    with log.stage("classify_in_python_and_compare"):
        pattern = os.path.join(settings.LANDING_DIR, settings.LANDING_FILE_GLOB)
        for path in sorted(glob.glob(pattern)):
            _file_row, events, quarantined = simple_poller.read_file(path, catalogue)
            python_outcomes = {(row[16], row[17]): ("event", None, row) for row in events}
            python_outcomes.update({(row[0], row[1]): ("quarantine", row[2], None) for row in quarantined})
            for key, (outcome, reason, python_row) in python_outcomes.items():
                lines_compared += 1
                if spark_outcomes.get(key) != (outcome, reason):
                    outcome_mismatches.append({"line": key, "python": [outcome, reason],
                                               "spark": spark_outcomes.get(key)})
                    continue
                spark_row = spark_events.get(key)
                if python_row is None or spark_row is None:
                    continue
                events_compared += 1
                for position, column in enumerate(compared_columns):
                    if comparable(spark_row[position]) != comparable(python_row[position]):
                        column_mismatches.setdefault(column, []).append(
                            {"line": key, "spark": str(spark_row[position]),
                             "python": str(python_row[position])})
    result = {"run_id": log.run_id, "lines_compared": lines_compared,
              "stored_events_compared_column_by_column": events_compared,
              "columns_compared": compared_columns,
              "outcome_mismatches": len(outcome_mismatches),
              "outcome_mismatch_examples": outcome_mismatches[:EXAMPLES_SHOWN],
              "column_mismatches": {column: len(items) for column, items in column_mismatches.items()},
              "column_mismatch_examples": {column: items[:EXAMPLES_SHOWN]
                                           for column, items in column_mismatches.items()},
              "implementations_agree": not outcome_mismatches and not column_mismatches}
    os.makedirs(COMPARISON_DIR, exist_ok=True)
    result_path = os.path.join(COMPARISON_DIR, f"{log.run_id}-spark_vs_python.json")
    with open(result_path, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2, default=str)
    log.write("run_finished", status="agree" if result["implementations_agree"] else "differ",
              lines_compared=lines_compared, events_compared=events_compared,
              outcome_mismatches=len(outcome_mismatches),
              column_mismatches=result["column_mismatches"], result_file=result_path)
    return 0 if result["implementations_agree"] else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare the Spark job's results with the plain-Python rules.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    sys.exit(run(parser.parse_args().quiet))


if __name__ == "__main__":
    main()
