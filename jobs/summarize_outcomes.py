"""
summarize_outcomes.py -- what the pipeline did with every line, counted.

Writes evidence/diagnosis/<run_id>-pipeline_outcomes.json with, from the
database: lines per outcome, quarantine reasons, duplicate kinds, every kind
of repair (category corrections from the catalogue included), price and
product issues, late events, and purchases with revenue. Original spellings
are counted from the raw files by profile_feed.py. data_findings.md
quotes these figures, so none is typed by hand.

    docker compose exec spark python3 /opt/kloudkart/jobs/summarize_outcomes.py
"""

import argparse
import json
import os

import postgres_sink
import runlog
import settings


QUERIES = {
    "lines_by_outcome": """
        SELECT 'stored_event' AS outcome, count(*) FROM live.shopper_events
        UNION ALL SELECT 'duplicate', count(*) FROM live.duplicate_events
        UNION ALL SELECT 'quarantined', count(*) FROM live.quarantine;""",
    "quarantine_reasons": """
        SELECT reason, count(*) FROM live.quarantine GROUP BY reason ORDER BY count(*) DESC;""",
    "duplicate_kinds": """
        SELECT duplicate_kind, count(*) FROM live.duplicate_events
        GROUP BY duplicate_kind ORDER BY count(*) DESC;""",
    "repairs": """
        SELECT repair, count(*)
        FROM live.shopper_events, unnest(string_to_array(repairs, ',')) AS repair
        GROUP BY repair ORDER BY count(*) DESC;""",
    "price_issues": """
        SELECT coalesce(price_issue, 'none'), count(*) FROM live.shopper_events
        GROUP BY price_issue ORDER BY count(*) DESC;""",
    "product_issues": """
        SELECT coalesce(product_issue, 'none'), count(*) FROM live.shopper_events
        GROUP BY product_issue ORDER BY count(*) DESC;""",
    "events_by_type": """
        SELECT event_type, count(*) FROM live.shopper_events GROUP BY event_type ORDER BY event_type;""",
    "late_events": """
        SELECT is_late, count(*) FROM live.shopper_events GROUP BY is_late ORDER BY is_late;""",
    "purchases_and_revenue": """
        SELECT count(*) AS purchases,
               sum(quantity * unit_price_ghs) AS revenue_ghs_where_price_known,
               count(*) FILTER (WHERE unit_price_ghs IS NULL) AS purchases_without_price,
               sum(quantity * unit_price_ghs) FILTER (WHERE price_issue = 'quoted_in_pesewas')
                   AS revenue_from_pesewa_quoted_rows_after_conversion
        FROM live.shopper_events WHERE event_type = 'purchase';""",
}


def run(quiet: bool) -> None:
    log = runlog.RunLog("summarize_outcomes", settings.RUN_LOG_DIR, quiet=quiet)
    summary = {"run_id": log.run_id}
    with log.stage("query"):
        connection = postgres_sink.connect()
        try:
            with connection.cursor() as cursor:
                for name, sql in QUERIES.items():
                    cursor.execute(sql)
                    columns = [column.name for column in cursor.description]
                    summary[name] = [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            connection.close()
    os.makedirs(settings.DIAGNOSIS_DIR, exist_ok=True)
    output_path = os.path.join(settings.DIAGNOSIS_DIR, f"{log.run_id}-pipeline_outcomes.json")
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    log.write("run_finished", status="succeeded", result_file=output_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Count what the pipeline did with every line.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    run(parser.parse_args().quiet)


if __name__ == "__main__":
    main()
