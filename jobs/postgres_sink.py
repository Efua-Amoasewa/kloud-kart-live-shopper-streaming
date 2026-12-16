"""
postgres_sink.py -- write one micro-batch to PostgreSQL in one transaction.

Why one transaction: the raw events, the scoreboard, the duplicate log, the
quarantine and the file ledger change together or not at all. A job killed
mid-batch leaves the database exactly as it was before that batch, and Spark
re-runs the batch on restart.

Why it is duplicate-safe (ADR-002):
  * shopper_events has event_id as its primary key: a re-sent or re-uploaded
    event is never stored twice (INSERT ... ON CONFLICT DO NOTHING);
  * the scoreboard is increased only by the rows that INSERT actually
    returned, in the same statement, so it can never count a duplicate;
  * every other table is keyed by (file, line) or (query, batch), so
    re-running a batch, or re-reading a file after a lost checkpoint, adds
    nothing.

The connection uses the standard PG* environment variables, which
docker-compose.yml fills from .env. No password appears in this code.
"""

import datetime as dt
import os

import psycopg

import settings

STAGE_EVENT_COLUMNS = [
    "event_id", "event_time", "session_id", "customer_id", "product_id",
    "product_issue", "category", "event_type", "quantity", "unit_price_ghs",
    "price_issue", "device", "city", "ab_variant", "is_late", "repairs",
    "source_file", "source_line", "landed_at", "row_fingerprint",
    "content_fingerprint",
]
STAGE_QUARANTINE_COLUMNS = ["source_file", "source_line", "reason", "event_id",
                            "raw_line", "landed_at"]
STAGE_FILE_COLUMNS = ["file_name", "landed_at", "size_bytes", "has_header",
                      "header_columns", "data_lines"]

CREATE_STAGE_TABLES = """
CREATE TEMP TABLE stage_events (
    event_id text, event_time timestamptz, session_id text, customer_id text,
    product_id integer, product_issue text, category text, event_type text,
    quantity integer, unit_price_ghs numeric(12, 2), price_issue text,
    device text, city text, ab_variant text, is_late boolean, repairs text,
    source_file text, source_line integer, landed_at timestamptz,
    row_fingerprint text, content_fingerprint text
) ON COMMIT DROP;
CREATE TEMP TABLE stage_quarantine (
    source_file text, source_line integer, reason text, event_id text,
    raw_line text, landed_at timestamptz
) ON COMMIT DROP;
CREATE TEMP TABLE stage_files (
    file_name text, landed_at timestamptz, size_bytes bigint,
    has_header boolean, header_columns integer, data_lines integer
) ON COMMIT DROP;
"""

BATCH_ALREADY_COMMITTED = """
SELECT 1 FROM live.stream_batches WHERE query_id = %(query_id)s AND batch_id = %(batch_id)s;
"""

INSERT_QUARANTINE = """
INSERT INTO live.quarantine (source_file, source_line, reason, event_id, raw_line,
                             landed_at, committed_at)
SELECT source_file, source_line, reason, event_id, raw_line, landed_at, clock_timestamp()
FROM stage_quarantine
ON CONFLICT (source_file, source_line) DO NOTHING;
"""

# The first time an event_id is seen wins: earliest landing, then file
# order, then line order. A re-send (data_findings F-03) is never stored,
# even when the old id it carries was first seen on a quarantined line and
# so is not among the stored events: it copies another row of its own file
# under an id already used. The scoreboard grows by exactly the rows that
# INSERT returned, in the same statement.
INSERT_EVENTS_AND_SCORE = """
WITH first_sighting AS (
    SELECT stage_events.*,
           row_number() OVER (PARTITION BY event_id
                              ORDER BY landed_at, source_file, source_line) AS sighting,
           EXISTS (SELECT 1 FROM stage_events AS same_file
                   WHERE same_file.source_file = stage_events.source_file
                     AND same_file.content_fingerprint = stage_events.content_fingerprint
                     AND same_file.event_id <> stage_events.event_id)
           AND EXISTS (SELECT 1 FROM live.quarantine AS seen
                       WHERE seen.event_id = stage_events.event_id) AS resent_under_quarantined_id
    FROM stage_events
),
inserted AS (
    INSERT INTO live.shopper_events (
        event_id, event_time, session_id, customer_id, product_id, product_issue,
        category, event_type, quantity, unit_price_ghs, price_issue, device, city,
        ab_variant, is_late, repairs, source_file, source_line, landed_at,
        committed_at, row_fingerprint)
    SELECT event_id, event_time, session_id, customer_id, product_id, product_issue,
           category, event_type, quantity, unit_price_ghs, price_issue, device, city,
           ab_variant, is_late, repairs, source_file, source_line, landed_at,
           clock_timestamp(), row_fingerprint
    FROM first_sighting
    WHERE sighting = 1 AND NOT resent_under_quarantined_id
    ON CONFLICT DO NOTHING
    RETURNING category, coalesce(nullif(device, ''), 'unknown') AS device,
              event_type, event_time, is_late
),
scored AS (
    INSERT INTO live.scoreboard_minute (category, minute_start, views, cart_adds,
                                        purchases, late_events, updated_at)
    SELECT category,
           date_trunc('minute', event_time) AS minute_start,
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'add_to_cart'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           count(*) FILTER (WHERE is_late),
           clock_timestamp()
    FROM inserted
    GROUP BY category, date_trunc('minute', event_time)
    ON CONFLICT (category, minute_start) DO UPDATE SET
        views       = live.scoreboard_minute.views       + EXCLUDED.views,
        cart_adds   = live.scoreboard_minute.cart_adds   + EXCLUDED.cart_adds,
        purchases   = live.scoreboard_minute.purchases   + EXCLUDED.purchases,
        late_events = live.scoreboard_minute.late_events + EXCLUDED.late_events,
        updated_at  = EXCLUDED.updated_at
    RETURNING 1
),
scored_by_device AS (
    INSERT INTO live.scoreboard_device_minute (category, device, minute_start, views,
                                               cart_adds, purchases, late_events, updated_at)
    SELECT category,
           device,
           date_trunc('minute', event_time) AS minute_start,
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'add_to_cart'),
           count(*) FILTER (WHERE event_type = 'purchase'),
           count(*) FILTER (WHERE is_late),
           clock_timestamp()
    FROM inserted
    GROUP BY category, device, date_trunc('minute', event_time)
    ON CONFLICT (category, device, minute_start) DO UPDATE SET
        views       = live.scoreboard_device_minute.views       + EXCLUDED.views,
        cart_adds   = live.scoreboard_device_minute.cart_adds   + EXCLUDED.cart_adds,
        purchases   = live.scoreboard_device_minute.purchases   + EXCLUDED.purchases,
        late_events = live.scoreboard_device_minute.late_events + EXCLUDED.late_events,
        updated_at  = EXCLUDED.updated_at
    RETURNING 1
)
SELECT (SELECT count(*) FROM inserted)         AS events_inserted,
       (SELECT count(*) FROM scored)           AS scoreboard_rows_touched,
       (SELECT count(*) FROM scored_by_device) AS device_scoreboard_rows_touched;
"""

# Every candidate line that did not become a stored event at its own
# (file, line) is a duplicate. Fingerprints tell a harmless repeat or re-send
# from an id collision. A whole file is always in one batch, so "another row
# of the same file" is always visible in stage_events.
INSERT_DUPLICATES = """
INSERT INTO live.duplicate_events (source_file, source_line, event_id, duplicate_kind,
                                   landed_at, committed_at, row_fingerprint)
SELECT stage_events.source_file, stage_events.source_line, stage_events.event_id,
       CASE WHEN stage_events.row_fingerprint = stored.row_fingerprint
                THEN 'identical_content'
            WHEN EXISTS (SELECT 1 FROM stage_events AS same_file
                         WHERE same_file.source_file = stage_events.source_file
                           AND same_file.content_fingerprint = stage_events.content_fingerprint
                           AND same_file.event_id <> stage_events.event_id)
                THEN 'copy_of_another_row'
            ELSE 'different_content' END,
       stage_events.landed_at, clock_timestamp(), stage_events.row_fingerprint
FROM stage_events
LEFT JOIN live.shopper_events AS stored ON stored.event_id = stage_events.event_id
WHERE NOT EXISTS (SELECT 1 FROM live.shopper_events AS here
                  WHERE here.source_file = stage_events.source_file
                    AND here.source_line = stage_events.source_line)
ON CONFLICT (source_file, source_line) DO NOTHING;
"""

INSERT_FILES = """
INSERT INTO live.ingested_files (file_name, landed_at, size_bytes, has_header,
                                 header_columns, data_lines, query_id, batch_id,
                                 committed_at)
SELECT file_name, landed_at, size_bytes, has_header, header_columns, data_lines,
       %(query_id)s, %(batch_id)s, clock_timestamp()
FROM stage_files
ON CONFLICT (file_name) DO NOTHING;
"""

INSERT_BATCH = """
INSERT INTO live.stream_batches (query_id, batch_id, files, data_lines, events_inserted,
                                 duplicates, quarantined, started_at, committed_at)
VALUES (%(query_id)s, %(batch_id)s, %(files)s, %(data_lines)s, %(events_inserted)s,
        %(duplicates)s, %(quarantined)s, %(started_at)s, clock_timestamp())
RETURNING committed_at;
"""


def connect() -> psycopg.Connection:
    """Open a connection from the PG* environment variables (libpq reads them).
    The session runs in UTC so naive timestamps from Spark mean UTC."""
    missing = [key for key in settings.PG_ENV_KEYS if not os.environ.get(key)]
    if missing:
        raise RuntimeError(f"missing database settings in the environment: {missing}")
    connection = psycopg.connect(autocommit=False)
    with connection.cursor() as cursor:
        cursor.execute("SET TIME ZONE 'UTC';")
    connection.commit()
    return connection


def load_catalogue(connection: psycopg.Connection) -> dict:
    """product_id -> category, from live.product_catalogue."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT product_id, category FROM live.product_catalogue;")
        catalogue = dict(cursor.fetchall())
    connection.commit()
    if not catalogue:
        raise RuntimeError("live.product_catalogue is empty: run jobs/sql/003_product_catalogue.sql")
    return catalogue


def apply_schema(connection: psycopg.Connection, sql_files: list) -> None:
    """Create whatever tables are missing. The SQL never drops anything."""
    with connection.cursor() as cursor:
        for sql_file in sql_files:
            with open(sql_file, encoding="utf-8") as handle:
                cursor.execute(handle.read())
    connection.commit()


def copy_rows(cursor, table: str, columns: list, rows: list) -> None:
    with cursor.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def write_batch(connection: psycopg.Connection, query_id: str, batch_id: int,
                file_rows: list, event_rows: list, quarantine_rows: list,
                started_at: dt.datetime) -> dict:
    """Commit one micro-batch. Returns what was written; returns
    {"skipped": True} when this (query, batch) was already committed, which
    happens when Spark re-runs a batch after a crash."""
    keys = {"query_id": query_id, "batch_id": batch_id}
    try:
        with connection.cursor() as cursor:
            cursor.execute(BATCH_ALREADY_COMMITTED, keys)
            if cursor.fetchone() is not None:
                connection.rollback()
                return {"skipped": True}
            cursor.execute(CREATE_STAGE_TABLES)
            copy_rows(cursor, "stage_events", STAGE_EVENT_COLUMNS, event_rows)
            copy_rows(cursor, "stage_quarantine", STAGE_QUARANTINE_COLUMNS, quarantine_rows)
            copy_rows(cursor, "stage_files", STAGE_FILE_COLUMNS, file_rows)
            # The re-send check looks rows up by file and content; index it so
            # a 35,000-row backlog batch stays fast.
            cursor.execute("CREATE INDEX ON stage_events (source_file, content_fingerprint);")
            cursor.execute(INSERT_QUARANTINE)
            quarantined = cursor.rowcount
            cursor.execute(INSERT_EVENTS_AND_SCORE)
            events_inserted, _scoreboard_rows, _device_scoreboard_rows = cursor.fetchone()
            cursor.execute(INSERT_DUPLICATES)
            duplicates = cursor.rowcount
            cursor.execute(INSERT_FILES, keys)
            data_lines = sum(row[STAGE_FILE_COLUMNS.index("data_lines")] for row in file_rows)
            cursor.execute(INSERT_BATCH, {**keys, "files": len(file_rows),
                                          "data_lines": data_lines,
                                          "events_inserted": events_inserted,
                                          "duplicates": duplicates,
                                          "quarantined": quarantined,
                                          "started_at": started_at})
            (committed_at,) = cursor.fetchone()
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return {"skipped": False, "files": len(file_rows), "data_lines": data_lines,
            "events_inserted": events_inserted, "duplicates": duplicates,
            "quarantined": quarantined, "committed_at": committed_at}
