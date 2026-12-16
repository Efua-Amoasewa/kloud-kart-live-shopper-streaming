-- 001_live_schema.sql -- every table the live pipeline writes, in schema "live".
--
-- Safe to run any number of times: it only creates what is missing and never
-- drops anything. The streaming job applies it at start-up
-- (postgres_sink.apply_schema, called from jobs/stream_events.py).
--
-- The duplicate-safety rules live here, in the keys, not in the Spark job:
--   * a shopper event is stored once per event_id (shopper_events primary key);
--   * every line of every landed file is accounted for exactly once, by
--     (source_file, source_line), in exactly one of shopper_events,
--     duplicate_events or quarantine;
--   * the scoreboard only ever grows by rows that were actually inserted into
--     shopper_events, in the same transaction (jobs/postgres_sink.py).
-- Timestamps are timestamptz and the server session runs in UTC.

CREATE SCHEMA IF NOT EXISTS live;

-- One row per genuine shopper event, after validation and de-duplication.
CREATE TABLE IF NOT EXISTS live.shopper_events (
    event_id          text          PRIMARY KEY,
    event_time        timestamptz   NOT NULL,
    session_id        text,
    customer_id       text,
    product_id        integer,
    product_issue     text          CHECK (product_issue IN ('missing', 'not_in_catalogue')),
    category          text          NOT NULL,
    event_type        text          NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity          integer       NOT NULL CHECK (quantity BETWEEN 1 AND 50),  -- settings.MIN_QUANTITY / MAX_QUANTITY
    unit_price_ghs    numeric(12, 2),
    price_issue       text          CHECK (price_issue IN ('quoted_in_pesewas', 'text_repaired', 'unreadable', 'out_of_range')),
    device            text,
    city              text,
    ab_variant        text,
    is_late           boolean       NOT NULL,
    repairs           text,
    source_file       text          NOT NULL,
    source_line       integer       NOT NULL,
    landed_at         timestamptz   NOT NULL,
    committed_at      timestamptz   NOT NULL,
    row_fingerprint   text          NOT NULL,
    UNIQUE (source_file, source_line)
);
CREATE INDEX IF NOT EXISTS shopper_events_event_time_idx
    ON live.shopper_events (event_time);
CREATE INDEX IF NOT EXISTS shopper_events_landed_at_idx
    ON live.shopper_events (landed_at);

-- A line whose event_id was already stored. Kept, never counted. Its kind:
--   identical_content    the same event again (a repeat, a re-uploaded file);
--   copy_of_another_row  an old id on a copy of another row of the same file:
--                        the storefront's re-send pattern, nothing is lost;
--   different_content    a different event under an id already used: an id
--                        collision. Not counted (it has no id of its own) and
--                        reported by jobs/reconcile_feed.py, because in a
--                        single feed it should never happen (data_findings F-03).
CREATE TABLE IF NOT EXISTS live.duplicate_events (
    source_file       text          NOT NULL,
    source_line       integer       NOT NULL,
    event_id          text          NOT NULL,
    duplicate_kind    text          NOT NULL CHECK (duplicate_kind IN ('identical_content', 'copy_of_another_row', 'different_content')),
    landed_at         timestamptz   NOT NULL,
    committed_at      timestamptz   NOT NULL,
    row_fingerprint   text          NOT NULL,
    PRIMARY KEY (source_file, source_line)
);
CREATE INDEX IF NOT EXISTS duplicate_events_event_id_idx
    ON live.duplicate_events (event_id);

-- A line that cannot be trusted, with the reason and the raw text, so
-- nothing is silently dropped and every line can be re-examined.
CREATE TABLE IF NOT EXISTS live.quarantine (
    source_file       text          NOT NULL,
    source_line       integer       NOT NULL,
    reason            text          NOT NULL,
    event_id          text,
    raw_line          text          NOT NULL,
    landed_at         timestamptz   NOT NULL,
    committed_at      timestamptz   NOT NULL,
    PRIMARY KEY (source_file, source_line)
);
-- A re-send may carry an id first seen on a quarantined line (postgres_sink.py).
CREATE INDEX IF NOT EXISTS quarantine_event_id_idx
    ON live.quarantine (event_id);

-- One row per landed file: what it held and when it became queryable.
-- landed_at is the file's modification time (it is renamed into place
-- complete); committed_at is when its rows became visible to queries.
CREATE TABLE IF NOT EXISTS live.ingested_files (
    file_name         text          PRIMARY KEY,
    landed_at         timestamptz   NOT NULL,
    size_bytes        bigint        NOT NULL,
    has_header        boolean       NOT NULL,
    header_columns    integer,
    data_lines        integer       NOT NULL,
    query_id          text          NOT NULL,
    batch_id          bigint        NOT NULL,
    committed_at      timestamptz   NOT NULL
);

-- One row per committed micro-batch: the job's own audit trail.
CREATE TABLE IF NOT EXISTS live.stream_batches (
    query_id          text          NOT NULL,
    batch_id          bigint        NOT NULL,
    files             integer       NOT NULL,
    data_lines        integer       NOT NULL,
    events_inserted   integer       NOT NULL,
    duplicates        integer       NOT NULL,
    quarantined       integer       NOT NULL,
    started_at        timestamptz   NOT NULL,
    committed_at      timestamptz   NOT NULL,
    PRIMARY KEY (query_id, batch_id)
);

-- Nana's live scoreboard: per category, per minute of event time.
-- Every count is the exact number of rows in shopper_events for that
-- category and minute (checked by jobs/reconcile_feed.py).
CREATE TABLE IF NOT EXISTS live.scoreboard_minute (
    category          text          NOT NULL,
    minute_start      timestamptz   NOT NULL,
    views             bigint        NOT NULL DEFAULT 0,
    cart_adds         bigint        NOT NULL DEFAULT 0,
    purchases         bigint        NOT NULL DEFAULT 0,
    late_events       bigint        NOT NULL DEFAULT 0,
    updated_at        timestamptz   NOT NULL,
    PRIMARY KEY (category, minute_start)
);
