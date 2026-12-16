"""
simple_poller.py -- the simpler design, built so it could be measured.

The alternative to Spark that ADR-004 weighs: a plain Python loop that polls
the landing folder every few seconds, parses each new file with the csv
module, and commits it through exactly the same database transaction as the
Spark job (postgres_sink.write_batch). It has no checkpoint: the database's
own file ledger (live.ingested_files) says which files are done.

It applies the same rules as parse_events.py, written in plain Python, and
mirrors Spark's details where they matter: Spark's trim removes spaces only,
lines break on CRLF or LF, the header is the file's first line, prices are
read to two decimals (rounding half up) before pesewas are converted. The
two implementations are checked against each other on the same files
(jobs/compare_implementations.py), which also guards each against its own bugs.

Not the production job. Run it only instead of the Spark job, never beside it:
    docker compose exec spark python3 /opt/kloudkart/jobs/simple_poller.py
"""

import argparse
import csv
import datetime as dt
import decimal
import hashlib
import math
import os
import re
import time

import job_control
import postgres_sink
import runlog
import settings

POLLER_ID = "simple-poller"
UNIT_SEPARATOR = "\u001f"  # joins fields for the fingerprint, as parse_events.py does
PRICE_PLACES = decimal.Decimal("0.01")
SPARK_TRIM_CHARACTERS = " "  # Spark's trim() removes spaces only
LINE_BREAK = re.compile(r"\r?\n")
PLAIN_PRICE = re.compile(settings.PLAIN_PRICE_PATTERN)
CEDI_PREFIX = re.compile(settings.CEDI_PREFIX_PATTERN)
EPOCH_MILLIS = re.compile(settings.EPOCH_MILLIS_PATTERN)
DATE_FIRST_LAYOUT = re.compile(settings.DATE_FIRST_LAYOUT_PATTERN)
ISO_OFFSET = re.compile(settings.ISO_OFFSET_PATTERN)
# The three text layouts of parse_events.py, in Python's strptime language.
TIME_FORMAT_PLAIN = "%Y-%m-%d %H:%M:%S"
TIME_FORMAT_ISO = "%Y-%m-%dT%H:%M:%S%z"
TIME_FORMAT_REPORT_EXPORT = "%d/%m/%Y %H:%M"
MILLISECONDS_PER_SECOND = 1000
REQUIRED_FIELDS = len(settings.FEED_COLUMNS)
MAX_FIELDS = REQUIRED_FIELDS + len(settings.OPTIONAL_COLUMNS)
# Line numbers count from 1, as a text editor shows them.
FIRST_LINE_NUMBER = 1

DONE_FILES = "SELECT file_name FROM live.ingested_files;"
LAST_BATCH = "SELECT coalesce(max(batch_id), -1) FROM live.stream_batches WHERE query_id = %(query_id)s;"


def spark_trim(text: str) -> str:
    return text.strip(SPARK_TRIM_CHARACTERS)


def blank_to_none(text: str):
    trimmed = spark_trim(text)
    return trimmed or None


def parse_with(text: str, time_format: str):
    try:
        return dt.datetime.strptime(text, time_format)
    except ValueError:
        return None


def parse_time(raw_time: str):
    """The event time as naive UTC, or None when no layout fits."""
    text = spark_trim(raw_time)
    plain = parse_with(text, TIME_FORMAT_PLAIN)
    if plain is not None:
        return plain
    if ISO_OFFSET.search(text):
        iso = parse_with(text, TIME_FORMAT_ISO)
        if iso is not None:
            return iso.astimezone(dt.timezone.utc).replace(tzinfo=None)
    report_export = parse_with(text, TIME_FORMAT_REPORT_EXPORT)
    if report_export is not None:
        return report_export
    if EPOCH_MILLIS.match(text):
        seconds = int(text) / MILLISECONDS_PER_SECOND
        return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).replace(tzinfo=None)
    return None


def to_int(text: str):
    try:
        return int(spark_trim(text))
    except ValueError:
        return None


def id_if_valid(text: str, pattern: str):
    trimmed = spark_trim(text)
    return trimmed if re.search(pattern, trimmed) else None


def id_is_invalid(text: str, pattern: str) -> bool:
    trimmed = spark_trim(text)
    return trimmed != "" and not re.search(pattern, trimmed)


def fingerprint(fields: list) -> str:
    return hashlib.sha256(UNIT_SEPARATOR.join(fields).encode("utf-8")).hexdigest()


def whole_seconds(moment: dt.datetime) -> int:
    """Seconds since 1970, floored, as Spark's timestamp-to-long cast gives them."""
    return math.floor(moment.replace(tzinfo=dt.timezone.utc).timestamp())


def read_price(raw_price: str, currency: str) -> tuple:
    """(price in cedis or None, price_issue or None), as parse_events.py does."""
    raw = spark_trim(raw_price)
    repaired = CEDI_PREFIX.sub("", raw).replace(settings.THOUSANDS_SEPARATOR, "")
    is_plain = bool(PLAIN_PRICE.match(raw))
    is_repairable = not is_plain and bool(PLAIN_PRICE.match(repaired))
    if not (is_plain or is_repairable):
        return None, "unreadable"
    # Spark reads the text as decimal(14,2) (rounding half up) before converting.
    amount = decimal.Decimal(raw if is_plain else repaired).quantize(
        PRICE_PLACES, rounding=decimal.ROUND_HALF_UP)
    quoted_in_pesewas = currency == settings.CURRENCY_PESEWAS
    if quoted_in_pesewas:
        amount = amount / settings.PESEWAS_PER_CEDI
    if not settings.MIN_UNIT_PRICE_GHS <= float(amount) <= settings.MAX_UNIT_PRICE_GHS:
        return None, "out_of_range"
    if quoted_in_pesewas:
        issue = "quoted_in_pesewas"
    elif is_repairable:
        issue = "text_repaired"
    else:
        issue = None
    return amount.quantize(PRICE_PLACES, rounding=decimal.ROUND_HALF_UP), issue


def quarantine_reason(fields: list, event_time, event_type, category, quantity,
                      currency: str, seconds_late):
    if len(fields) > MAX_FIELDS:
        return "too_many_fields"
    if len(fields) < REQUIRED_FIELDS:
        return "truncated_row"
    if not re.search(settings.EVENT_ID_PATTERN, spark_trim(fields[0])):
        return "bad_event_id"
    if event_time is None:
        return "unreadable_event_time"
    if event_type is None:
        return "unknown_event_type"
    if category is None:
        return "unknown_category"
    if quantity is None or not settings.MIN_QUANTITY <= quantity <= settings.MAX_QUANTITY:
        return "quantity_out_of_range"
    if currency not in (settings.CURRENCY_CEDIS, settings.CURRENCY_PESEWAS):
        return "unknown_currency"
    if seconds_late < -settings.MAX_SECONDS_AHEAD_OF_LANDING:
        return "event_time_in_future"
    if seconds_late > settings.MAX_SECONDS_LATE:
        return "event_too_late"
    return None


def repairs_made(named: dict, event_type: str, category: str, category_from_text,
                 category_from_catalogue, device) -> list:
    """The repairs a stored event needed, in parse_events.py's order."""
    city_raw = spark_trim(named["city"])
    candidates = [
        ("event_type_spelling", spark_trim(named["event_type"]) != event_type),
        ("category_from_catalogue", category_from_catalogue is not None
         and category_from_text != category_from_catalogue),
        ("category_spelling", named["category"] != category and category_from_text == category),
        ("event_time_layout", not DATE_FIRST_LAYOUT.match(spark_trim(named["event_time"]))),
        ("city_suffix_removed", settings.CITY_REGION_SEPARATOR in city_raw),
        ("session_id_dropped", id_is_invalid(named["session_id"], settings.SESSION_ID_PATTERN)),
        ("customer_id_dropped", id_is_invalid(named["customer_id"], settings.CUSTOMER_ID_PATTERN)),
        ("device_unknown", device is not None and device not in settings.KNOWN_DEVICES),
    ]
    return [name for name, applies in candidates if applies]


def classify_row(fields: list, file_name: str, line_number: int, landed_at: dt.datetime,
                 raw_line: str, catalogue: dict) -> tuple:
    """('event', row) or ('quarantine', row), in the column order postgres_sink expects."""
    padding = [""] * (MAX_FIELDS - len(fields))
    padded = fields + padding
    named = dict(zip(settings.FEED_COLUMNS + settings.OPTIONAL_COLUMNS, padded))
    event_time = parse_time(named["event_time"])
    event_type = settings.EVENT_TYPE_SPELLINGS.get(spark_trim(named["event_type"]).lower())
    product_number = to_int(named["product_id"])
    category_from_text = settings.CATEGORY_SPELLINGS.get(spark_trim(named["category"]).lower())
    category_from_catalogue = catalogue.get(product_number)
    category = category_from_catalogue or category_from_text
    quantity = to_int(named["quantity"])
    currency = spark_trim(named["currency"])
    seconds_late = (whole_seconds(landed_at) - whole_seconds(event_time)
                    if event_time is not None else 0)
    reason = quarantine_reason(fields, event_time, event_type, category, quantity,
                               currency, seconds_late)
    event_id = spark_trim(named["event_id"])
    if reason is not None:
        return "quarantine", (file_name, line_number, reason, event_id or None, raw_line, landed_at)

    unit_price, price_issue = read_price(named["unit_price"], currency)
    if spark_trim(named["product_id"]) == "":
        product_issue = "missing"
    elif category_from_catalogue is None:
        product_issue = "not_in_catalogue"
    else:
        product_issue = None
    device = blank_to_none(named["device"].lower())
    city_raw = spark_trim(named["city"])
    city_before_region = city_raw.split(settings.CITY_REGION_SEPARATOR)[0]
    repairs = repairs_made(named, event_type, category, category_from_text,
                           category_from_catalogue, device)
    feed_fields = padded[:REQUIRED_FIELDS]
    row = {
        "event_id": event_id, "event_time": event_time,
        "session_id": id_if_valid(named["session_id"], settings.SESSION_ID_PATTERN),
        "customer_id": id_if_valid(named["customer_id"], settings.CUSTOMER_ID_PATTERN),
        "product_id": product_number if product_issue != "missing" else None,
        "product_issue": product_issue, "category": category, "event_type": event_type,
        "quantity": quantity, "unit_price_ghs": unit_price, "price_issue": price_issue,
        "device": device,
        "city": blank_to_none(city_before_region),
        "ab_variant": blank_to_none(named["ab_variant"]),
        "is_late": seconds_late > settings.LATE_AFTER_SECONDS,
        "repairs": ",".join(repairs) or None,
        "source_file": file_name, "source_line": line_number, "landed_at": landed_at,
        "row_fingerprint": fingerprint(feed_fields),
        "content_fingerprint": fingerprint(feed_fields[1:]),
    }
    return "event", tuple(row[column] for column in postgres_sink.STAGE_EVENT_COLUMNS)


def read_file(path: str, catalogue: dict) -> tuple:
    """(file row, event rows, quarantine rows) for one landed file."""
    file_name = os.path.basename(path)
    # Milliseconds, as Spark's file metadata gives the modification time.
    modified_millis = math.floor(os.path.getmtime(path) * MILLISECONDS_PER_SECOND)
    landed_at = dt.datetime.fromtimestamp(modified_millis / MILLISECONDS_PER_SECOND,
                                          dt.timezone.utc).replace(tzinfo=None)
    with open(path, encoding="utf-8", newline="") as handle:
        all_lines = LINE_BREAK.split(handle.read())
    first_line = all_lines[0] if all_lines else ""
    has_header = first_line.startswith(settings.HEADER_PREFIX)
    header_columns = len(next(csv.reader([first_line]))) if has_header else None
    numbered = list(enumerate(all_lines, start=FIRST_LINE_NUMBER))
    data = [(number, line) for number, line in numbered
            if line != "" and not (has_header and number == FIRST_LINE_NUMBER)]
    events = []
    quarantined = []
    for line_number, line in data:
        fields = next(csv.reader([line]))
        outcome, row = classify_row(fields, file_name, line_number, landed_at, line, catalogue)
        if outcome == "event":
            events.append(row)
        else:
            quarantined.append(row)
    file_row = (file_name, landed_at, os.path.getsize(path), has_header, header_columns, len(data))
    return file_row, events, quarantined


def poll_once(connection, catalogue: dict, batch_id: int, log: runlog.RunLog) -> int:
    """Commit every landed file not yet in the database. Returns files committed."""
    started_at = runlog.utc_now()
    with connection.cursor() as cursor:
        cursor.execute(DONE_FILES)
        done = {row[0] for row in cursor.fetchall()}
    connection.commit()
    waiting = [path for path in job_control.landed_file_paths(settings.LANDING_DIR)
               if os.path.basename(path) not in done]
    new_files = waiting[:settings.MAX_FILES_PER_TRIGGER]
    if not new_files:
        return 0
    file_rows = []
    event_rows = []
    quarantine_rows = []
    for path in new_files:
        file_row, events, quarantined = read_file(path, catalogue)
        file_rows.append(file_row)
        event_rows += events
        quarantine_rows += quarantined
    result = postgres_sink.write_batch(connection, POLLER_ID, batch_id, file_rows,
                                       event_rows, quarantine_rows, started_at)
    if result["skipped"]:
        log.write("batch_skipped", batch_id=batch_id, reason="already committed")
        return len(file_rows)
    earliest = min(row[1] for row in file_rows).replace(tzinfo=dt.timezone.utc)
    seconds_to_queryable = (result["committed_at"] - earliest).total_seconds()
    log.write("batch_committed", batch_id=batch_id,
              oldest_file_seconds_to_queryable=round(seconds_to_queryable, 3),
              **{key: value for key, value in result.items() if key != "committed_at"})
    return len(file_rows)


def run(quiet: bool) -> None:
    log = runlog.RunLog("simple_poller", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"poll_seconds": settings.POLL_SECONDS,
                               "max_files_per_poll": settings.MAX_FILES_PER_TRIGGER})
    connection = None
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
            catalogue = postgres_sink.load_catalogue(connection)
            with connection.cursor() as cursor:
                cursor.execute(LAST_BATCH, {"query_id": POLLER_ID})
                (batch_id,) = cursor.fetchone()
            connection.commit()
        while not os.path.exists(settings.STOP_FILE):
            next_batch_id = batch_id + 1
            # Logs nothing on success: this runs every few seconds.
            with log.errors_named("poll", batch_id=next_batch_id):
                committed = poll_once(connection, catalogue, next_batch_id, log)
            if committed:
                batch_id = next_batch_id
            else:
                time.sleep(settings.POLL_SECONDS)
        os.remove(settings.STOP_FILE)
        log.write("run_finished", status="stopped")
    except KeyboardInterrupt:
        log.write("run_finished", status="interrupted")
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise
    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="The simpler design: poll the folder, no Spark.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    run(parser.parse_args().quiet)


if __name__ == "__main__":
    main()
