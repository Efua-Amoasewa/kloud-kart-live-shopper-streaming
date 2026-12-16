"""
simple_poller.py -- the simpler design, built so it could be measured.

The alternative to Spark that ADR-004 weighs: a plain Python loop that polls
the landing folder every few seconds, parses each new file with the csv
module, and commits it through exactly the same database transaction as the
Spark job (postgres_sink.write_batch). It has no checkpoint: the database's
own file ledger (live.ingested_files) says which files are done.

It applies the same rules as parse_events.py, written in plain Python. The
two implementations are checked against each other on the same files
(evidence/simple_poller/), which also guards each against its own bugs.

Not the production job. Run it only instead of the Spark job, never beside it:
    docker compose exec spark python3 /opt/kloudkart/jobs/simple_poller.py
"""

import argparse
import csv
import datetime as dt
import decimal
import glob
import hashlib
import math
import os
import re
import time

import postgres_sink
import runlog
import settings

POLLER_ID = "simple-poller"
POLL_SECONDS = 5  # the same cadence as the Spark job's trigger, for a fair comparison
UNIT_SEPARATOR = "\u001f"
PRICE_PLACES = decimal.Decimal("0.01")
PLAIN_PRICE = re.compile(r"^[0-9]+(\.[0-9]+)?$")
CEDI_PREFIX = re.compile(r"^GHS ?")
EPOCH_MILLIS = re.compile(r"^[0-9]{13}$")
ISO_DATE_START = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T]")
TIME_FORMATS = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"]
MILLISECONDS_PER_SECOND = 1000
REQUIRED_FIELDS = len(settings.FEED_COLUMNS)
MAX_FIELDS = REQUIRED_FIELDS + len(settings.OPTIONAL_COLUMNS)

DONE_FILES = "SELECT file_name FROM live.ingested_files;"
LAST_BATCH = "SELECT coalesce(max(batch_id), -1) FROM live.stream_batches WHERE query_id = %(query_id)s;"


def parse_time(text: str):
    text = text.strip()
    for time_format in TIME_FORMATS:
        try:
            parsed = dt.datetime.strptime(text, time_format)
        except ValueError:
            continue
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return parsed
    if EPOCH_MILLIS.match(text):
        seconds = int(text) / MILLISECONDS_PER_SECOND
        return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).replace(tzinfo=None)
    return None


def to_int(text: str):
    try:
        return int(text.strip())
    except ValueError:
        return None


def blank_to_none(text: str):
    stripped = text.strip()
    return stripped or None


def fingerprint(fields: list) -> str:
    return hashlib.sha256(UNIT_SEPARATOR.join(fields).encode("utf-8")).hexdigest()


def read_price(raw_price: str, currency: str) -> tuple:
    """(price in cedis or None, price_issue or None), as parse_events.py does."""
    raw = raw_price.strip()
    repaired = CEDI_PREFIX.sub("", raw).replace(",", "")
    is_plain = bool(PLAIN_PRICE.match(raw))
    is_repairable = not is_plain and bool(PLAIN_PRICE.match(repaired))
    if not (is_plain or is_repairable):
        return None, "unreadable"
    amount = decimal.Decimal(raw if is_plain else repaired)
    if currency == "GHp":
        amount = amount / settings.PESEWAS_PER_CEDI
    if not settings.MIN_UNIT_PRICE_GHS <= float(amount) <= settings.MAX_UNIT_PRICE_GHS:
        return None, "out_of_range"
    issue = "quoted_in_pesewas" if currency == "GHp" else ("text_repaired" if is_repairable else None)
    # Spark rounds decimals half-up; Python's default is half-to-even.
    return amount.quantize(PRICE_PLACES, rounding=decimal.ROUND_HALF_UP), issue


def quarantine_reason(fields: list, event_time, event_type, category, quantity,
                      currency: str, seconds_late):
    if len(fields) > MAX_FIELDS:
        return "too_many_fields"
    if len(fields) < REQUIRED_FIELDS:
        return "truncated_row"
    if not re.match(settings.EVENT_ID_PATTERN, fields[0].strip()):
        return "bad_event_id"
    if event_time is None:
        return "unreadable_event_time"
    if event_type is None:
        return "unknown_event_type"
    if category is None:
        return "unknown_category"
    if quantity is None or not settings.MIN_QUANTITY <= quantity <= settings.MAX_QUANTITY:
        return "quantity_out_of_range"
    if currency not in ("GHS", "GHp"):
        return "unknown_currency"
    if seconds_late < -settings.MAX_SECONDS_AHEAD_OF_LANDING:
        return "event_time_in_future"
    if seconds_late > settings.MAX_SECONDS_LATE:
        return "event_too_late"
    return None


def classify_row(fields: list, file_name: str, line_number: int, landed_at: dt.datetime,
                 raw_line: str, catalogue: dict) -> tuple:
    """('event', row) or ('quarantine', row), in the column order postgres_sink expects."""
    padded = fields + [""] * (MAX_FIELDS - len(fields))
    named = dict(zip(settings.FEED_COLUMNS + settings.OPTIONAL_COLUMNS, padded))
    event_time = parse_time(named["event_time"])
    event_type = settings.EVENT_TYPE_SPELLINGS.get(named["event_type"].strip().lower())
    product_number = to_int(named["product_id"])
    category_from_text = settings.CATEGORY_SPELLINGS.get(named["category"].strip().lower())
    category_from_catalogue = catalogue.get(product_number)
    category = category_from_catalogue or category_from_text
    quantity = to_int(named["quantity"])
    currency = named["currency"].strip()
    # Whole seconds, as Spark's timestamp-to-long cast gives them.
    seconds_late = (math.floor(landed_at.replace(tzinfo=dt.timezone.utc).timestamp())
                    - math.floor(event_time.replace(tzinfo=dt.timezone.utc).timestamp())
                    if event_time is not None else 0)
    reason = quarantine_reason(fields, event_time, event_type, category, quantity,
                               currency, seconds_late)
    event_id = named["event_id"].strip()
    if reason is not None:
        return "quarantine", (file_name, line_number, reason, event_id or None, raw_line, landed_at)

    unit_price, price_issue = read_price(named["unit_price"], currency)
    if named["product_id"].strip() == "":
        product_issue = "missing"
    elif category_from_catalogue is None:
        product_issue = "not_in_catalogue"
    else:
        product_issue = None
    city_raw = named["city"].strip()
    repairs = [
        "event_type_spelling" if named["event_type"].strip() != event_type else None,
        "category_from_catalogue" if category_from_catalogue is not None
        and category_from_text != category_from_catalogue else None,
        "category_spelling" if named["category"] != category and category_from_text == category else None,
        "event_time_layout" if not ISO_DATE_START.match(named["event_time"].strip()) else None,
        "city_suffix_removed" if "," in city_raw else None,
    ]
    feed_fields = padded[:REQUIRED_FIELDS]
    row = {
        "event_id": event_id, "event_time": event_time,
        "session_id": blank_to_none(named["session_id"]),
        "customer_id": blank_to_none(named["customer_id"]),
        "product_id": product_number if product_issue != "missing" else None,
        "product_issue": product_issue, "category": category, "event_type": event_type,
        "quantity": quantity, "unit_price_ghs": unit_price, "price_issue": price_issue,
        "device": named["device"].strip().lower(),
        "city": blank_to_none(city_raw.split(",")[0]),
        "ab_variant": blank_to_none(named["ab_variant"]),
        "is_late": seconds_late > settings.LATE_AFTER_SECONDS,
        "repairs": ",".join(item for item in repairs if item) or None,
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
        text = handle.read()
    numbered = [(number, line) for number, line in enumerate(text.splitlines(), start=1) if line != ""]
    has_header = bool(numbered) and numbered[0][1].startswith(settings.HEADER_PREFIX)
    header_columns = len(next(csv.reader([numbered[0][1]]))) if has_header else None
    data = numbered[1:] if has_header else numbered
    events = []
    quarantined = []
    for line_number, line in data:
        fields = next(csv.reader([line]))
        outcome, row = classify_row(fields, file_name, line_number, landed_at, line, catalogue)
        (events if outcome == "event" else quarantined).append(row)
    file_row = (file_name, landed_at, os.path.getsize(path), has_header, header_columns, len(data))
    return file_row, events, quarantined


def poll_once(connection, catalogue: dict, batch_id: int, log: runlog.RunLog) -> int:
    """Commit every landed file not yet in the database. Returns files committed."""
    started_at = runlog.utc_now()
    with connection.cursor() as cursor:
        cursor.execute(DONE_FILES)
        done = {row[0] for row in cursor.fetchall()}
    connection.commit()
    pattern = os.path.join(settings.LANDING_DIR, settings.LANDING_FILE_GLOB)
    new_files = sorted(path for path in glob.glob(pattern) if os.path.basename(path) not in done)
    new_files = new_files[:settings.MAX_FILES_PER_TRIGGER]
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
    earliest = min(row[1] for row in file_rows).replace(tzinfo=dt.timezone.utc)
    log.write("batch_committed", batch_id=batch_id,
              oldest_file_seconds_to_queryable=round((result["committed_at"] - earliest).total_seconds(), 3),
              **{key: value for key, value in result.items() if key != "committed_at"})
    return len(file_rows)


def run(quiet: bool) -> None:
    log = runlog.RunLog("simple_poller", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"poll_seconds": POLL_SECONDS,
                               "max_files_per_poll": settings.MAX_FILES_PER_TRIGGER})
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
            catalogue = postgres_sink.load_catalogue(connection)
            with connection.cursor() as cursor:
                cursor.execute(LAST_BATCH, {"query_id": POLLER_ID})
                (batch_id,) = cursor.fetchone()
            connection.commit()
        while not os.path.exists(settings.STOP_FILE):
            batch_id += 1
            committed = poll_once(connection, catalogue, batch_id, log)
            if committed == 0:
                batch_id -= 1  # nothing written: reuse the number
                time.sleep(POLL_SECONDS)
        os.remove(settings.STOP_FILE)
        log.write("run_finished", status="stopped")
    except KeyboardInterrupt:
        log.write("run_finished", status="interrupted")
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="The simpler design: poll the folder, no Spark.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    run(parser.parse_args().quiet)


if __name__ == "__main__":
    main()
