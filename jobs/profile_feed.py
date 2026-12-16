"""
profile_feed.py -- measure what is actually in the landed feed files.

This is how the problems in data_findings.md were detected. It reads the raw
files with Python's own csv module and makes no use of the pipeline's
parsing rules, so it can find things the pipeline was not built for. Every
figure in data_findings.md comes from its output in evidence/diagnosis/.

Run inside the Spark container (standard library only):
    python3 /opt/kloudkart/jobs/profile_feed.py
"""

import argparse
import collections
import csv
import datetime as dt
import glob
import json
import os
import re
import statistics

import runlog
import settings

DIAGNOSIS_DIR = os.path.join(settings.RUN_LOG_DIR, "..", "diagnosis")
# The timestamp layouts to look for; anything else is listed verbatim.
TIME_LAYOUTS = [
    ("plain yyyy-mm-dd hh:mm:ss", re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
     "%Y-%m-%d %H:%M:%S"),
    ("iso with +00:00 offset", re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$"),
     "%Y-%m-%dT%H:%M:%S%z"),
    ("report export dd/mm/yyyy hh:mm", re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
     "%d/%m/%Y %H:%M"),
]
EPOCH_MILLIS = re.compile(r"^\d{13}$")
MILLISECONDS_PER_SECOND = 1000
PLAIN_PRICE = re.compile(r"^\d+(\.\d+)?$")
# Lateness buckets, in seconds, for "landed minus event time".
LATENESS_BUCKETS = [
    ("ahead of landing (negative)", float("-inf"), 0),
    ("0-30 s", 0, 30),
    ("30 s-2 min", 30, 120),
    ("2-30 min", 120, 1_800),
    ("30 min-2 h", 1_800, 7_200),
    ("2-30 h", 7_200, 108_000),
    ("over 30 h", 108_000, float("inf")),
]
TOP_VALUES = 15
SECONDS_PER_DAY = 86_400


def landed_files(landing_dir: str) -> list:
    return sorted(glob.glob(os.path.join(landing_dir, settings.LANDING_FILE_GLOB)))


def sequence_number(file_name: str) -> int:
    # events_<seq:06d>_<wallclock>.csv: the sequence is the second part.
    return int(file_name.split("_")[1])


def parse_time(text: str):
    """(layout, utc datetime) for a known layout, else (None, None)."""
    for layout_name, pattern, strptime_format in TIME_LAYOUTS:
        if pattern.match(text):
            try:
                parsed = dt.datetime.strptime(text, strptime_format)
            except ValueError:
                return "matches a layout but is not a real date", None
            return layout_name, parsed.replace(tzinfo=dt.timezone.utc)
    if EPOCH_MILLIS.match(text):
        seconds = int(text) / MILLISECONDS_PER_SECOND
        return "epoch milliseconds", dt.datetime.fromtimestamp(seconds, dt.timezone.utc)
    return None, None


def lateness_bucket(seconds: float) -> str:
    for name, lower, upper in LATENESS_BUCKETS:
        if lower <= seconds < upper:
            return name
    return "unbucketed"


def read_feed(landing_dir: str) -> tuple:
    """Every file's facts and every data row with where it came from."""
    files = []
    rows = []
    for path in landed_files(landing_dir):
        file_name = os.path.basename(path)
        modified_at = dt.datetime.fromtimestamp(os.path.getmtime(path), dt.timezone.utc)
        with open(path, encoding="utf-8", newline="") as handle:
            records = list(csv.reader(handle))
        has_header = bool(records) and records[0][:1] == ["event_id"]
        header = records[0] if has_header else None
        data = records[1:] if has_header else records
        files.append({"file": file_name, "landed_at": modified_at, "has_header": has_header,
                      "header_columns": len(header) if header else None,
                      "data_rows": len(data)})
        for line_number, fields in enumerate(data, start=2 if has_header else 1):
            rows.append({"file": file_name, "line": line_number, "landed_at": modified_at,
                         "fields": fields})
    return files, rows


def profile_files(files: list) -> dict:
    sequences = sorted(sequence_number(item["file"]) for item in files)
    expected = set(range(sequences[0], sequences[-1] + 1)) if sequences else set()
    by_sequence = sorted(files, key=lambda item: sequence_number(item["file"]))
    landed_before_predecessor = sum(
        1 for previous, current in zip(by_sequence, by_sequence[1:])
        if current["landed_at"] < previous["landed_at"])
    rows_per_file = [item["data_rows"] for item in files]
    landing_times = [item["landed_at"] for item in files]
    return {
        "files": len(files),
        "files_without_header": sum(1 for item in files if not item["has_header"]),
        "header_widths": collections.Counter(item["header_columns"] for item in files
                                             if item["has_header"]),
        "first_sequence": sequences[0] if sequences else None,
        "last_sequence": sequences[-1] if sequences else None,
        "missing_sequence_numbers": sorted(expected - set(sequences))[:TOP_VALUES],
        "files_landed_before_a_lower_numbered_file": landed_before_predecessor,
        "data_rows_per_file_min_median_max": [min(rows_per_file), statistics.median(rows_per_file),
                                              max(rows_per_file)] if rows_per_file else None,
        "first_landing": min(landing_times) if landing_times else None,
        "last_landing": max(landing_times) if landing_times else None,
    }


def field_widths(rows: list) -> collections.Counter:
    return collections.Counter(len(row["fields"]) for row in rows)


def column_values(rows: list, column: str) -> list:
    position = settings.FEED_COLUMNS.index(column)
    return [row["fields"][position] for row in rows if len(row["fields"]) > position]


def profile_times(rows: list) -> dict:
    layouts = collections.Counter()
    unreadable = collections.Counter()
    lateness = collections.Counter()
    lateness_seconds = []
    time_position = settings.FEED_COLUMNS.index("event_time")
    for row in rows:
        if len(row["fields"]) <= time_position:
            continue
        text = row["fields"][time_position]
        layout, parsed = parse_time(text)
        if parsed is None:
            unreadable[text] += 1
            continue
        layouts[layout] += 1
        seconds_late = (row["landed_at"] - parsed).total_seconds()
        lateness_seconds.append(seconds_late)
        lateness[lateness_bucket(seconds_late)] += 1
    return {"layouts": layouts, "unreadable_values": unreadable,
            "lateness_buckets": {name: lateness[name] for name, _low, _high in LATENESS_BUCKETS},
            "lateness_seconds_min_median_max": [min(lateness_seconds),
                                                statistics.median(lateness_seconds),
                                                max(lateness_seconds)] if lateness_seconds else None}


def complete_rows(rows: list) -> list:
    return [row for row in rows if len(row["fields"]) >= len(settings.FEED_COLUMNS)]


def profile_duplicates(rows: list) -> dict:
    """Repeated event_ids: same file or not, same 12 fields or not, and which
    fields differ when they do."""
    by_event_id = collections.defaultdict(list)
    for row in complete_rows(rows):
        by_event_id[row["fields"][0]].append(row)
    repeated = {event_id: copies for event_id, copies in by_event_id.items() if len(copies) > 1}
    kinds = collections.Counter()
    differing_fields = collections.Counter()
    feed_width = len(settings.FEED_COLUMNS)
    payloads_by_file = collections.defaultdict(collections.Counter)
    for row in complete_rows(rows):
        payloads_by_file[row["file"]][tuple(row["fields"][1:feed_width])] += 1
    reused_id_copies_another_row = 0
    for copies in repeated.values():
        first = copies[0]
        for later in copies[1:]:
            same_file = later["file"] == first["file"]
            same_content = later["fields"][:feed_width] == first["fields"][:feed_width]
            kinds[(("same file" if same_file else "different file") + ", "
                   + ("identical content" if same_content else "different content"))] += 1
            if not same_content:
                payload = tuple(later["fields"][1:feed_width])
                if payloads_by_file[later["file"]][payload] > 1:
                    reused_id_copies_another_row += 1
                for position, name in enumerate(settings.FEED_COLUMNS):
                    if later["fields"][position] != first["fields"][position]:
                        differing_fields[name] += 1
    return {"event_ids_seen_more_than_once": len(repeated),
            "extra_copies": sum(len(copies) - 1 for copies in repeated.values()),
            "extra_copies_by_kind": kinds,
            "fields_that_differ_between_copies": differing_fields,
            "different_content_copies_whose_content_is_another_row_of_the_same_file":
                reused_id_copies_another_row}


def profile_prices(rows: list) -> dict:
    product_position = settings.FEED_COLUMNS.index("product_id")
    price_position = settings.FEED_COLUMNS.index("unit_price")
    currency_position = settings.FEED_COLUMNS.index("currency")
    cedi_prices = collections.defaultdict(list)
    for row in complete_rows(rows):
        fields = row["fields"]
        if (fields[product_position] != "" and fields[currency_position] == "GHS"
                and PLAIN_PRICE.match(fields[price_position])):
            cedi_prices[fields[product_position]].append(float(fields[price_position]))
    usual_price = {product: statistics.median(prices) for product, prices in cedi_prices.items()}
    pesewa_ratios = []
    for row in complete_rows(rows):
        fields = row["fields"]
        product = fields[product_position]
        if (fields[currency_position] == "GHp" and product in usual_price
                and PLAIN_PRICE.match(fields[price_position])):
            pesewa_ratios.append(round(float(fields[price_position]) / usual_price[product], 4))
    non_plain = collections.Counter(value for value in column_values(rows, "unit_price")
                                    if not PLAIN_PRICE.match(value))
    distinct_prices_per_product = [len(set(prices)) for prices in cedi_prices.values()]
    return {"currencies": collections.Counter(column_values(rows, "currency")),
            "non_numeric_prices": non_plain,
            "ghp_price_divided_by_usual_ghs_price": collections.Counter(pesewa_ratios),
            "distinct_ghs_prices_per_product_max": max(distinct_prices_per_product, default=0)}


def normalised_category(text: str) -> str:
    """Case, spaces and '&' aside, is it the same category name?"""
    return text.strip().lower().replace("&", "and")


def profile_products(rows: list) -> dict:
    product_position = settings.FEED_COLUMNS.index("product_id")
    category_position = settings.FEED_COLUMNS.index("category")
    categories_per_product = collections.defaultdict(set)
    occurrences = collections.Counter()
    for row in complete_rows(rows):
        product = row["fields"][product_position]
        occurrences[product] += 1
        categories_per_product[product].add(normalised_category(row["fields"][category_position]))
    numeric_ids = sorted(int(product) for product in occurrences if product.isdigit())
    catalogue = [product for product in numeric_ids if occurrences[str(product)] > 1]
    rows_outside_catalogue_range = sum(
        occurrences[str(product)] for product in numeric_ids
        if not settings.MIN_PRODUCT_ID <= product <= settings.MAX_PRODUCT_ID)
    return {"blank_product_ids": occurrences[""],
            "distinct_numeric_ids": len(numeric_ids),
            "ids_seen_more_than_once_min_max": [min(catalogue), max(catalogue)] if catalogue else None,
            "ids_seen_once": [product for product in numeric_ids if occurrences[str(product)] == 1][:TOP_VALUES],
            "ids_seen_once_count": sum(1 for product in numeric_ids if occurrences[str(product)] == 1),
            "ids_with_more_than_one_category": sum(1 for product, cats in categories_per_product.items()
                                                   if product != "" and len(cats) > 1),
            "rows_with_id_outside_9001_9999": rows_outside_catalogue_range,
            "ids_seen_more_than_once": catalogue[:TOP_VALUES * 3]}


def profile_sessions(rows: list) -> dict:
    """Does 'checkout' behave like a purchase? A purchase follows an
    add-to-cart in the same session."""
    session_position = settings.FEED_COLUMNS.index("session_id")
    type_position = settings.FEED_COLUMNS.index("event_type")
    customer_position = settings.FEED_COLUMNS.index("customer_id")
    city_position = settings.FEED_COLUMNS.index("city")
    types_by_session = collections.defaultdict(set)
    for row in complete_rows(rows):
        types_by_session[row["fields"][session_position]].add(row["fields"][type_position].lower())
    cart_spellings = {"add_to_cart", "cart_add", "addtocart"}
    purchase_like = collections.Counter()
    purchase_like_with_cart = collections.Counter()
    sessions_with_both_purchase_and_checkout = 0
    for session, types in types_by_session.items():
        if session == "":
            continue
        if "checkout" in types and types & {"purchase"}:
            sessions_with_both_purchase_and_checkout += 1
        for spelling in ("purchase", "checkout"):
            if spelling in types:
                purchase_like[spelling] += 1
                if types & cart_spellings:
                    purchase_like_with_cart[spelling] += 1
    customers = column_values(rows, "customer_id")
    cities = column_values(rows, "city")
    return {"blank_session_ids": sum(1 for value in column_values(rows, "session_id") if value == ""),
            "sessions_with_spelling": purchase_like,
            "of_those_sessions_with_an_add_to_cart": purchase_like_with_cart,
            "sessions_with_both_purchase_and_checkout": sessions_with_both_purchase_and_checkout,
            "blank_customer_ids": sum(1 for value in customers if value == ""),
            "customer_ids_total": len(customers),
            "cities": collections.Counter(cities).most_common(TOP_VALUES),
            "cities_with_a_comma": sum(1 for value in cities if "," in value),
            "devices": collections.Counter(column_values(rows, "device"))}


def profile_volume(files_profile: dict, rows: list) -> dict:
    span = (files_profile["last_landing"] - files_profile["first_landing"]).total_seconds()
    type_position = settings.FEED_COLUMNS.index("event_type")
    purchase_spellings = {"purchase", "checkout"}
    purchases = sum(1 for row in complete_rows(rows)
                    if row["fields"][type_position].lower() in purchase_spellings)
    rows_per_second = len(rows) / span if span else None
    return {"landing_span_seconds": round(span, 1),
            "data_rows_per_second": round(rows_per_second, 2) if rows_per_second else None,
            "purchase_rows": purchases,
            "purchase_rows_per_day_at_this_rate": round(purchases / span * SECONDS_PER_DAY) if span else None}


def run(quiet: bool) -> None:
    log = runlog.RunLog("profile_feed", settings.RUN_LOG_DIR, quiet=quiet)
    with log.stage("read_feed"):
        files, rows = read_feed(settings.LANDING_DIR)
    with log.stage("profile"):
        files_profile = profile_files(files)
        profile = {
            "run_id": log.run_id,
            "files": files_profile,
            "data_rows": len(rows),
            "fields_per_row": field_widths(rows),
            "event_time": profile_times(rows),
            "event_type_spellings": collections.Counter(column_values(rows, "event_type")),
            "category_spellings": collections.Counter(column_values(rows, "category")),
            "quantities": collections.Counter(column_values(rows, "quantity")),
            "prices": profile_prices(rows),
            "products": profile_products(rows),
            "duplicates": profile_duplicates(rows),
            "sessions_customers_places": profile_sessions(rows),
            "volume": profile_volume(files_profile, rows),
        }
    os.makedirs(DIAGNOSIS_DIR, exist_ok=True)
    output_path = os.path.join(DIAGNOSIS_DIR, f"{log.run_id}-feed_profile.json")
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(profile, handle, indent=2, default=str, ensure_ascii=False)
    log.write("run_finished", status="succeeded", files=len(files), data_rows=len(rows),
              result_file=output_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Profile the landed feed files.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    run(parser.parse_args().quiet)


if __name__ == "__main__":
    main()
