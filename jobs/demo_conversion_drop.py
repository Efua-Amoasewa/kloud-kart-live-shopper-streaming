"""
demo_conversion_drop.py -- a test file that makes one category's carts stop
turning into purchases, to show the conversion watch firing.

TEST DATA ONLY. It writes one file into the landing folder in the
storefront's format, named events_000000_<time>_conversion_drill.csv so it
is obvious in every listing and its sequence number (0) never affects the
storefront's own numbering. Every row is an add-to-cart for one category,
timed now, with a random event id. Nothing else is touched.

Run it only on a test state, during a feed run, after at least 15 minutes of
normal traffic (the watch needs a baseline):
    docker compose exec spark python3 /opt/kloudkart/jobs/demo_conversion_drop.py
"""

import argparse
import csv
import datetime as dt
import os
import secrets

import runlog
import settings

DRILL_CATEGORY = "Phones and Accessories"
# The phone products in live.product_catalogue.
DRILL_PRODUCTS = list(range(9001, 9009))
# Enough cart adds to halve the category's recent purchases-per-cart rate:
# in the official run it saw about 750 cart adds and 160 purchases in 15 minutes.
DRILL_CART_ADDS = 600
DRILL_PRICE_GHS = "120.00"
EVENT_ID_HEX_DIGITS = 13
SESSION_ID_HEX_DIGITS = 10


def random_hex(digits: int) -> str:
    return secrets.token_hex((digits + 1) // 2)[:digits]


def run(quiet: bool) -> None:
    log = runlog.RunLog("demo_conversion_drop", settings.RUN_LOG_DIR, quiet=quiet)
    now = runlog.utc_now()
    file_name = f"events_000000_{now:%Y%m%dT%H%M%S}_conversion_drill.csv"
    partial_path = os.path.join(settings.LANDING_DIR, f".{file_name}.partial")
    rows = []
    for index in range(DRILL_CART_ADDS):
        rows.append([f"e-{random_hex(EVENT_ID_HEX_DIGITS)}", f"{now:%Y-%m-%d %H:%M:%S}",
                     f"s-{random_hex(SESSION_ID_HEX_DIGITS)}", "",
                     DRILL_PRODUCTS[index % len(DRILL_PRODUCTS)], DRILL_CATEGORY,
                     "add_to_cart", 1, DRILL_PRICE_GHS, "GHS", "android", "Accra"])
    with open(partial_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(settings.FEED_COLUMNS)
        writer.writerows(rows)
    # Renamed into place complete, as the storefront does.
    os.rename(partial_path, os.path.join(settings.LANDING_DIR, file_name))
    log.write("run_finished", status="written", file=file_name, cart_adds=len(rows),
              category=DRILL_CATEGORY)


def main() -> None:
    parser = argparse.ArgumentParser(description="Write a test file of cart adds with no purchases.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    run(parser.parse_args().quiet)


if __name__ == "__main__":
    main()
