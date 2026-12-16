"""
settings.py -- every setting the Kloud Kart live pipeline uses, in one place.

Paths and connection details come from the environment that
docker-compose.yml sets from .env; nothing secret is written here. Every
number below has a comment saying why it has that value.
"""

import os

# ----------------------------------------------------------------- locations
# Container-side paths of the two mounts, set by docker-compose.yml.
LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
JOBS_DIR = os.path.dirname(os.path.abspath(__file__))
SQL_DIR = os.path.join(JOBS_DIR, "sql")
# Run logs are written next to the code so they can be committed as evidence.
RUN_LOG_DIR = os.path.join(JOBS_DIR, "..", "evidence", "run_logs")

# The streaming query's checkpoint. The suffix is the scoreboard's version:
# a change the checkpoint cannot absorb gets a new folder (runbook.md).
# v2: the scoreboard by device (jobs/sql/004_scoreboard_by_device.sql),
# shipped in the Drill 2 rehearsal; the v1 folder is kept, not deleted.
STREAM_NAME = "shopper_events"
STREAM_CHECKPOINT = os.path.join(CHECKPOINT_DIR, f"{STREAM_NAME}_v2")
# Creating this file asks the running job to stop cleanly (runbook.md).
STOP_FILE = os.path.join(CHECKPOINT_DIR, f"STOP_{STREAM_NAME}")
# How often the job looks for the stop file while the query runs.
STOP_FILE_CHECK_SECONDS = 5

# Only files the storefront finished writing. The generator writes
# ".<name>.partial" first and renames it; Spark skips names starting with ".".
LANDING_FILE_GLOB = "events_*.csv"

# ------------------------------------------------------------------- spark
# The container is pinned to 2 CPUs by cgroup, but the JVM sees all 8 host
# CPUs, so "local[*]" would start 8 threads fighting over 2 CPUs.
SPARK_MASTER = "local[2]"
# One task per CPU: a micro-batch is a few files of ~100 rows each, so more
# shuffle partitions would only add scheduling overhead.
SHUFFLE_PARTITIONS = 2
# Ghana keeps UTC all year (no daylight saving), and the feed writes UTC.
SESSION_TIME_ZONE = "UTC"
# How often a micro-batch starts. The freshness bar is 30 s from a file
# landing to its rows being queryable; a 5 s trigger leaves the rest of the
# budget for reading, validating and committing (measured in latency_report.md).
TRIGGER_INTERVAL = "5 seconds"
# Cap on files per micro-batch, so a backlog (after an outage or a replay)
# is worked off in steady bites instead of one batch that blows the 30 s.
# At ~100 rows a file, 200 files is ~20,000 rows: one batch stays well
# inside the freshness budget on 2 CPUs (load test, latency_report.md).
MAX_FILES_PER_TRIGGER = 200

# ------------------------------------------------------------ the feed's shape
# Columns in the order the storefront writes them (the file header).
FEED_COLUMNS = [
    "event_id", "event_time", "session_id", "customer_id", "product_id",
    "category", "event_type", "quantity", "unit_price", "currency",
    "device", "city",
]
# Some files carry one extra trailing column for an A/B test (data_findings F-08).
OPTIONAL_COLUMNS = ["ab_variant"]
HEADER_PREFIX = "event_id,"

# Canonical names for the spellings seen in the feed (data_findings.md).
EVENT_TYPE_SPELLINGS = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORY_SPELLINGS = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
KNOWN_DEVICES = ["android", "ios", "desktop", "mobile_web"]

# ------------------------------------------------------- plausible value ranges
# Ids: the storefront's own formats (e-<13 hex>, s-<10 hex>, c-<6 digits>).
EVENT_ID_PATTERN = "^e-[0-9a-f]{13}$"
SESSION_ID_PATTERN = "^s-[0-9a-f]{10}$"
CUSTOMER_ID_PATTERN = "^c-[0-9]{6}$"
# Which products exist, and their category, comes from live.product_catalogue
# (jobs/sql/003_product_catalogue.sql), not from a range in code.
# One shopper action moves 1-5 units in the feed; 50 is a generous ceiling
# for a household, and 0 or negative quantities are never real.
MIN_QUANTITY = 1
MAX_QUANTITY = 50
# Catalogue prices run from about GH₵4 to GH₵6,500; GH₵100,000 is far above
# anything sold, so a larger figure is a unit or typing error.
MIN_UNIT_PRICE_GHS = 0.01
MAX_UNIT_PRICE_GHS = 100_000.0
# Prices quoted in pesewas ("GHp") are converted: 100 pesewas = 1 cedi.
PESEWAS_PER_CEDI = 100
# Event time against the moment the file landed. The storefront's clock may
# run slightly ahead, so allow 5 minutes into the future; anything later is
# a broken clock. Events more than 48 hours late are rejected as implausible:
# the latest genuine lateness measured in the feed is about 30 hours
# (data_findings F-05, ADR-003), so 48 hours keeps every real one with margin.
MAX_SECONDS_AHEAD_OF_LANDING = 5 * 60
MAX_SECONDS_LATE = 48 * 60 * 60
# An event is "late" for the scoreboard when it lands more than 2 minutes
# after it happened: normal events land within ~25 s (data_findings F-05).
LATE_AFTER_SECONDS = 2 * 60

# ------------------------------------------------------------------ database
# Connection details come from the environment, never from code or files.
PG_ENV_KEYS = ["PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD"]
SCHEMA = "live"

# ------------------------------------------------------------- freshness alert
# The brief's bar: a landed file's rows must be queryable within 30 s.
FRESHNESS_LIMIT_SECONDS = 30
# Check every 10 s: an alert then goes out at most ~40 s after a file landed
# (30 s bar + one check), and listing the folder that often costs nothing.
FRESHNESS_CHECK_SECONDS = 10
# Clear only after 3 healthy checks in a row (30 s), so a backlog that
# hovers around the bar does not send fire/clear/fire mails.
HEALTHY_CHECKS_TO_CLEAR = 3
# While still stale, remind once every 15 minutes, not on every check: a
# two-hour flash-sale problem sends 1 alert, 7 reminders and 1 all-clear.
REMINDER_EVERY_SECONDS = 15 * 60
# The mail catcher (docker-compose.yml, profile "alerts"), inside the network.
ALERT_SMTP_HOST = os.environ.get("ALERT_SMTP_HOST", "mailpit")
ALERT_SMTP_PORT = int(os.environ.get("ALERT_SMTP_PORT", "1025"))
ALERT_FROM = "live-pipeline@kloudkart.example"
ALERT_TO = "data-on-call@kloudkart.example"

# ------------------------------------------------- conversion watch (improvement)
# Nana's missed signal: shoppers adding to cart without buying. Compare the
# last 15 minutes with the 2 hours before, per category.
CONVERSION_RECENT_MINUTES = 15
CONVERSION_BASELINE_MINUTES = 120
# Judge only with enough cart adds to mean something: at today's volume a
# category sees ~470 in 15 minutes, so 100 is reached even on a quiet one.
CONVERSION_MIN_RECENT_CART_ADDS = 100
# Flag when purchases per cart add fall to half the baseline or below. Normal
# minute-to-minute noise at these volumes moves the rate by a few points; the
# late 3.5% of events (ADR-003) cannot halve it.
CONVERSION_DROP_SHARE = 0.5
# The scoreboard moves once a minute, so checking more often adds nothing.
CONVERSION_CHECK_SECONDS = 60
# One email per category per flag, then a reminder at most once an hour.
CONVERSION_REMINDER_SECONDS = 60 * 60
CONVERSION_ALERT_TO = "promotions-team@kloudkart.example"
