"""
parse_events.py -- turn landed feed files into classified lines.

Every line of every file ends up as exactly one of:
  * a header line (counted per file, not data);
  * a quarantined line, with a reason and its raw text kept;
  * a candidate shopper event, typed and normalised, with any repair it
    needed listed in its `repairs` column.

Duplicates are not decided here: that needs what is already stored, so the
database decides it inside the write transaction (postgres_sink.py).

Only built-in Spark functions are used: no Python UDFs on the hot path.
"""

from pyspark.sql import Column
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import settings

# A comma that is not inside double quotes: splits a CSV line into fields
# the way a CSV reader would, so a city such as "Accra, Greater Accra"
# counts as one field.
FIELD_SEPARATOR_OUTSIDE_QUOTES = ',(?=(?:[^"]*"[^"]*")*[^"]*$)'
# A file's lines end in CRLF (Python's csv writer) or LF.
LINE_BREAK = "\r?\n"
# Fields the storefront always writes, then the optional A/B column.
REQUIRED_FIELD_COUNT = len(settings.FEED_COLUMNS)
MAX_FIELD_COUNT = REQUIRED_FIELD_COUNT + len(settings.OPTIONAL_COLUMNS)
PARSE_SCHEMA = ", ".join(f"{name} string"
                         for name in settings.FEED_COLUMNS + settings.OPTIONAL_COLUMNS)
# Three of the four timestamp layouts found in the feed (data_findings
# F-07), in Spark's pattern language; the fourth is epoch milliseconds.
TIME_LAYOUT_PLAIN = "yyyy-MM-dd HH:mm:ss"
TIME_LAYOUT_ISO = "yyyy-MM-dd'T'HH:mm:ssXXX"
TIME_LAYOUT_REPORT_EXPORT = "dd/MM/yyyy HH:mm"
# split() with limit -1 keeps trailing empty fields, so "a,b," counts 3.
KEEP_TRAILING_EMPTY_FIELDS = -1
UNIT_SEPARATOR = "\u001f"  # joins fields for the fingerprint; never in the feed
FINGERPRINT_BITS = 256


def read_landed_files(spark, landing_dir: str) -> DataFrame:
    """The landing folder as a stream, one row per whole file, with the file's
    name, landing time and size. Whole files keep line numbers, so every line
    has a stable key (file, line) no matter how often the file is read."""
    return (spark.readStream
            .format("text")
            .option("wholetext", "true")
            .option("pathGlobFilter", settings.LANDING_FILE_GLOB)
            .option("maxFilesPerTrigger", settings.MAX_FILES_PER_TRIGGER)
            .load(landing_dir)
            .select(F.col("value").alias("file_text"),
                    F.col("_metadata.file_name").alias("source_file"),
                    F.col("_metadata.file_modification_time").alias("landed_at"),
                    F.col("_metadata.file_size").alias("size_bytes")))


def field_count(text: Column) -> Column:
    return F.size(F.split(text, FIELD_SEPARATOR_OUTSIDE_QUOTES, KEEP_TRAILING_EMPTY_FIELDS))


def describe_files(files: DataFrame) -> DataFrame:
    """One row per file: does it have a header (its first line), how wide is
    it, how many non-empty lines of data does it hold."""
    all_lines = F.split("file_text", LINE_BREAK)
    first_line = F.element_at(all_lines, 1)
    non_empty_lines = F.array_remove(all_lines, "")
    has_header = F.coalesce(first_line.startswith(settings.HEADER_PREFIX), F.lit(False))
    header_columns = F.when(has_header, field_count(first_line))
    data_lines = F.size(non_empty_lines) - F.when(has_header, 1).otherwise(0)
    return files.select("source_file", "landed_at", "size_bytes",
                        has_header.alias("has_header"),
                        header_columns.alias("header_columns"),
                        data_lines.alias("data_lines"))


def split_into_lines(files: DataFrame) -> DataFrame:
    """One row per non-empty data line. source_line is the line number a text
    editor shows (1 = first line), so a header line is line 1 when present."""
    exploded = files.select(
        "source_file", "landed_at",
        F.posexplode(F.split("file_text", LINE_BREAK)).alias("line_index", "raw_line"))
    first_line_is_header = (F.col("line_index") == 0) & \
        F.col("raw_line").startswith(settings.HEADER_PREFIX)
    return (exploded
            .where((F.col("raw_line") != "") & ~first_line_is_header)
            .withColumn("source_line", (F.col("line_index") + 1).cast("int"))
            .drop("line_index"))


def parse_event_time(text: Column) -> Column:
    trimmed = F.trim(text)
    from_epoch_millis = F.when(trimmed.rlike(settings.EPOCH_MILLIS_PATTERN),
                               F.timestamp_millis(trimmed.cast("long")))
    return F.coalesce(F.try_to_timestamp(trimmed, F.lit(TIME_LAYOUT_PLAIN)),
                      F.try_to_timestamp(trimmed, F.lit(TIME_LAYOUT_ISO)),
                      F.try_to_timestamp(trimmed, F.lit(TIME_LAYOUT_REPORT_EXPORT)),
                      from_epoch_millis)


def lookup(mapping: dict, key: Column) -> Column:
    """Map a raw spelling to its canonical name; null when unknown."""
    pairs = [F.lit(item) for pair in mapping.items() for item in pair]
    return F.element_at(F.create_map(*pairs), key)


def blank_to_null(column_name: str) -> Column:
    """A blank field means "not given": store it as null."""
    return F.nullif(F.trim(column_name), F.lit(""))


def price_text_repaired(raw_price: Column) -> Column:
    """'GHS 240.00' and '1,240.00' are read safely; anything else is not."""
    without_prefix = F.regexp_replace(F.trim(raw_price), settings.CEDI_PREFIX_PATTERN, "")
    return F.regexp_replace(without_prefix, settings.THOUSANDS_SEPARATOR, "")


def id_if_valid(column_name: str, pattern: str) -> Column:
    """The id when it fits the storefront's format; null when blank or not."""
    trimmed = F.trim(column_name)
    return F.when(trimmed.rlike(pattern), trimmed)


def id_is_invalid(column_name: str, pattern: str) -> Column:
    """Given (not blank) but not in the storefront's format."""
    trimmed = F.trim(column_name)
    return (F.coalesce(trimmed, F.lit("")) != "") & ~F.coalesce(trimmed.rlike(pattern), F.lit(False))


def classify_lines(lines: DataFrame, catalogue: dict) -> DataFrame:
    """Parse, type, validate and normalise every data line. A line either gets
    a quarantine_reason or passes as a candidate event.

    catalogue maps product_id -> category (live.product_catalogue). For a known
    product the catalogue decides the category, because an oddly written
    category is often another category altogether (data_findings F-06)."""
    parsed = (lines
              .withColumn("field_count", field_count(F.col("raw_line")))
              .withColumn("fields", F.from_csv("raw_line", PARSE_SCHEMA))
              .select("*", "fields.*")
              .drop("fields"))

    event_time = parse_event_time(F.col("event_time"))
    event_type = lookup(settings.EVENT_TYPE_SPELLINGS, F.lower(F.trim("event_type")))
    category_from_text = lookup(settings.CATEGORY_SPELLINGS, F.lower(F.trim("category")))
    product_number = F.trim("product_id").try_cast("int")
    category_from_catalogue = lookup(catalogue, product_number)
    category = F.coalesce(category_from_catalogue, category_from_text)
    quantity = F.trim("quantity").try_cast("int")
    currency = F.trim("currency")
    seconds_late = F.col("landed_at").cast("long") - event_time.cast("long")

    raw_price = F.trim("unit_price")
    repaired_price_text = price_text_repaired(F.col("unit_price"))
    price_is_plain = raw_price.rlike(settings.PLAIN_PRICE_PATTERN)
    price_is_repairable = ~price_is_plain & repaired_price_text.rlike(settings.PLAIN_PRICE_PATTERN)
    # Read to whole pesewas/cents first, then convert: the poller does the same.
    price_number = F.when(price_is_plain, raw_price) \
        .when(price_is_repairable, repaired_price_text).try_cast("decimal(14,2)")
    quoted_in_pesewas = currency == settings.CURRENCY_PESEWAS
    price_ghs = F.when(quoted_in_pesewas, price_number / settings.PESEWAS_PER_CEDI) \
        .otherwise(price_number)
    price_in_range = price_ghs.between(settings.MIN_UNIT_PRICE_GHS,
                                       settings.MAX_UNIT_PRICE_GHS)

    product_in_catalogue = category_from_catalogue.isNotNull()

    quarantine_reason = (
        F.when(F.col("field_count") > MAX_FIELD_COUNT, "too_many_fields")
        .when(F.col("field_count") < REQUIRED_FIELD_COUNT, "truncated_row")
        .when(~F.coalesce(F.trim("event_id").rlike(settings.EVENT_ID_PATTERN), F.lit(False)),
              "bad_event_id")
        .when(event_time.isNull(), "unreadable_event_time")
        .when(event_type.isNull(), "unknown_event_type")
        .when(category.isNull(), "unknown_category")
        .when(quantity.isNull() | ~quantity.between(settings.MIN_QUANTITY, settings.MAX_QUANTITY),
              "quantity_out_of_range")
        .when(~currency.isin(settings.CURRENCY_CEDIS, settings.CURRENCY_PESEWAS)
              | currency.isNull(), "unknown_currency")
        .when(seconds_late < -settings.MAX_SECONDS_AHEAD_OF_LANDING, "event_time_in_future")
        .when(seconds_late > settings.MAX_SECONDS_LATE, "event_too_late"))

    product_issue = (F.when(F.coalesce(F.trim("product_id"), F.lit("")) == "", "missing")
                     .when(product_number.isNull() | ~product_in_catalogue, "not_in_catalogue"))
    price_issue = (F.when(price_number.isNull(), "unreadable")
                   .when(~price_in_range, "out_of_range")
                   .when(quoted_in_pesewas, "quoted_in_pesewas")
                   .when(price_is_repairable, "text_repaired"))
    city_raw = F.trim("city")
    city = F.trim(F.split(city_raw, settings.CITY_REGION_SEPARATOR).getItem(0))
    device = F.lower(F.trim("device"))

    repairs = F.concat_ws(",", F.array_compact(F.array(
        F.when(F.trim("event_type") != event_type, F.lit("event_type_spelling")),
        F.when(category_from_catalogue.isNotNull()
               & (category_from_text.isNull() | (category_from_text != category_from_catalogue)),
               F.lit("category_from_catalogue")),
        F.when((F.col("category") != category) & (category_from_text == category),
               F.lit("category_spelling")),
        F.when(~F.trim("event_time").rlike(settings.DATE_FIRST_LAYOUT_PATTERN),
               F.lit("event_time_layout")),
        F.when(city_raw.contains(settings.CITY_REGION_SEPARATOR), F.lit("city_suffix_removed")),
        F.when(id_is_invalid("session_id", settings.SESSION_ID_PATTERN), F.lit("session_id_dropped")),
        F.when(id_is_invalid("customer_id", settings.CUSTOMER_ID_PATTERN), F.lit("customer_id_dropped")),
        F.when(device.isNotNull() & ~device.isin(*settings.KNOWN_DEVICES), F.lit("device_unknown")))))

    feed_fields = [F.coalesce(F.col(name), F.lit("")) for name in settings.FEED_COLUMNS]
    fingerprint = F.sha2(F.concat_ws(UNIT_SEPARATOR, *feed_fields), FINGERPRINT_BITS)
    # The same, without the event_id: equal for two rows that are copies of
    # each other under different ids.
    content_fingerprint = F.sha2(F.concat_ws(UNIT_SEPARATOR, *feed_fields[1:]), FINGERPRINT_BITS)

    return parsed.select(
        "source_file", "source_line", "landed_at", "raw_line",
        quarantine_reason.alias("quarantine_reason"),
        F.trim("event_id").alias("event_id"),
        event_time.alias("event_time"),
        id_if_valid("session_id", settings.SESSION_ID_PATTERN).alias("session_id"),
        id_if_valid("customer_id", settings.CUSTOMER_ID_PATTERN).alias("customer_id"),
        F.when(product_issue.isNull() | (product_issue == "not_in_catalogue"),
               product_number).alias("product_id"),
        product_issue.alias("product_issue"),
        category.alias("category"),
        event_type.alias("event_type"),
        quantity.alias("quantity"),
        F.when(price_issue.isNull() | price_issue.isin("quoted_in_pesewas", "text_repaired"),
               price_ghs).cast("decimal(12,2)").alias("unit_price_ghs"),
        price_issue.alias("price_issue"),
        F.nullif(device, F.lit("")).alias("device"),
        F.nullif(city, F.lit("")).alias("city"),
        blank_to_null("ab_variant").alias("ab_variant"),
        (seconds_late > settings.LATE_AFTER_SECONDS).alias("is_late"),
        F.nullif(repairs, F.lit("")).alias("repairs"),
        fingerprint.alias("row_fingerprint"),
        content_fingerprint.alias("content_fingerprint"))
