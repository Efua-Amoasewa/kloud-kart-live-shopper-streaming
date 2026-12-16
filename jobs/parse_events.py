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

from pyspark.sql import Column, DataFrame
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
# The four timestamp layouts found in the feed (data_findings F-04).
TIME_LAYOUT_PLAIN = "yyyy-MM-dd HH:mm:ss"
TIME_LAYOUT_ISO = "yyyy-MM-dd'T'HH:mm:ssXXX"
TIME_LAYOUT_REPORT_EXPORT = "dd/MM/yyyy HH:mm"
EPOCH_MILLIS_PATTERN = "^[0-9]{13}$"
# Plain prices ("240.00") and the two text forms that can be read safely.
PLAIN_PRICE_PATTERN = "^[0-9]+(\\.[0-9]+)?$"
CEDI_PREFIX_PATTERN = "^GHS ?"
THOUSANDS_SEPARATOR = ","
# "Tema, Greater Accra": the city is the part before the first comma.
CITY_REGION_SEPARATOR = ","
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
    return F.size(F.split(text, FIELD_SEPARATOR_OUTSIDE_QUOTES, -1))


def describe_files(files: DataFrame) -> DataFrame:
    """One row per file: does it have a header, how wide is it, how many
    non-empty lines of data does it hold."""
    lines = F.array_remove(F.split("file_text", LINE_BREAK), "")
    first_line = F.element_at(lines, 1)
    has_header = F.coalesce(first_line.startswith(settings.HEADER_PREFIX), F.lit(False))
    header_columns = F.when(has_header, field_count(first_line))
    data_lines = F.size(lines) - F.when(has_header, 1).otherwise(0)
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
    from_epoch_millis = F.when(trimmed.rlike(EPOCH_MILLIS_PATTERN),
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
    without_prefix = F.regexp_replace(F.trim(raw_price), CEDI_PREFIX_PATTERN, "")
    return F.regexp_replace(without_prefix, THOUSANDS_SEPARATOR, "")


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
    price_is_plain = raw_price.rlike(PLAIN_PRICE_PATTERN)
    price_is_repairable = ~price_is_plain & repaired_price_text.rlike(PLAIN_PRICE_PATTERN)
    price_number = F.when(price_is_plain, raw_price) \
        .when(price_is_repairable, repaired_price_text).try_cast("decimal(14,2)")
    price_ghs = F.when(currency == "GHp", price_number / settings.PESEWAS_PER_CEDI) \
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
        .when(~currency.isin("GHS", "GHp") | currency.isNull(), "unknown_currency")
        .when(seconds_late < -settings.MAX_SECONDS_AHEAD_OF_LANDING, "event_time_in_future")
        .when(seconds_late > settings.MAX_SECONDS_LATE, "event_too_late"))

    product_issue = (F.when(F.coalesce(F.trim("product_id"), F.lit("")) == "", "missing")
                     .when(product_number.isNull() | ~product_in_catalogue, "not_in_catalogue"))
    price_issue = (F.when(price_number.isNull(), "unreadable")
                   .when(~price_in_range, "out_of_range")
                   .when(currency == "GHp", "quoted_in_pesewas")
                   .when(price_is_repairable, "text_repaired"))
    city_raw = F.trim("city")
    city = F.trim(F.split(city_raw, CITY_REGION_SEPARATOR).getItem(0))

    repairs = F.concat_ws(",", F.array_compact(F.array(
        F.when(F.trim("event_type") != event_type, F.lit("event_type_spelling")),
        F.when(category_from_catalogue.isNotNull()
               & (category_from_text.isNull() | (category_from_text != category_from_catalogue)),
               F.lit("category_from_catalogue")),
        F.when((F.col("category") != category) & (category_from_text == category),
               F.lit("category_spelling")),
        F.when(~F.trim("event_time").rlike("^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T]"),
               F.lit("event_time_layout")),
        F.when(city_raw.contains(CITY_REGION_SEPARATOR), F.lit("city_suffix_removed")))))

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
        blank_to_null("session_id").alias("session_id"),
        blank_to_null("customer_id").alias("customer_id"),
        F.when(product_issue.isNull() | (product_issue == "not_in_catalogue"),
               product_number).alias("product_id"),
        product_issue.alias("product_issue"),
        category.alias("category"),
        event_type.alias("event_type"),
        quantity.alias("quantity"),
        F.when(price_issue.isNull() | price_issue.isin("quoted_in_pesewas", "text_repaired"),
               price_ghs).cast("decimal(12,2)").alias("unit_price_ghs"),
        price_issue.alias("price_issue"),
        F.lower(F.trim("device")).alias("device"),
        F.nullif(city, F.lit("")).alias("city"),
        blank_to_null("ab_variant").alias("ab_variant"),
        (seconds_late > settings.LATE_AFTER_SECONDS).alias("is_late"),
        F.nullif(repairs, F.lit("")).alias("repairs"),
        fingerprint.alias("row_fingerprint"),
        content_fingerprint.alias("content_fingerprint"))
