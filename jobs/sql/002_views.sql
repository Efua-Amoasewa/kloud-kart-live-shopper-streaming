-- 002_views.sql -- what Nana's analyst queries. Views only: they hold no data
-- of their own, so they can never disagree with the tables they read.
-- CREATE OR REPLACE keeps this file safe to run again.

-- The scoreboard for the last two hours (a flash sale's window), per category
-- and minute, with how many cart adds turned into purchases. A low figure
-- during a promotion is the "adding to cart without checking out" signal.
CREATE OR REPLACE VIEW live.scoreboard_last_two_hours AS
SELECT category,
       minute_start,
       views,
       cart_adds,
       purchases,
       round(100.0 * purchases / nullif(cart_adds, 0), 1) AS purchases_per_100_cart_adds,
       late_events,
       updated_at
FROM live.scoreboard_minute
WHERE minute_start >= now() - interval '2 hours';

-- Totals per category for the current UTC day (Ghana's day: UTC all year).
CREATE OR REPLACE VIEW live.scoreboard_today AS
SELECT category,
       sum(views)     AS views,
       sum(cart_adds) AS cart_adds,
       sum(purchases) AS purchases,
       round(100.0 * sum(purchases) / nullif(sum(cart_adds), 0), 1) AS purchases_per_100_cart_adds,
       max(updated_at) AS last_updated_at
FROM live.scoreboard_minute
WHERE minute_start >= date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
GROUP BY category;

-- A day's purchases, for matching against Finance. Every purchase is counted
-- once (event_id is the key). Revenue covers only purchases whose price could
-- be read; how many could not is shown next to it, never hidden.
CREATE OR REPLACE VIEW live.purchases_per_day AS
SELECT (event_time AT TIME ZONE 'UTC')::date               AS day_utc,
       count(*)                                            AS purchases,
       sum(quantity)                                       AS units,
       sum(quantity * unit_price_ghs)                      AS revenue_ghs_where_price_known,
       count(*) FILTER (WHERE unit_price_ghs IS NULL)      AS purchases_without_readable_price
FROM live.shopper_events
WHERE event_type = 'purchase'
GROUP BY (event_time AT TIME ZONE 'UTC')::date;

-- Landed-to-queryable time per file: from the moment the file landed to the
-- moment its rows became visible to queries.
CREATE OR REPLACE VIEW live.file_freshness AS
SELECT file_name,
       landed_at,
       committed_at,
       extract(epoch FROM committed_at - landed_at) AS seconds_to_queryable,
       batch_id,
       query_id
FROM live.ingested_files;
