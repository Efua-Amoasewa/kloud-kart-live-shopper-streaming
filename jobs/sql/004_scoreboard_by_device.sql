-- 004_scoreboard_by_device.sql -- the scoreboard per category AND device, per minute.
--
-- The change shipped in the Drill 2 rehearsal (runbook.md, "Drill 2";
-- evidence/drill2_rehearsal/): Nana asks to see mobile against desktop
-- during a promotion. It changes the scoreboard's shape (a new grouping),
-- so it is a new table beside the old one, never an edit of it.
--
-- Its history is not replayed from the files: it is filled once from
-- live.shopper_events, which holds every field of every counted event
-- (jobs/rebuild_scoreboard.py), while the job is stopped. From then on the
-- job adds only the rows it actually inserts, in the same transaction as
-- the per-category scoreboard (jobs/postgres_sink.py).

CREATE TABLE IF NOT EXISTS live.scoreboard_device_minute (
    category          text          NOT NULL,
    device            text          NOT NULL,
    minute_start      timestamptz   NOT NULL,
    views             bigint        NOT NULL DEFAULT 0,
    cart_adds         bigint        NOT NULL DEFAULT 0,
    purchases         bigint        NOT NULL DEFAULT 0,
    late_events       bigint        NOT NULL DEFAULT 0,
    updated_at        timestamptz   NOT NULL,
    PRIMARY KEY (category, device, minute_start)
);

-- The last two hours by device, with purchases per 100 cart adds.
CREATE OR REPLACE VIEW live.scoreboard_device_last_two_hours AS
SELECT category,
       device,
       minute_start,
       views,
       cart_adds,
       purchases,
       round(100.0 * purchases / nullif(cart_adds, 0), 1) AS purchases_per_100_cart_adds,
       late_events,
       updated_at
FROM live.scoreboard_device_minute
WHERE minute_start >= now() - interval '2 hours';
