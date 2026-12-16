"""
conversion_watch.py -- tell Nana's team, while a promotion is still running,
when shoppers keep adding to cart but stop buying.

The improvement beyond the brief (improvement.md). Last month's phone
accessories flash sale is the case: carts filled, checkouts did not follow,
and nobody saw it until the next morning's report.

Every minute it compares, per category, purchases per 100 cart adds in the
last 15 minutes with the 2 hours before. When the recent rate falls to half
the baseline or below (with at least 100 recent cart adds, so a quiet
category cannot trip it), it emails the promotions team once, reminds at
most once an hour, and says when the rate has recovered.

It reads only the scoreboard, so it inherits its guarantees: nothing counted
twice, late events in their own minute (ADR-002, ADR-003).

    docker compose run -d --no-deps --name kk_conversion spark \
        python3 /opt/kloudkart/jobs/conversion_watch.py --quiet
"""

import argparse
import smtplib
import time

import freshness_monitor
import postgres_sink
import runlog
import settings

PERCENT = 100

RATES_BY_CATEGORY = """
SELECT category,
       sum(cart_adds) FILTER (WHERE minute_start >= now() - make_interval(mins => %(recent)s))
           AS recent_cart_adds,
       sum(purchases) FILTER (WHERE minute_start >= now() - make_interval(mins => %(recent)s))
           AS recent_purchases,
       sum(cart_adds) FILTER (WHERE minute_start <  now() - make_interval(mins => %(recent)s))
           AS baseline_cart_adds,
       sum(purchases) FILTER (WHERE minute_start <  now() - make_interval(mins => %(recent)s))
           AS baseline_purchases
FROM live.scoreboard_minute
WHERE minute_start >= now() - make_interval(mins => %(recent)s + %(baseline)s)
GROUP BY category
ORDER BY category;
"""


def per_hundred(purchases, cart_adds):
    if not cart_adds:
        return None
    return round(PERCENT * float(purchases or 0) / float(cart_adds), 1)


def assess(row: tuple) -> dict:
    """Judge one category: enough data to judge, dropped, or recovered."""
    category, recent_carts, recent_buys, baseline_carts, baseline_buys = row
    recent_cart_adds = int(recent_carts or 0)
    baseline_cart_adds = int(baseline_carts or 0)
    recent_rate = per_hundred(recent_buys, recent_cart_adds)
    baseline_rate = per_hundred(baseline_buys, baseline_cart_adds)
    enough_data = (recent_cart_adds >= settings.CONVERSION_MIN_RECENT_CART_ADDS
                   and baseline_cart_adds >= settings.CONVERSION_MIN_BASELINE_CART_ADDS
                   and recent_rate is not None and baseline_rate is not None)
    dropped = enough_data and recent_rate <= settings.CONVERSION_DROP_SHARE * baseline_rate
    recovered = enough_data and recent_rate >= settings.CONVERSION_RECOVER_SHARE * baseline_rate
    return {"category": category, "recent_cart_adds": recent_cart_adds,
            "recent_purchases": int(recent_buys or 0),
            "baseline_cart_adds": baseline_cart_adds,
            "recent_per_100_cart_adds": recent_rate,
            "baseline_per_100_cart_adds": baseline_rate,
            "enough_data": enough_data, "dropped": dropped, "recovered": recovered}


def message(state: str, reading: dict) -> tuple:
    category = reading["category"]
    if state == "RECOVERED":
        subject = f"[Kloud Kart promotions] RECOVERED: {category} purchases per cart are back"
    else:
        subject = f"[Kloud Kart promotions] {state}: {category} carts are not turning into purchases"
    body = "\n".join([
        f"{reading['category']}, last {settings.CONVERSION_RECENT_MINUTES} minutes:",
        f"  {reading['recent_cart_adds']} cart adds, {reading['recent_purchases']} purchases",
        f"  = {reading['recent_per_100_cart_adds']} purchases per 100 cart adds",
        f"Previous {settings.CONVERSION_BASELINE_MINUTES} minutes: "
        f"{reading['baseline_per_100_cart_adds']} per 100 cart adds.",
        "",
        "What it can mean: the discount is not enough, the price shown at checkout",
        "differs from the promotion, or checkout itself is failing. Check checkout",
        "first (a failure there looks exactly like this), then the offer.",
        "",
        "Live figures: live.scoreboard_last_two_hours, filtered on this category.",
    ])
    return subject, body


class ConversionWatch:
    """Per category: quiet -> DROP when the rate falls to half the baseline;
    DROP -> RECOVERED only when it is back above three quarters with enough
    cart adds. Between the two, or without enough data, nothing changes, so a
    rate hovering near the line, or a category gone quiet, sends nothing."""

    def __init__(self, log: runlog.RunLog):
        self.log = log
        self.flagged_since = {}
        self.last_mail_at = {}

    def reminder_due(self, category: str, now) -> bool:
        last_mail = self.last_mail_at.get(category)
        if last_mail is None:
            return True  # the first email failed to send: try again
        return (now - last_mail).total_seconds() >= settings.CONVERSION_REMINDER_SECONDS

    def observe(self, reading: dict, now) -> None:
        category = reading["category"]
        if reading["dropped"]:
            if category not in self.flagged_since:
                self.flagged_since[category] = now
                self.last_mail_at.pop(category, None)
                self.notify("DROP", reading, now)
            elif self.reminder_due(category, now):
                self.notify("STILL LOW (reminder)", reading, now)
        elif category in self.flagged_since and reading["recovered"]:
            del self.flagged_since[category]
            self.notify("RECOVERED", reading, now)

    def notify(self, state: str, reading: dict, now) -> None:
        subject, body = message(state, reading)
        try:
            freshness_monitor.send_mail(subject, body, to=settings.CONVERSION_ALERT_TO)
        except (OSError, smtplib.SMTPException) as error:
            self.log.write("alert_delivery_failed", state=state, error=repr(error), **reading)
            return
        self.last_mail_at[reading["category"]] = now
        self.log.write("alert_sent", state=state, **reading)


def run(quiet: bool, max_checks: int) -> None:
    log = runlog.RunLog("conversion_watch", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"recent_minutes": settings.CONVERSION_RECENT_MINUTES,
                               "baseline_minutes": settings.CONVERSION_BASELINE_MINUTES,
                               "min_recent_cart_adds": settings.CONVERSION_MIN_RECENT_CART_ADDS,
                               "min_baseline_cart_adds": settings.CONVERSION_MIN_BASELINE_CART_ADDS,
                               "drop_share": settings.CONVERSION_DROP_SHARE,
                               "recover_share": settings.CONVERSION_RECOVER_SHARE})
    connection = None
    windows = {"recent": settings.CONVERSION_RECENT_MINUTES,
               "baseline": settings.CONVERSION_BASELINE_MINUTES}
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
        watch = ConversionWatch(log)
        checks = 0
        while max_checks == 0 or checks < max_checks:
            now = runlog.utc_now()
            # Logs nothing on success: this runs every minute.
            with log.errors_named("check"):
                with connection.cursor() as cursor:
                    cursor.execute(RATES_BY_CATEGORY, windows)
                    rows = cursor.fetchall()
                connection.commit()
                readings = [assess(row) for row in rows]
                log.write("reading", categories=readings)
                for reading in readings:
                    watch.observe(reading, now)
            checks += 1
            time.sleep(settings.CONVERSION_CHECK_SECONDS)
        log.write("run_finished", status="stopped", checks=checks)
    except KeyboardInterrupt:
        log.write("run_finished", status="interrupted")
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise
    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Alert when carts stop turning into purchases.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    parser.add_argument("--max-checks", type=int, default=0,
                        help="stop after this many checks (0 = run until stopped)")
    arguments = parser.parse_args()
    run(arguments.quiet, arguments.max_checks)


if __name__ == "__main__":
    main()
