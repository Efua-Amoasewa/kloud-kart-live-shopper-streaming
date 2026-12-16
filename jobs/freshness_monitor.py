"""
freshness_monitor.py -- email the on-call engineer when the live numbers go stale.

"Stale" means: a file has landed in the folder and its rows are still not
queryable after FRESHNESS_LIMIT_SECONDS (30 s). Every FRESHNESS_CHECK_SECONDS
(10 s) the monitor lists the landing folder, asks the database which files
are already committed, and measures the age of the oldest file still waiting.

It runs in its own container, so it keeps watching when the streaming job
has died, hung or been paused: those are exactly the cases it is for.

    docker compose --profile alerts up -d
    docker compose run -d --no-deps --name kk_monitor spark \
        python3 /opt/kloudkart/jobs/freshness_monitor.py

Alert behaviour (defended in runbook.md):
  * FIRING: one email when the oldest waiting file passes 30 s;
  * reminder: one email every 15 minutes while it stays stale;
  * CLEARED: one email after 3 healthy checks in a row.
A feed that stops sending is not this alert's business: no file waiting
means nothing is stale. Feed silence is listed as a follow-up in runbook.md.
"""

import argparse
import datetime as dt
import glob
import os
import smtplib
import time
from email.message import EmailMessage

import postgres_sink
import runlog
import settings

# Only files landed recently can be waiting; older ones were checked before.
# An hour covers any backlog worth alerting on and keeps the query small.
LOOKBACK = dt.timedelta(hours=1)

COMMITTED_FILES_SINCE = """
SELECT file_name FROM live.ingested_files WHERE landed_at >= %(since)s;
"""
LAST_COMMIT = """
SELECT max(committed_at) FROM live.stream_batches;
"""


def recent_landed_files(landing_dir: str, since: dt.datetime) -> dict:
    landed = {}
    for path in glob.glob(os.path.join(landing_dir, settings.LANDING_FILE_GLOB)):
        modified_at = dt.datetime.fromtimestamp(os.path.getmtime(path), dt.timezone.utc)
        if modified_at >= since:
            landed[os.path.basename(path)] = modified_at
    return landed


def measure_staleness(connection, now: dt.datetime) -> dict:
    """Age of the oldest landed file whose rows are not yet queryable."""
    since = now - LOOKBACK
    landed = recent_landed_files(settings.LANDING_DIR, since)
    with connection.cursor() as cursor:
        cursor.execute(COMMITTED_FILES_SINCE, {"since": since})
        committed = {row[0] for row in cursor.fetchall()}
        cursor.execute(LAST_COMMIT)
        (last_commit,) = cursor.fetchone()
    connection.commit()
    waiting = {name: landed_at for name, landed_at in landed.items() if name not in committed}
    oldest_name = min(waiting, key=waiting.get) if waiting else None
    oldest_age = (now - waiting[oldest_name]).total_seconds() if oldest_name else 0.0
    return {"files_waiting": len(waiting), "oldest_waiting_file": oldest_name,
            "oldest_waiting_seconds": round(oldest_age, 1), "last_commit": last_commit}


def send_mail(subject: str, body: str, to: str) -> None:
    message = EmailMessage()
    message["From"] = settings.ALERT_FROM
    message["To"] = to
    message["Subject"] = subject
    message.set_content(body)
    with smtplib.SMTP(settings.ALERT_SMTP_HOST, settings.ALERT_SMTP_PORT, timeout=10) as smtp:
        smtp.send_message(message)


def alert_body(state: str, reading: dict, stale_since: dt.datetime) -> str:
    lines = [
        f"Live shopper numbers: {state}",
        "",
        f"Oldest file still waiting: {reading['oldest_waiting_file']} "
        f"({reading['oldest_waiting_seconds']} s since it landed; the bar is "
        f"{settings.FRESHNESS_LIMIT_SECONDS} s).",
        f"Files waiting: {reading['files_waiting']}.",
        f"Last batch committed at: {reading['last_commit']}.",
        f"Stale since: {stale_since}.",
        "",
        "First response (runbook.md, 'The freshness alert fired'):",
        "  1. Is the streaming job running?  docker compose exec spark pgrep -f stream_events.py",
        "  2. If not, start it (runbook step 'Start the job'); it resumes where it stopped.",
        "  3. If it is running, open the Spark UI (port 4040) and check the latest batch.",
        "The numbers already on the scoreboard stay correct; they are only behind.",
    ]
    return "\n".join(lines)


class FreshnessAlert:
    """OK -> FIRING after one stale check; FIRING -> OK after
    HEALTHY_CHECKS_TO_CLEAR healthy checks in a row; reminders while firing."""

    def __init__(self, log: runlog.RunLog):
        self.log = log
        self.firing = False
        self.stale_since = None
        self.last_mail_at = None
        self.healthy_in_a_row = 0

    def observe(self, reading: dict, now: dt.datetime) -> None:
        stale = reading["oldest_waiting_seconds"] > settings.FRESHNESS_LIMIT_SECONDS
        if stale:
            self.healthy_in_a_row = 0
            if not self.firing:
                self.firing = True
                self.stale_since = now
                self.notify("FIRING", reading, now)
            elif (self.last_mail_at is None
                  or (now - self.last_mail_at).total_seconds() >= settings.REMINDER_EVERY_SECONDS):
                self.notify("STILL STALE (reminder)", reading, now)
            return
        if self.firing:
            self.healthy_in_a_row += 1
            if self.healthy_in_a_row >= settings.HEALTHY_CHECKS_TO_CLEAR:
                self.notify("CLEARED", reading, now)
                self.firing = False
                self.stale_since = None

    def notify(self, state: str, reading: dict, now: dt.datetime) -> None:
        subject = f"[Kloud Kart live] {state}: shopper numbers more than " \
                  f"{settings.FRESHNESS_LIMIT_SECONDS} s behind"
        if state == "CLEARED":
            subject = "[Kloud Kart live] CLEARED: shopper numbers are fresh again"
        try:
            send_mail(subject, alert_body(state, reading, self.stale_since), to=settings.ALERT_TO)
        except (OSError, smtplib.SMTPException) as error:
            # Keep watching; with no mail recorded, the next stale check retries.
            self.log.write("alert_delivery_failed", state=state, error=repr(error), **reading)
            return
        self.last_mail_at = now
        self.log.write("alert_sent", state=state, **reading)


def run(quiet: bool, max_checks: int) -> None:
    log = runlog.RunLog("freshness_monitor", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"limit_seconds": settings.FRESHNESS_LIMIT_SECONDS,
                               "check_seconds": settings.FRESHNESS_CHECK_SECONDS,
                               "reminder_seconds": settings.REMINDER_EVERY_SECONDS,
                               "healthy_checks_to_clear": settings.HEALTHY_CHECKS_TO_CLEAR})
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
        alert = FreshnessAlert(log)
        checks = 0
        while max_checks == 0 or checks < max_checks:
            now = runlog.utc_now()
            with log.stage("check"):
                reading = measure_staleness(connection, now)
            log.write("reading", firing=alert.firing, **reading)
            alert.observe(reading, now)
            checks += 1
            time.sleep(settings.FRESHNESS_CHECK_SECONDS)
        log.write("run_finished", status="stopped", checks=checks)
    except KeyboardInterrupt:
        log.write("run_finished", status="interrupted")
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Alert when the live numbers go stale.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    parser.add_argument("--max-checks", type=int, default=0,
                        help="stop after this many checks (0 = run until stopped)")
    arguments = parser.parse_args()
    run(arguments.quiet, arguments.max_checks)


if __name__ == "__main__":
    main()
