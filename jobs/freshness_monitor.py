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
means nothing is stale. A database the monitor cannot reach is: freshness
cannot be confirmed, so it alerts (and keeps retrying the connection). Feed silence is listed as a follow-up in runbook.md.
"""

import argparse
import datetime as dt
import os
import smtplib
import time
from email.message import EmailMessage

import psycopg

import job_control
import postgres_sink
import runlog
import settings

# Every landed file is compared, however old: a file that has waited an
# hour is the most important one to report, never one to forget.
FILES_NOT_COMMITTED = """
SELECT landed.file_name
FROM unnest(%(names)s::text[]) AS landed(file_name)
WHERE NOT EXISTS (SELECT 1 FROM live.ingested_files AS files
                  WHERE files.file_name = landed.file_name);
"""
LAST_COMMIT = """
SELECT max(committed_at) FROM live.stream_batches;
"""


def landed_files(landing_dir: str) -> dict:
    """File name -> landing time, for every finished file in the folder."""
    landed = {}
    for path in job_control.landed_file_paths(landing_dir):
        landed[os.path.basename(path)] = dt.datetime.fromtimestamp(os.path.getmtime(path),
                                                                   dt.timezone.utc)
    return landed


def measure_staleness(connection, now: dt.datetime) -> dict:
    """Age of the oldest landed file whose rows are not yet queryable."""
    landed = landed_files(settings.LANDING_DIR)
    with connection.cursor() as cursor:
        cursor.execute(FILES_NOT_COMMITTED, {"names": list(landed)})
        waiting_names = [row[0] for row in cursor.fetchall()]
        cursor.execute(LAST_COMMIT)
        (last_commit,) = cursor.fetchone()
    connection.commit()
    oldest_name = min(waiting_names, key=landed.get) if waiting_names else None
    oldest_age = 0.0
    if oldest_name is not None:
        oldest_age = (now - landed[oldest_name]).total_seconds()
    return {"database_reachable": True, "files_waiting": len(waiting_names),
            "oldest_waiting_file": oldest_name, "oldest_waiting_seconds": round(oldest_age, 1),
            "last_commit": last_commit}


def unreachable_reading(error: Exception) -> dict:
    """When the database cannot be asked, freshness cannot be confirmed: that
    is itself worth an alert, because nobody can see new numbers either."""
    return {"database_reachable": False, "files_waiting": None, "oldest_waiting_file": None,
            "oldest_waiting_seconds": None, "last_commit": None, "database_error": repr(error)}


def send_mail(subject: str, body: str, to: str) -> None:
    message = EmailMessage()
    message["From"] = settings.ALERT_FROM
    message["To"] = to
    message["Subject"] = subject
    message.set_content(body)
    with smtplib.SMTP(settings.ALERT_SMTP_HOST, settings.ALERT_SMTP_PORT,
                      timeout=settings.SMTP_TIMEOUT_SECONDS) as smtp:
        smtp.send_message(message)


def alert_body(state: str, reading: dict, stale_since: dt.datetime) -> str:
    lines = [
        f"Live shopper numbers: {state}",
        "",
        f"Database reachable from the monitor: {'yes' if reading['database_reachable'] else 'NO'}.",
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
        stale = (not reading["database_reachable"]
                 or reading["oldest_waiting_seconds"] > settings.FRESHNESS_LIMIT_SECONDS)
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
    connection = None
    try:
        with log.stage("connect"):
            connection = postgres_sink.connect()
        alert = FreshnessAlert(log)
        checks = 0
        while max_checks == 0 or checks < max_checks:
            now = runlog.utc_now()
            # Logs nothing on success: this runs every 10 s.
            with log.errors_named("check"):
                try:
                    if connection is None:
                        connection = postgres_sink.connect()
                    reading = measure_staleness(connection, now)
                except psycopg.OperationalError as error:
                    log.write("database_unreachable", error=repr(error))
                    if connection is not None:
                        connection.close()
                    connection = None
                    reading = unreachable_reading(error)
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
    finally:
        if connection is not None:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Alert when the live numbers go stale.")
    parser.add_argument("--quiet", action="store_true", help="write the run log only")
    parser.add_argument("--max-checks", type=int, default=0,
                        help="stop after this many checks (0 = run until stopped)")
    arguments = parser.parse_args()
    run(arguments.quiet, arguments.max_checks)


if __name__ == "__main__":
    main()
