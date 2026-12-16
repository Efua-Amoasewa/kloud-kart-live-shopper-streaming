"""
stream_events.py -- Kloud Kart's live shopper-event pipeline.

A Spark Structured Streaming query that watches the landing folder, picks up
each feed file once it lands, and commits its rows to PostgreSQL:
live.shopper_events, live.scoreboard_minute, live.duplicate_events,
live.quarantine, live.ingested_files and live.stream_batches.

Run inside the Spark container:
    spark-submit /opt/kloudkart/jobs/stream_events.py            # keeps running
    spark-submit /opt/kloudkart/jobs/stream_events.py --available-now
                                    # processes what has landed, then stops

Stop it cleanly by creating the stop file (runbook.md, "Stop the job"):
    docker compose exec spark touch /opt/kloudkart/checkpoints/STOP_shopper_events
Restarting it resumes from the checkpoint; see runbook.md.
"""

import argparse
import datetime as dt
import os
import time

import psycopg
from pyspark.sql import SparkSession

import job_control
import parse_events
import postgres_sink
import runlog
import settings

# Spark sets this local property on the thread that runs each micro-batch.
QUERY_ID_PROPERTY = "sql.streaming.queryId"


def build_spark() -> SparkSession:
    spark = (SparkSession.builder
             .master(settings.SPARK_MASTER)
             .appName("kloudkart-live-shopper-events")
             .config("spark.sql.shuffle.partitions", settings.SHUFFLE_PARTITIONS)
             .config("spark.sql.session.timeZone", settings.SESSION_TIME_ZONE)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def require_utc_process() -> None:
    """Spark hands timestamps to Python as naive datetimes in this process's
    local zone, and the database writer treats them as UTC. Refuse to start
    rather than store shifted times if the container is not on UTC."""
    offset_seconds = time.localtime().tm_gmtoff
    if offset_seconds != 0:
        raise RuntimeError(f"the job's process must run in UTC; its offset is {offset_seconds} s")


class BatchWriter:
    """The foreachBatch handler: classify a micro-batch's files in Spark, then
    commit them to PostgreSQL in one transaction."""

    def __init__(self, spark: SparkSession, connection: psycopg.Connection,
                 catalogue: dict, log: runlog.RunLog):
        self.spark = spark
        self.catalogue = catalogue
        self.connection = connection
        self.log = log

    def __call__(self, files_df, batch_id: int) -> None:
        started_at = runlog.utc_now()
        query_id = self.spark.sparkContext.getLocalProperty(QUERY_ID_PROPERTY)
        # Logged before any work, so after a crash the log shows what was in flight.
        self.log.write("batch_started", batch_id=batch_id, query_id=query_id)
        files_df.persist()
        try:
            with self.log.stage("classify", batch_id=batch_id):
                file_rows = [tuple(row) for row in
                             parse_events.describe_files(files_df).collect()]
                classified = parse_events.classify_lines(
                    parse_events.split_into_lines(files_df), self.catalogue).collect()
                event_rows, quarantine_rows = split_outcomes(classified)
        finally:
            files_df.unpersist()
        with self.log.stage("write_postgres", batch_id=batch_id):
            result = self.write_with_one_reconnect(query_id, batch_id, file_rows,
                                                   event_rows, quarantine_rows, started_at)
        self.log.write("batch_committed", batch_id=batch_id, query_id=query_id,
                       oldest_file_seconds_to_queryable=oldest_file_latency(file_rows, result),
                       **{key: value for key, value in result.items() if key != "committed_at"})

    def write_with_one_reconnect(self, query_id, batch_id, file_rows, event_rows,
                                 quarantine_rows, started_at) -> dict:
        """A dropped database connection is retried once on a fresh one. That is
        safe because a batch either committed fully or not at all."""
        try:
            return postgres_sink.write_batch(self.connection, query_id, batch_id, file_rows,
                                             event_rows, quarantine_rows, started_at)
        except psycopg.OperationalError as error:
            self.log.write("database_reconnect", batch_id=batch_id, error=repr(error))
            self.connection.close()
            self.connection = postgres_sink.connect()
            return postgres_sink.write_batch(self.connection, query_id, batch_id, file_rows,
                                             event_rows, quarantine_rows, started_at)


def split_outcomes(classified: list) -> tuple:
    """Candidate events go to the event stage, the rest to quarantine."""
    event_rows = []
    quarantine_rows = []
    for row in classified:
        if row["quarantine_reason"] is None:
            event_rows.append(tuple(row[column] for column in postgres_sink.STAGE_EVENT_COLUMNS))
        else:
            quarantine_rows.append((row["source_file"], row["source_line"],
                                    row["quarantine_reason"], row["event_id"] or None,
                                    row["raw_line"], row["landed_at"]))
    return event_rows, quarantine_rows


def oldest_file_latency(file_rows: list, result: dict):
    """Seconds from the earliest-landed file in the batch to the commit."""
    if result.get("skipped") or not file_rows:
        return None
    landed_column = postgres_sink.STAGE_FILE_COLUMNS.index("landed_at")
    earliest_landing = min(row[landed_column] for row in file_rows)
    earliest_landing_utc = earliest_landing.replace(tzinfo=dt.timezone.utc)
    return round((result["committed_at"] - earliest_landing_utc).total_seconds(), 3)


def wait_until_stopped(query, log: runlog.RunLog) -> None:
    """Run until the query ends by itself or someone creates the stop file.
    A stop mid-batch is safe: the batch's transaction never commits and Spark
    runs it again on restart."""
    while not query.awaitTermination(settings.STOP_FILE_CHECK_SECONDS):
        if os.path.exists(settings.STOP_FILE):
            log.write("stop_requested", stop_file=settings.STOP_FILE)
            query.stop()
            os.remove(settings.STOP_FILE)
            return


def run(available_now: bool, quiet: bool) -> None:
    log = runlog.RunLog("stream_events", settings.RUN_LOG_DIR, quiet=quiet,
                        extra={"checkpoint": settings.STREAM_CHECKPOINT,
                               "trigger": "available-now" if available_now
                               else settings.TRIGGER_INTERVAL,
                               "max_files_per_trigger": settings.MAX_FILES_PER_TRIGGER,
                               "spark_master": settings.SPARK_MASTER})
    connection = None
    spark = None
    writer = None
    try:
        with log.stage("check_time_zone"):
            require_utc_process()
        with log.stage("connect_and_apply_schema"):
            connection = postgres_sink.connect()
            postgres_sink.apply_schema(connection, job_control.schema_files())
            catalogue = postgres_sink.load_catalogue(connection)
            log.write("catalogue_loaded", products=len(catalogue))
        with log.stage("start_spark"):
            spark = build_spark()
            log.write("spark_version", version=spark.version)
        if os.path.exists(settings.STOP_FILE):
            os.remove(settings.STOP_FILE)
            log.write("stale_stop_file_removed", stop_file=settings.STOP_FILE)
        with log.stage("start_query"):
            writer = BatchWriter(spark, connection, catalogue, log)
            stream_writer = (parse_events.read_landed_files(spark, settings.LANDING_DIR)
                             .writeStream
                             .queryName(settings.STREAM_NAME)
                             .foreachBatch(writer)
                             .option("checkpointLocation", settings.STREAM_CHECKPOINT))
            if available_now:
                stream_writer = stream_writer.trigger(availableNow=True)
            else:
                stream_writer = stream_writer.trigger(processingTime=settings.TRIGGER_INTERVAL)
            query = stream_writer.start()
            log.write("query_started", query_id=str(query.id), spark_run_id=str(query.runId))
        wait_until_stopped(query, log)
        log.write("run_finished", status="stopped")
    except KeyboardInterrupt:
        log.write("run_finished", status="interrupted")
    except Exception as error:
        log.write("run_finished", status="failed", error=repr(error))
        raise
    finally:
        # The writer may hold a newer connection after a reconnect.
        open_connection = writer.connection if writer is not None else connection
        if open_connection is not None:
            open_connection.close()
        if spark is not None:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--available-now", action="store_true",
                        help="process every file that has landed, then stop")
    parser.add_argument("--quiet", action="store_true",
                        help="write the run log only, without printing each entry")
    arguments = parser.parse_args()
    run(arguments.available_now, arguments.quiet)


if __name__ == "__main__":
    main()
