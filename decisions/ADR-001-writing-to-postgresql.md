# ADR-001: Commit each micro-batch to PostgreSQL in one transaction, staged with COPY and merged with set-based SQL

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

PostgreSQL is Kloud Kart's analytics database and is not changing. Every
micro-batch has to land in six tables:

- `shopper_events`;
- the scoreboard;
- the duplicate log;
- the quarantine;
- the file ledger;
- the batch ledger.

Nana needs a row to be queryable within 30 seconds of its file landing. She
also needs nothing counted twice when the job is killed mid-write, and the
instructor will kill it in Drill 1.

Spark's built-in JDBC writer can only append rows. Each Spark task commits
its own share separately. It cannot express "insert unless this event is
already stored".

## Decision

The streaming job hands each micro-batch to a `foreachBatch` function. That
function copies the batch's rows into temporary staging tables with
PostgreSQL's `COPY`. It then moves them into the real tables with set-based
`INSERT ... ON CONFLICT` statements, all inside **one transaction per batch**
(`jobs/postgres_sink.py`). The connection details come only from the
environment (`PG*` variables set from `.env`).

## Alternatives considered

### Alternative A: Spark's JDBC writer, appending

- **How it would work:** `batch_df.write.jdbc(..., mode="append")` for each table.
- **Why it is attractive:** No extra code; the writer is built in.
- **Why rejected:**
  * Each task commits its share separately, so a kill mid-batch leaves part of a batch stored.
  * On restart Spark re-runs the whole batch, so the stored part is written twice.
  * Plain appends cannot say "skip this event if it is already stored", which is the whole re-upload problem (ADR-002).

### Alternative B: JDBC writer into a staging table, then a merge statement

- **How it would work:** Append the batch to a permanent staging table, then run one SQL merge from staging into the real tables.
- **Why it is attractive:** Keeps the data path inside Spark's writer.
- **Why rejected:**
  * It needs two commits per batch (the append, then the merge).
  * It leaves a permanent staging table that someone has to clean, and whose leftovers after a crash must be told apart from the next batch's.
  * The temporary tables used here vanish with the transaction (`ON COMMIT DROP`), so a crash leaves nothing behind.

### Alternative C: Insert row by row

- **How it would work:** One `INSERT ... ON CONFLICT` per event from the driver.
- **Why it is attractive:** The simplest code to read.
- **Why rejected:** One round trip per row. A 35,000-row backlog batch would take thousands of round trips. `COPY` plus one set-based statement per table commits that batch in 1.2-1.5 s (below).

### Alternative D: Let database triggers maintain the scoreboard

- **How it would work:** A trigger on `shopper_events` adds to the scoreboard for each inserted row.
- **Why it is attractive:** The scoreboard could never drift from the events, whoever inserts them.
- **Why rejected:**
  * Row-level triggers fire once per row, so they cost the per-row work of Alternative C.
  * They hide logic where the next engineer will not look.
  * The chosen statement gets the same guarantee in plain sight: the scoreboard grows only by the rows that `INSERT ... RETURNING` reports as inserted (ADR-002).

## Consequences

- **What this buys:**
  * A batch is all or nothing. In the pause rehearsal and the Drill 1 kill rehearsal, nothing half-written was ever visible: the killed batch re-ran and found 0 of its events already stored.
  * Writes are cheap. Measured on 2 CPUs / 4 GB (`evidence/run_logs/20261216T084817Z-stream_events.jsonl`): the database step of a normal batch took a median of 0.021 s (292 batches, slowest 0.119 s).
  * Rebuilding from 798 landed files ran in batches of 15,639 to 35,074 lines. Their database step took 0.47-1.49 s (`20261216T091615Z` and `20261216T091850Z` logs). The time a file waits goes on the trigger and on Spark's own work, not on PostgreSQL (`latency_report.md`).
- **What this costs:**
  * The classified rows are collected to the Spark driver before `COPY`. A batch must fit in the driver's 2 GB. The largest batch, 200 files or 35,074 lines, is far below that, and `maxFilesPerTrigger` caps it.
  * It is hand-written SQL, so table changes mean changing `postgres_sink.py` and `jobs/sql/` together.
- **What it costs the client if I am wrong:**
  * If one transaction per batch became too slow at a much higher volume, freshness would slip. The load test (`latency_report.md`) shows where that starts.
  * Correctness would not suffer: a slow commit is late, never double.
- **What would make me revisit this:**
  * The database step passing a third of the 30 s budget in the load test.
  * A batch large enough to strain the driver's memory.
  * Kloud Kart moving to a warehouse with a native streaming insert.

## What this survives

- **Tripled volume and a flash sale on top (about 160 events/s):** the load test held it with a median of 3.5 s to queryable (`latency_report.md`).
- **The job killed mid-batch:** the batch's transaction is rolled back by PostgreSQL when the connection drops, and Spark re-runs the batch.
- **A lost database connection:** the job reconnects once and retries the batch, which is safe because the batch either committed fully or not at all.
- **A swap of the folder for a queue:** only the source changes. This write path stays the same.
