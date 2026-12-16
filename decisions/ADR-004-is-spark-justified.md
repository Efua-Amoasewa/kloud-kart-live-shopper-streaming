# ADR-004: Is Spark justified at this volume? No. Kloud Kart's feed needs a small polling program, not Spark, until it grows about 30 times past the tripled flash-sale peak

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Nana asks, fairly, whether Kloud Kart has "big data". Three designs are on the table:

- a developer favours polling the folder every minute;
- someone floated Kafka;
- the brief's Spark Structured Streaming job.

To answer from measurements rather than reputation, I built the simpler
design too: `jobs/simple_poller.py`, a plain Python loop with no Spark. It
polls the folder every 5 s and commits through **the same** database
transaction (ADR-001, ADR-002). The two implementations were checked against
each other line by line: on 1,916,736 lines they agreed on every outcome,
and on all 1,858,534 stored events in every column
(`evidence/simple_poller/`). The simpler design does the same job, not an easier one.

Both were driven by the same load test (`jobs/load_test.py`), the rate
doubling every 3 minutes. Both ran in the same container: **2 CPUs and 4 GB,
Intel i7-10510U**, PostgreSQL 16 alongside. The simulator ran in its own
container with the same limits.

| Events per second asked | Spark: p95 to queryable | Poller: p95 to queryable | Spark: memory used | Poller: memory used |
|---|---|---|---|---|
| 26 (today's normal feed) | 6.5 s | 4.7 s | 1,320 MiB | 24 MiB |
| 80 (tripled) | 5.7 s | 4.9 s | 883 MiB | 24 MiB |
| 160 (tripled, with a flash sale on top) | 5.7 s | 4.9 s | 885 MiB | 24 MiB |
| 640 | 6.4 s | 5.1 s | 1,339 MiB | 27 MiB |
| 2,560 | 14.6 s | 3.6 s | 1,394 MiB | 36 MiB |
| 5,120 | **151.7 s, broke**: committed only 3,889 a second, both CPUs full (204%) | 1.6 s | 1,410 MiB | 39 MiB |
| 10,240 | not reached | **122.0 s, broke**: committed 10,042 a second, one CPU full (99.9%) | | 49 MiB |

The sources are `evidence/load_test/20261216T092045Z-load_test.json` (Spark) and
`20261216T095517Z-load_test.json` (poller). Memory is the container's peak
during each step, from the samples beside them.

The simulator reached every rate it was asked for, so both breaking points
belong to the pipelines, not the generator.

## Decision

**Spark is not justified by Kloud Kart's volume, today or at tripling.**
The right-sized design for this feed is the simple poller:

- one small Python process;
- polling every 5 s, **not every minute**;
- committing each batch in one transaction keyed on event_id.

It meets every target with lower latency, a fiftieth of the memory, and
twice Spark's ceiling on the same 2 CPUs. The Spark job is the delivered
pipeline the brief asks for, and it meets every target too. But the
measurements say the job does not need it until the sustained feed passes
about 5,000 events a second: the highest rate the poller held (it broke by 10,240).

## Alternatives considered

### Alternative A: Spark Structured Streaming (the delivered job)

- **How it would work:** As built, `jobs/stream_events.py`.
- **Why it is attractive:**
  * It spreads work across every core the machine has. The poller uses one.
  * It records what it has read in a checkpoint.
  * It reads Kafka with a one-line source change.
  * The same code runs on a cluster if Kloud Kart ever has one.
- **Why rejected as the right size:**
  * About 855 MiB of memory before it does anything, and 1.4 GB under load.
  * An 11 s start, and a 2.2 GB image.
  * A fixed per-batch overhead: at today's rate a file waits a median 4.2 s, against 2.4 s for the poller.
  * It broke at half the poller's rate on the same CPUs. At this volume Spark's machinery is the larger part of the work.

### Alternative B: The developer's poll every minute

- **How it would work:** The same loop, polling every 60 s.
- **Why it is attractive:** Even less work.
- **Why rejected:** A file landing just after a poll would wait about 60 s. That breaks the 30 s bar by design, at any volume. The poller must poll every 5-10 s. It then costs under 5% of one CPU at today's volume (mean 0.5%).

### Alternative C: Kafka

- **How it would work:** The storefront publishes to a broker; a consumer reads from it.
- **Why it is attractive:** Replays, ordering per key, many consumers, and retention for recovery.
- **Why rejected for now:**
  * The feed is a folder and Nana has no requirement to change it. The broker would be a second system to run, for a volume of 26 events a second.
  * Duplicate safety does not depend on it: the event_id rule (ADR-002) works the same on messages.
  * If a queue is ever needed, the database side stays unchanged, and so does the guarantee.

## Consequences

- **What this buys** (with the poller in production):
  * Freshness well inside 30 s: at today's rate 2.4 s median and 5.0 s worst.
  * About 25 MB of memory instead of about 1.3 GB, and a single Python file to understand.
  * Headroom of about 200 times today's feed and about 30 times the tripled flash-sale peak (5,120 events a second held).
- **What this costs:**
  * The poller uses one CPU. Past its ceiling (between 5,120 and 10,240 events a second here), it would have to be split by file name across processes. That is the point where Spark's parallelism is worth having.
  * It has no checkpoint. Its memory of done files is the database's file ledger, which it reads on every poll. At ~28,800 files a day that query grows, so processed files should be moved to an archive folder each night. That is a follow-up, not built.
- **What it costs the client if I am wrong:**
  * If the volume grew suddenly past the poller's ceiling, the numbers would fall behind and the freshness alert would fire. Nothing would be counted twice or lost (the database keys hold); it would only be late.
  * Moving to the Spark job is then a swap of the process that feeds the same tables. It exists and is tested.
- **What would make me revisit this** (the volume at which the answer flips):
  * **A sustained feed above about 5,000 events a second.** The poller's single CPU peaked at 67.5% at 5,120 and was full (99.9%) at 10,240, where it broke. That is about 190 times today's 26 and 30 times tripled-with-a-flash-sale. On this 2-CPU machine Spark is not the answer even then, since it broke earlier. On a machine with more cores Spark would scale and the poller would not.
  * That scaling is a projection from the measured per-CPU rates: Spark about 1,900 events a second per CPU, the poller about 10,000 on its one CPU. Spark on 8 CPUs would reach about 15,000. **This was not measured.**
  * Work that needs Spark's engine: joins against large reference data, sessions spanning hours, or many feeds at once.
  * Several consumers needing the same feed, which is when a queue earns its keep.

## What this survives

- **Tripled volume:** both designs hold the tripled flash-sale peak (160 a second) at p95 under 6 s, with headroom of 16 times (Spark) and 32 times (poller) before they break.
- **A whole-afternoon re-upload:** the same database transaction makes both duplicate-safe. Both reconciled every line after their load tests: Spark 1,916,736 lines, the poller 3,677,073.
- **A swap to a queue:** for the poller, a client library instead of the folder listing; for Spark, a source change. The tables, keys and guarantees stay the same.
- **The answer being wrong:** the delivered Spark job stays in the repository, tested, as the step up.
