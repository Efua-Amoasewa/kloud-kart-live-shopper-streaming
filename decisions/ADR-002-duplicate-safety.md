# ADR-002: Let the database's keys decide what has been counted, for raw events and scoreboard alike

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Double-counting scares Nana more than slowness, and the feed repeats itself
in four ways (`data_findings.md`):

- **Re-uploaded files:** last month's outage re-sent a whole afternoon under new file names.
- **Old ids on copies:** inside the feed, an old event_id is stuck onto a copy of another row.
- **Repeated rows:** the same row appears twice in one file.
- **Re-runs:** re-running the simulator re-sends every id.

On top of that, the job itself repeats work. When it is killed mid-batch
(Drill 1), Spark runs that batch again. When a checkpoint is lost or
replaced (Drill 2), Spark reads every landed file again.

Nana wants a plain yes or no, covering raw events **and** the scoreboard's counts.

## Decision

I let the database, not Spark, decide what has been counted. The three rules:

- `event_id` is the primary key of `live.shopper_events`;
- every line of every file is recorded once by `(file, line)`, in one of the events, duplicates or quarantine tables;
- the scoreboard grows only by the rows that insert actually stored, in the same transaction.

**Answer for Nana: yes, it is duplicate-safe.** A re-sent event finds its id already stored and is logged instead of counted, and nothing depends on Spark remembering anything.

## Alternatives considered

### Alternative A: De-duplicate in Spark with a watermark (`dropDuplicatesWithinWatermark`)

- **How it would work:** Spark keeps the event_ids it has seen in its state for, say, 30 minutes, and drops repeats.
- **Why it is attractive:** It is the textbook streaming answer, and the state stays small.
- **Why rejected:**
  * The re-upload Nana fears came an afternoon later. Ids older than the watermark have left Spark's state, so a re-sent afternoon would be counted again. The watermark would have to hold days of ids to be safe.
  * A lost or replaced checkpoint (Drill 2) takes the state with it, and everything would be counted again.

### Alternative B: Remember file names

- **How it would work:** Skip any file already processed, by name.
- **Why it is attractive:** Cheap; Spark's file source already does it.
- **Why rejected:** The re-upload sends the same rows under **new** file names (`evidence/replay/replay_run.log`). Repeats inside files are untouched by it as well.

### Alternative C: De-duplicate on content (a hash of the row) instead of the id

- **How it would work:** Treat two rows as the same event when every field matches.
- **Why it is attractive:** It would also catch a repeat that somehow got a new id.
- **Why rejected:** The feed's most common in-feed repeat is the opposite case: an **old** id on a **copy** of another row, so the content differs from the stored event under that id. Content hashing would store it as a new event and count that shopper action twice. The id is what the storefront says identifies an event, and in a single feed it never names two different events (`data_findings.md` F-03).

### Alternative D: Rebuild the scoreboard from the events on every batch

- **How it would work:** Recount the day's events per minute after each batch.
- **Why it is attractive:** It cannot drift.
- **Why rejected:** The work grows through the day: by evening each batch would recount hundreds of thousands of rows. Adding only the inserted rows in the same transaction gives the same guarantee for the cost of the batch. The reconciliation checks the scoreboard against a full recount anyway.

## Consequences

- **What this buys:**
  * Re-uploads, repeats and re-runs are harmless, and a lost or replaced checkpoint is safe for correctness (it only costs time).
  * The official re-upload rehearsal sent 200 files (15,981 lines) a second time. Every stored total and every scoreboard figure was unchanged (`evidence/official_run/scoreboard_before_replay.csv` and `scoreboard_after_replay.csv`).
  * A first rehearsal that morning (199 files, 15,899 lines; `evidence/replay/`) gave the same result.
  * Spark's checkpoint decides only which files to read next, never what has been counted.
  * Every repeat is still inspectable in `live.duplicate_events`, with the reason it was not counted.
  * The rule was tested by tracing every repeated line of the official run through it, and that trace found one gap.
    A re-send whose old id had first appeared on a **quarantined** line found no stored event to collide with, and was counted: one view in 31,538 lines.
    The write now treats a copy of another row under an id already seen in quarantine as a re-send (data_findings F-03), and the re-processed run reconciles.
- **What this costs:**
  * The database holds every event_id ever seen, in the primary key's index. At today's rate that is about 2.2 million rows a day (26 a second for 86,400 seconds).
  * It is an index PostgreSQL maintains on every insert. The measured cost is in ADR-001: 0.02 s for a normal batch.
- **What it costs the client if I am wrong:**
  * If the storefront ever reused an id for a **different** event, that event would not be counted. The pipeline does not drop it silently: it is recorded as `different_content` and the reconciliation reports the count.
  * In a single feed that count was 0. It was non-zero when the simulator was re-run into the same database (3,151 lines, F-11), which a reset prevents.
  * In the load tests it reported 17 lines (Spark) and 33 (the poller). All 33 sit in files that also hold a truncated row, which fits a re-send whose original was cut short: an inference, not proven line by line. The Spark run's 17 were not inspected before that test data was reset.
- **What would make me revisit this:**
  * `id_collisions_not_counted` above 0 on the real feed.
  * The index growing large enough to slow inserts (at tripled volume, about 6.7 million rows a day). That would call for monthly partitions of `shopper_events`.

## What this survives

- **The whole-afternoon re-upload:** proven by the rehearsal above.
- **Drill 1, a kill mid-batch:** the batch's transaction never commits, and the rerun inserts what was missing and nothing twice.
- **Drill 2, a new checkpoint:** re-reading every landed file inserts nothing and adds nothing to the scoreboard.
- **Files arriving later than their events suggest:** lateness changes which minute an event counts in (ADR-003), not whether it counts twice.
- **A swap to a queue:** the same rule applies to messages. A message replayed from the broker finds its event_id already stored.
