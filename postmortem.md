# Post-mortem: the streaming job died mid-batch (Drill 1, rehearsal)

- **Incident date:** 2026-12-16, 10:37:41-10:39:15 UTC
- **Written:** 2026-12-16, the same day
- **Author:** Esther Efua Acquandoh (data engineer)
- **Status:** Resolved. No data lost, nothing counted twice.
- **Measured on:** one laptop (Intel i7-10510U); the streaming job pinned to 2 CPUs and 4 GB, as in every figure below.

> This is the rehearsal of Drill 1, run on the official 20-minute feed
> before the instructor's live drill. The job was killed with `kill -9` at a
> moment the job's own log showed a batch in progress. When the live drill
> happens, this document is updated from that drill's logs in the same format.

This post-mortem is blameless. It describes what the system allowed to
happen and how it responded, not who did what.

## Summary

The streaming job was killed outright while it was working on batch 96, two
files that had just landed. For 93.5 seconds, from the kill until the
backlog was committed, new shopper events did not reach Nana's scoreboard.

The freshness alert fired 31 seconds after the kill. The job was restarted
using the runbook's start command, with its checkpoint untouched. It re-ran
batch 96 with the same two files, worked off the 30 files that had queued,
and was fresh again 93.5 seconds after the kill.

No number on the scoreboard was ever wrong; it was only behind. The
reconciliation after the run found every line of every file in exactly one
place, and the scoreboard equal to a recount.

## Timeline (UTC)

From `evidence/run_logs/20261216T102914Z-stream_events.jsonl` (before the
kill), the run log after the restart, the freshness monitor's log, and
`evidence/official_run/drill1_*`.

| Time | Event |
|---|---|
| 10:37:36.042 | Batch 95 committed (2 files, 127 lines). The last batch before the incident |
| 10:37:36.874 | `events_000161` landed |
| 10:37:39.876 | `events_000162` landed |
| 10:37:40.128 | Batch 96 started. Spark had already recorded both files as batch 96 in its checkpoint |
| **10:37:41.538** | **The job was killed** (`kill -9`), 1.4 s into batch 96, before it committed |
| 10:37:42-10:38:02 | The monitor's checks see files waiting: 2, then 6, then 9; the oldest 5.5 s, 15.6 s, 25.7 s |
| **10:38:12.701** | **Freshness alert FIRING** (oldest waiting file 35.7 s): email to the on-call inbox |
| 10:38:48.968 | Runbook "Is it healthy?" check 1 shows no job; runbook "Start the job" run, checkpoint untouched |
| 10:38:59.763 | Query resumed, with the same query id as before the kill |
| 10:39:01.768 | Batch 96 started again, with the same two files |
| 10:39:11.231 | **Batch 96 committed**: 153 lines, 152 events, 0 duplicates. Nothing of the killed attempt had been stored |
| **10:39:15.027** | Batch 97 committed the 30 files that queued during the outage. **Fresh again** |
| 10:39:43.258 | Freshness alert CLEARED, after three healthy checks |

## Detection

- **How:** the freshness monitor (`jobs/freshness_monitor.py`). It runs in
  its own container, so it kept working while the job was dead.
- **How long it took:** 31.2 s from the kill to the email. The files waiting
  were 30 s old at about 10:38:07; the next 10-second check, at 10:38:12,
  saw it and sent the alert.
- Nobody had to be watching the scoreboard to notice.

## Effect on Nana's numbers

- **Behind, never wrong.** From 10:37:41 to 10:39:15 (93.5 s), 32 files
  (2,291 lines) waited to become queryable. The longest wait was 94.35 s
  (`events_000161`), against the 30 s bar.
- **Nothing lost, nothing doubled.** Batch 96 was re-run with exactly the
  files Spark had recorded for it (`evidence/official_run/drill1_checkpoint_batch_96.txt`).
  It inserted all 152 of its events and found 0 already stored, because the
  killed attempt never committed.
- **What was in flight:** batch 96, two files (`events_000161` with 72 lines,
  `events_000162` with 81). Spark had written them into its offset log but had
  not written the batch's commit mark. The database transaction had not
  committed either. On restart Spark saw an unfinished batch 96 and ran it
  again with the same files.

## Contributing factors

1. **Nothing restarts the job automatically.** The job runs as a process
   inside the Spark container with no supervisor. Recovery waited for a
   person to read the email and run one command: 36 s here, longer at night.
2. **A cold start takes 11 s.** Spark's JVM and session start before the
   first batch can run. The re-run of batch 96 then took another 9.5 s, as
   the first batch of a fresh session.
3. **The alert fires at 30 s by design** (the freshness bar), plus up to one
   10-second check. The earliest a person can be told is about 30-40 s after
   a stop.

## What went well

- **The duplicate-safety design did exactly what it is for.** All-or-nothing
  batches and the event_id key made the re-run harmless without anyone
  checking anything by hand.
- **The alert fired once and cleared once.** It needed no tuning or silencing.
- **The runbook worked as written:** check 1, then "Start the job". No
  decision needed knowledge of the code.
- **The run log showed what was in flight.** The `batch_started` entry made
  "what was in flight" a lookup, not a guess.

## Follow-up actions

| Action | Why | Owner | Due |
|---|---|---|---|
| Run the job under a supervisor that restarts it on exit (a Docker restart policy, or a small wrapper loop) | Removes the human from the most common recovery; the outage would shrink to the 11 s start plus one batch | Esther (data engineer) | Before the trial's first flash sale |
| Send the freshness alert to a phone during promotions, not only to an inbox | 36 s to react was quick only because someone was watching the inbox | Nana's operations lead, with Esther | Before the fashion sale |
| Add a heartbeat for the monitor itself | If the monitor dies, no alert can fire (runbook, Known gaps) | Esther | Within two weeks |
| Repeat this drill against the live drill's logs and update this document | The rehearsal's timing was chosen; the real one will not be | Esther | Within a day of the live drill |
