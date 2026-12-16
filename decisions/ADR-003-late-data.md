# ADR-003: Count every event in the minute it happened, accept it up to 48 hours late, and say how settled each figure is

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Events reach the folder later than they happened, and by very different
amounts. Measured on the official normal 20-minute run (31,449 rows with a
readable time; `evidence/diagnosis/20261216T105005Z-feed_profile.json`):

| Late by (landing minus event time) | Rows | Arrived by then |
|---|---|---|
| 0-30 s | 30,000 | 95.39% |
| 30 s-2 min | 351 | 96.51% |
| 2-30 min | 967 | 99.58% |
| 30 min-2 h | 0 | 99.58% |
| 2-30 h | 128 | 99.99% |
| just over 30 h (the longest: 30.0 h) | 3 | 100.00% |

Two uses pull in different directions:

- **Nana's live scoreboard** must move within seconds during a promotion.
- **A day's purchases must match Finance exactly.** An event that is 30 hours late still belongs to yesterday.

## Decision

1. Every event counts in the **minute it happened** (event time, UTC, which is Ghana's time all year), however late it arrives. A late event adds to its own past minute on the scoreboard.
2. Events are accepted up to **48 hours** late. Later than that, or more than 5 minutes **ahead** of landing (a broken clock), the line is quarantined with its reason and kept, not dropped.
3. An event landing **more than 2 minutes** after it happened is marked late. The scoreboard counts late events per minute (`late_events`), so a reader can see a minute was revised.
4. **Settling times**, stated with every figure:
   - a minute on the scoreboard is about 96.5% complete when it first appears;
   - it is 99.6% complete after 30 minutes;
   - a day's figure is final 48 hours after the day ends.

   Finance compares days that are at least 48 hours old.

There is no Spark watermark, because nothing is held in Spark's memory to be released. Every count lives in the database (ADR-002).

## Alternatives considered

### Alternative A: A Spark windowed aggregation with a watermark (say 30 minutes)

- **How it would work:** Spark keeps per-minute counts in its state and finalises each minute 30 minutes after it closes. Later events are dropped from the counts.
- **Why it is attractive:** The textbook pattern, and each minute is final at a known time.
- **Why rejected:**
  * The 131 events that arrived 2-30 hours late (0.42%) would never be counted, so daily purchases would fall short of Finance's every day.
  * Its counts also live in the checkpoint, so Drill 2's change would lose them (ADR-002).

### Alternative B: Count by arrival time instead of event time

- **How it would work:** An event counts in the minute its file landed.
- **Why it is attractive:** Every minute is final as soon as it passes; there are no revisions.
- **Why rejected:** A purchase made yesterday afternoon would show up in this morning's flash-sale window. Nana would credit the promotion with sales it did not make. The daily Finance figure would mix two days.

### Alternative C: A shorter acceptance window, such as 2 hours

- **How it would work:** Quarantine anything more than 2 hours late.
- **Why it is attractive:** Days settle quickly.
- **Why rejected:** 0.42% of all events, purchases included, are 2-30 hours late. They are genuine, so turning them away would make every day's purchases fall short of Finance's.

### Alternative D: No limit at all

- **How it would work:** Accept any readable time, however old.
- **Why it is attractive:** Nothing genuine is ever refused.
- **Why rejected:** A device with a wrong clock could write into last month, long after Finance closed it. 48 hours covers the latest lateness measured (30.0 h) with 18 hours to spare. Anything older lands in quarantine, where it can be checked and re-admitted.

## Consequences

- **What this buys:**
  * Daily purchases can match Finance exactly once a day is 48 hours old.
  * The scoreboard shows the right minute for every event.
  * Nothing is thrown away: the too-late and too-early lines are in `live.quarantine` with their reasons.
- **What this costs:**
  * Recent minutes look about 3.5% low until their late events arrive, and the scoreboard keeps changing in the past. An analyst comparing a minute at 10:05 and at 10:40 sees different numbers. `late_events` and `updated_at` show why.
  * A day's purchases are only final after 48 hours.
- **What it costs the client if I am wrong:**
  * If genuine events can arrive more than 48 hours late, they are quarantined and that day reads short.
  * The quarantine count by reason (`event_too_late`) shows it, and the fix is to re-admit them and lengthen the window.
- **What would make me revisit this:**
  * Any `event_too_late` rows on the real feed.
  * The 2-minute "late" mark flagging more than 5% of events.
  * Finance needing a day final sooner than 48 hours.

## What this survives

- **Files arriving later than their events suggest:** the case this ADR is about. Measured lateness up to 30.0 hours is counted in the right minute.
- **A re-upload:** lateness never causes a double count; the event_id rule does the de-duplication (ADR-002).
- **A flash sale:** late events behave the same at double traffic. The share of late rows is a property of the storefront, not the volume.
- **Tripled volume:** the rule has no state to grow. Each late event is one more `UPDATE` to a past minute's row.
