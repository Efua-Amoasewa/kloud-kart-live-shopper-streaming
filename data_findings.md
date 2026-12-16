# Data findings — Kloud Kart

## Summary

The storefront's live feed was diagnosed on the official 20-minute run
(cohort_1): 399 files, 31,538 data lines, about 26 events a second. Every
figure below comes from the evidence files named next to it. The raw-file
profile (`jobs/profile_feed.py`) reads the files with Python's own CSV
reader and none of the pipeline's rules, so it detects problems
independently of how they are handled.

What matters most for Nana's numbers, in order of danger to revenue:

1. **A whole afternoon re-uploaded** under new file names would double that afternoon's purchases and revenue.
2. **Prices quoted in pesewas** (1.15% of rows) would multiply this run's purchase revenue by 2.7.
3. **Events repeated inside the feed** (1.04% of lines) would be counted twice.
4. **Event types spelt eleven ways**: a report counting only "purchase" would miss 47.6% of purchases.

All four are handled, and the handling is proven: the reconciliation below
accounts for every line, and the re-upload left every total unchanged.

The feed is the same every time it runs under a cohort. This morning's
rehearsal and the official run produced the identical 399 files and 31,538
lines, and every count below is reproducible.

Sources:

- Raw profile of the live official run: `evidence/diagnosis/20261216T105005Z-feed_profile.json`
- Pipeline outcomes after the fix in F-03: `evidence/diagnosis/20261216T110815Z-pipeline_outcomes.json`
- Reconciliation after the fix: `evidence/reconciliation/20261216T110811Z-reconciliation.json`
- After the re-upload: `20261216T105437Z-reconciliation.json`

The live official run (10:29-10:49 UTC) is the one measured for freshness
and the Drill 1 rehearsal. Its profile supplies every raw-file figure,
including lateness and the feed's rate. Its 399 files were then generated
again with the same rows and re-processed after the fix in F-03. That
re-processed run supplies the pipeline counts below; the two differ by one
line, explained in F-03.

The re-processed files were generated without pauses. Their own profile
(`20261216T110812Z`) therefore shows meaningless timing (rows a second,
lateness) and is not quoted.

## Reconciliation

Official normal run, 399 files. The simulator itself reported "399 file(s),
31538 row(s) written" (`evidence/official_run/normal_run_20min.log`).

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Data lines in the 399 landed files | 31,538 | | Header lines (390 files had one) are not data |
| Quarantined: quantity 0 or negative | 175 | −175 | F-09; kept with the raw line in `live.quarantine` |
| Quarantined: event time unreadable | 89 | −89 | F-09 |
| Quarantined: row cut short (fewer than 12 fields) | 78 | −78 | F-09 |
| Not counted: identical repeat of a stored event | 227 | −227 | F-03; kept in `live.duplicate_events` |
| Not counted: an old event_id on a copy of another row | 101 | −101 | F-03 |
| **Stored shopper events** | **30,868** | **= 31,538 − 342 − 328** | 25,970 views, 4,025 cart adds, 873 purchases |
| Scoreboard total (views + cart adds + purchases) | 30,868 | 0 | Equal to a fresh recount, for every category and minute |
| Event ids stored twice | 0 | | The primary key forbids it; checked anyway |
| Different events under one id ("collisions") | 0 | | F-03 |

**After re-uploading the afternoon:**

- The simulator's `--replay` sent the last 200 files again (15,981 lines).
- 15,809 lines became `duplicate_events` and 172 were quarantined again. Stored events and every scoreboard figure did not move (`evidence/official_run/scoreboard_*_replay.csv`).
- The stored count was 31,469 both before and after: the live run's 30,869 events (before the F-03 fix) plus a 600-row test file for the conversion-watch drill (`improvement.md`), which landed before the replay and is excluded from every other figure here.

## Findings, ranked by risk

### F-01: The afternoon re-upload: the same events in new files — Severity: Critical

- **What it is:** Last month's outage re-sent an afternoon's files. The simulator reproduces it (`--replay`): the same rows, copied into files with new names and new landing times.
- **How I detected it:** The re-upload rehearsal (`evidence/official_run/replay_run.log`).
  * Every line of the 200 re-sent files carried an event_id already stored, with content identical to the stored event: 15,809 of the 15,981 lines.
  * The other 172 were the same malformed lines as the originals, quarantined again.
  * A file-name check would see 200 new files.
- **Scale:** Half of the 400 files then in the folder (the run's 399 and the 600-row test file), in one burst: 200 files.
- **Effect on the client's number:** Uncaught, every purchase, cart add and view of the afternoon is counted twice: double revenue for the afternoon, and a Finance mismatch of the same size. This is the double-counting Nana fears most.
- **What I did about it:** An event is identified by its event_id, enforced by the database's primary key. The scoreboard grows only by rows actually stored, in the same transaction (ADR-002). In the rehearsal every total stayed identical.
- **Residual risk:** None for repeats of the same event. If the storefront ever re-sent an event under a **new** id, nothing could tell it from a new event; the feed has never done so.

### F-02: Prices quoted in pesewas — Severity: Critical

- **What it is:** 364 rows (1.15%) give the price in pesewas, with the currency `GHp`, so the number is 100 times the cedi price.
- **How I detected it:**
  * The currency column holds two values, `GHS` (31,111) and `GHp` (364).
  * Every product has exactly one GHS price.
  * Comparing each GHp price with the same product's GHS price gives a ratio of exactly 100.0 for all 356 comparable rows. The other 8 could not be compared: no product id, or a product never priced in cedis.
- **Scale:** 364 rows; 359 stored events carry the conversion (`price_issue = quoted_in_pesewas`).
- **Effect on the client's number:** The purchases among those rows are worth GH₵32,616.45. Read as cedis they would be GH₵3,261,645, so the run's purchase revenue would read GH₵5,122,977.57 instead of GH₵1,893,949.02: **2.7 times the truth**.
- **What I did about it:** Divide by 100 when the currency is GHp, and flag the row (`jobs/parse_events.py`).
- **Residual risk:** The ×100 relation is proven on the 356 comparable rows. The other 8 are converted on the currency alone.

### F-03: Events repeated inside the feed — Severity: High

- **What it is:** Two kinds of repeat, both in ordinary files, not only during an outage:
  * **identical repeats:** the same row twice in a file;
  * **re-sends:** an **old** event_id stuck onto a copy of another row of the same file.
- **How I detected it:** Grouping complete rows by event_id (`duplicates` in the profile):
  * 230 extra copies are in the same file with identical content;
  * 102 are in a later file with different content.
  * For all 102, the content (every field but the id) equals another row of the same file. So each is a copy of a current event under a recycled id, not a new event.
- **Scale:** 332 extra copies in 31,538 lines. The pipeline records 328 of them as duplicates; the other 4 are malformed themselves and are quarantined.
- **Effect on the client's number:**
  * Uncaught, both kinds double-count a real shopper action.
  * The re-send is also a trap for content-based de-duplication: its content differs from the stored event under that id, so it would be counted as new.
- **What I did about it:**
  * The event_id rule drops both kinds (ADR-002).
  * Each duplicate is labelled `identical_content`, `copy_of_another_row` or `different_content`. The last means a genuinely different event under a used id.
  * A collision is not counted (it has no id of its own) and is reported by the reconciliation. **In a single feed there were 0.**
  * **A gap found by tracing, and closed.** Following every copy through the rules showed one re-send counted: a Groceries view, re-sent as `e-ff4966080a10c` in file 321.
    - The original of that old id (file 299) had been quarantined for a quantity of −2, so the id was not among the stored events.
    - Nothing blocked the copy, and one view was counted twice: 30,869 stored in the live run, against 30,868 now.
    - A copy of another row under an id already seen in quarantine is now recorded as a re-send and never stored (`jobs/postgres_sink.py`).
    - The re-processed run reconciles with 101 re-sends.
- **Residual risk:**
  * If the storefront ever gave two real events one id, the second would be missing from the counts. The reconciliation would report it.
  * Outside a single feed:
    - 3,151 lines when a second cohort_1 run was sent into the same database (F-11);
    - in the load tests, 17 lines (Spark) and 33 (the poller).
  * All of the poller's 33 sit in files that also hold a truncated row, which fits a re-send whose original was cut short: an inference, not proven line by line. The Spark run's 17 were not inspected before that test data was reset.

### F-04: Event types spelt eleven ways, "checkout" included — Severity: High

- **What it is:** The three event types arrive in eleven spellings.
  * Views: `view`, `View`, `PAGE_VIEW`, `product_view`.
  * Cart adds: `add_to_cart`, `cart_add`, `AddToCart`.
  * Purchases: `purchase`, `Purchase`, `PURCHASE`, `checkout`.
- **How I detected it:** Distinct values of `event_type` (`event_type_spellings` in the profile). For `checkout`:
  * 128 of the 129 sessions with a checkout had an add-to-cart before it;
  * **no session has both a purchase and a checkout.**

  So it is the purchase itself, not a step before it.
- **Scale:** 15,201 of 30,868 stored events (49.2%) needed their type normalised.
- **Effect on the client's number:**
  * A query for `event_type = 'purchase'` finds 468 of the 893 purchase rows: purchases understated by **47.6%**.
  * Views would be understated by half (49.5% are spelt `view`).
- **What I did about it:** Map every spelling to its type (`settings.EVENT_TYPE_SPELLINGS`), record the repair, and quarantine any unknown spelling (none seen).
- **Residual risk:** A new spelling is quarantined, not guessed. If the storefront adds one, those events wait in quarantine until it is mapped.

### F-05: Events arrive late, some by more than a day — Severity: High

- **What it is:** The time between an event and its file landing.
- **How I detected it:** Landing time minus event time, per row (`lateness_buckets`):
  * 95.4% within 30 s;
  * 1,318 rows 30 s to 30 min late;
  * none between 30 min and 2 h;
  * 131 rows 2 to 30.0 hours late.
- **Scale:** 3.3% of stored events land more than 2 minutes late, and 0.42% of rows more than 2 hours late.
- **Effect on the client's number:**
  * Counted by arrival, a late purchase falls in the wrong minute or the wrong day. One purchase in this run belonged to the previous day (`purchases_per_day_utc`).
  * Dropped by a watermark, every day's purchases fall short of Finance's.
- **What I did about it:** Count each event in the minute it happened, accept it up to 48 hours late, and say how settled each figure is (ADR-003).
- **Residual risk:** A day's purchases are final only 48 hours after it ends. Recent minutes read about 3.5% low until their late events land.

### F-06: Categories written wrongly, often naming another category — Severity: Medium

- **What it is:** 157 rows give the category as `fashion`, `Groceries ` (trailing space), `phones & accessories`, `Phones and accessories` or `PHONES AND ACCESSORIES`.
- **How I detected it:** Distinct values of `category`, then each row's category against its product's (`evidence/diagnosis/category_spelling_vs_product.txt`):
  * normally spelt categories agree with their product 31,083 times out of 31,083;
  * **of the 156 oddly written ones with a catalogue product and all 12 fields, 111 (71.2%) name a different category**, such as a phone charger labelled "fashion".
- **Scale:** 157 rows; 107 stored events took their category from the catalogue and 44 only needed the spelling fixed.
- **Effect on the client's number:** Spelling fixes alone would move 107 events to the wrong category's scoreboard. During a phones promotion that is the wrong number on the wrong row.
- **What I did about it:** A product catalogue (product → category, `jobs/sql/003_product_catalogue.sql`) derived from the normally spelt rows. For a known product the catalogue decides the category; for an unknown product the corrected spelling does.
- **Residual risk:** The catalogue is derived from the feed. Kloud Kart's real product list should replace it. An unknown product with a corrupted category keeps the wrong category (none seen).

### F-07: Event times in four layouts — Severity: Medium

- **What it is:**
  * `2026-12-16 10:30:00`: 25,126 rows;
  * ISO with a `+00:00` offset: 4,085;
  * epoch milliseconds: 1,722;
  * the reporting export's `16/12/2026 10:30`, day first and to the minute: 516.
- **How I detected it:** Pattern classes over `event_time` (`event_time.layouts`).
- **Scale:** 2,200 stored events (7.1% of rows) needed a layout other than the first two.
- **Effect on the client's number:** A reader expecting one layout drops or mis-times 7-20% of events. Read month-first, `16/12/2026` is not a date, and `05/12/2026` would become 12 May.
- **What I did about it:** Try the four layouts in turn with built-in Spark functions. A time that fits none is quarantined (F-09).
- **Residual risk:** The day-first export has no seconds, so those 516 events sit at the start of their minute.

### F-08: Files without a header, and files with an extra column — Severity: Medium

- **What it is:**
  * 9 files (2.3%) have no header line;
  * 6 files (1.5%) carry a 13th column, `ab_variant`.
- **How I detected it:** The first line of each file, and the number of fields per row (`files`, `fields_per_row`).
- **Scale:** 9 + 6 of 399 files; 477 rows with 13 fields.
- **Effect on the client's number:**
  * A standard CSV reader with "first line is the header" silently loses the first event of every headerless file and misnames the columns.
  * A reader expecting 12 columns rejects or shifts the 13-column files.
- **What I did about it:** Read each file whole and detect its header per file. The 12 known columns are required and the 13th is optional and kept (`ab_variant`).
- **Residual risk:** A future 14th column is quarantined as `too_many_fields`, not ignored.

### F-09: Rows that cannot be trusted — Severity: Medium

- **What it is:**
  * quantities of 0, −1 or −2: 175;
  * event times that are not dates (`not_a_date`, `0000-00-00 00:00:00`, `2026-13-45 99:99:99`, empty): 89;
  * rows cut short to 4-11 fields: 78.
- **How I detected it:** Value counts of `quantity`, times that fit no layout, and fields per row.
- **Scale:** 342 lines (1.08%).
- **Effect on the client's number:** Kept, they put negative units in sales and events at impossible times. Dropped silently, they vanish from every count with no trace.
- **What I did about it:** Quarantine with the reason and the raw line (`live.quarantine`). Every one is counted in the reconciliation above.
- **Residual risk:** Some are real shopper actions with one bad field, such as a real purchase with a corrupted quantity. They are not on the scoreboard. Their raw lines are kept, so Finance can match them by hand.

### F-10: Prices written as text or missing — Severity: Low

- **What it is:** `GHS 240.00` (49 rows) and `1,240.00` (41) are readable amounts written as text. `N/A`, `null` and blanks (110) are not amounts.
- **How I detected it:** Prices that are not plain numbers (`non_numeric_prices`).
- **Scale:**
  * 87 stored events had their text price repaired;
  * 109 stored events keep a null price (`price_issue = unreadable`), 6 of them purchases.
- **Effect on the client's number:** Revenue misses those purchases' value; purchase **counts** are unaffected.
- **What I did about it:** Read the two text forms; keep the event without a price otherwise, and show the count next to revenue (`live.purchases_per_day`).
- **Residual risk:** Revenue for a day is short by the 6 unpriced purchases until Finance's prices fill them.

### F-11: Every run of the simulator re-sends the same event ids — Severity: Low (testing), none in production

- **What it is:** The simulator is seeded by the cohort name alone, so each run of `cohort_1` emits the same event ids again, with new times.
- **How I detected it:** Two runs into separate folders: the first file of each held the same ids (`e-18d8173b6f6f3`, `e-6c8c9ba038faf`, …) with different times.
- **Scale:** Every id of every rerun. A flash-sale run after a normal run (its random draws shift) produced 3,151 different events under ids the normal run had used.
- **Effect on the client's number:** None in production. In testing, a second run into the same database is correctly treated as all duplicates, which can look like the pipeline dropping data.
- **What I did about it:**
  * Measured runs start from a reset (`jobs/reset_test_state.py`, runbook).
  * Load steps use their own seed (`cohort_1-load-<rate>`).
  * The id-collision count is reported, not hidden.
- **Residual risk:** If the instructor's drill re-runs `cohort_1` into this database without a reset, its events count as duplicates. The runbook says to reset before a measured run.

### F-12: Products missing or not in the catalogue — Severity: Low

- **What it is:**
  * 125 rows have no product id;
  * 94 product ids between 50,000 and 59,999 are not products Kloud Kart sells (92 seen once, 2 seen twice in repeated rows).
- **How I detected it:** Value counts of `product_id`. Products 9001-9026 each appear more than a thousand times; the others once or twice.
- **Scale:** 122 + 94 stored events flagged (`product_issue`).
- **Effect on the client's number:** Category counts are unaffected: the row's own category is used. Product-level reports miss them.
- **What I did about it:** Keep the event, flag the product, keep the unknown id for checking.
- **Residual risk:** None for the scoreboard.

### F-13: Small fields: city with a region suffix, blank sessions — Severity: Low

- **What it is:**
  * 72 cities read like `Tema, Greater Accra`, even for cities outside Greater Accra;
  * 127 rows have no session id.
- **How I detected it:** Cities containing a comma; blank `session_id`.
- **Scale:** 0.23% and 0.40% of rows.
- **Effect on the client's number:** None on counts; a city breakdown would split `Tema` in two.
- **What I did about it:** Keep the city before the comma; keep a blank session as null.
- **Residual risk:** None.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| The first file is `events_000002`, and there is no 000001 | Looks like a lost file | The storefront numbers files from 2. No number is missing after it (0 gaps in 399 files), and no file landed before a lower-numbered one |
| 42.3% of rows have no customer id | Looks like missing data | Guests browse without signing in; the session id still ties their events together |
| Some times end `+00:00`, most have no zone | Two time zones mixed | Both are UTC, and Ghana keeps UTC all year with no daylight saving. Stored as UTC |
| `checkout` next to `purchase` | Looks like an extra funnel step | No session has both; 128 of 129 checkout sessions had a cart add first. It is the purchase (F-04) |
| Lagos is 10.1% of rows | A Nigerian city in a Ghanaian shop | The rows are complete, priced in cedis, and as common as each Ghanaian city except Accra. It is a market, not an error. Nana should confirm she ships there |
| Accra has twice any other city's share (19.8%) | Looks skewed | It is the capital and largest market |
| Events 30 hours late | Looks like a broken clock | They are complete and plausible, and their pattern is consistent: none between 30 min and 2 h, then 2-30 h. Counted in their own minute (ADR-003) |
| An old event_id on different content | Looks like two events sharing an id | Each is a copy of another row in the same file: a re-send, not a new event (F-03) |
| `GHS 240.00`, `1,240.00` | Not numbers | Unambiguous amounts written as text; read safely (F-10) |

## Could not verify

- **Finance's own daily figures.** No Finance data was provided. The pipeline gives each day's purchases, units and revenue (`live.purchases_per_day`), final 48 hours after the day ends. Whether they match Finance is the first check to make when Finance shares a day.
- **The feed's rate against the brief's "4,000 orders a day".** At the measured 26 events a second, purchases arrive at a rate of about 64,457 a day. The simulator probably runs faster than real time. The load test therefore uses the feed's own rate as "today", which is the stricter reading.
- **Half-written files.** A file read while it is still being written would lose rows. In every run the database's line count matched the final file for every file (the `file_line_counts_agree` check), so none was seen. A single snapshot cannot prove it never happens; the check would catch it.
- **The meaning of `ab_variant`.** It is kept, unused; marketing should say whether it matters.
- **Lagos as a market** (above) and **the real product list** (F-06, F-12).
