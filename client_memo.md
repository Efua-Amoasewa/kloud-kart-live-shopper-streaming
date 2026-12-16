# Memo to Nana

**From:** Esther Efua Acquandoh, data engineer
**Date:** 16 December 2026
**Subject:** Live shopper numbers: ready for the fashion sale, on less than you are paying for

## What I found

- **Shopper activity is queryable within seconds:** typically 4, within 6 for 95 in 100 files, and 16 at the very worst, against your 30-second target. Every figure here was measured on one ordinary laptop, with the system limited to 2 processors and 4 GB of memory.
- **Re-upload risk: no, a re-sent afternoon cannot be counted twice.** Every shopper action carries its own number. The database refuses a number it already holds, and the scoreboard counts only what the database accepted. We re-sent half a run's files: every total stayed exactly the same.
- **The feed is messier than it looks.** Uncaught, four problems would have hurt your figures most:
  * re-sent afternoons, doubling revenue;
  * prices sent in pesewas, making our run's revenue read 2.7 times too high;
  * events repeated inside the feed;
  * "purchase" spelt four ways, so a simple count would miss nearly half of all purchases.

  All are handled, and every line of the feed is accounted for.
- **Kloud Kart does not have "big data".** Today's feed is about 26 shopper actions a second; tripled, with a flash sale on top, about 160. A small program on one ordinary laptop handled 5,000 a second.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Numbers under 30 seconds old | Done: 4 s typical, 16 s at worst | Measurement report |
| Nothing counted twice; purchases match Finance | Counting twice: proven not to happen with re-uploads, repeats and restarts. Finance: ready to compare once Finance shares a day; each day is final 48 hours after it ends | Data findings |
| Copes with a hiccuping feed, without a call | Done. If the system itself stops, one command restarts it and an alert says so | Runbook, post-mortem |
| Proof from a real run | Done: every figure comes from recorded runs | Measurement report |
| Live scoreboard per category | Done: updates every few seconds; also by device | Data findings |
| Hear when numbers go stale | Done: one email within 40 s, a reminder every 15 minutes, an all-clear | Runbook |
| Beyond the brief | An email to your team when a category's carts stop turning into purchases: the flash-sale problem you described | Improvement note |

## What I recommend

1. **Run the fashion sale on this system**, after two small changes:
   * make it restart itself after a crash;
   * send the staleness alert to a phone during promotions.
2. **Right size: use the small program, not the heavy-duty engine.**
   * The engine the brief asked for needs about 1.4 GB of memory.
   * A simple program gives identical results, line for line, a little faster, in under 50 MB.
   * It handles 30 times your tripled flash-sale peak.
   * Keep the engine for growth past about 5,000 actions a second, around 200 times today.
   * No cluster, message queue or cloud spend is needed.
3. **Ask Finance for one day's purchases**, two days old, to confirm the match.
4. **Ask merchandising for the real product list.** Today's is worked out from the feed.

## What I could not stand behind

- **The match with Finance:** I had no Finance figures to compare.
- **Your real volume:** the test feed runs faster than 4,000 orders a day, so every test was stricter than real life.
- **Weeks of running:** tests ran for minutes, not days.
- **The live drills:** the crash drill is rehearsed. The second drill depends on the change chosen on the day; its procedure is rehearsed, not settled.
- **Lagos:** a tenth of activity comes from Lagos. Please confirm you sell there.
