# Memo to Nana

**From:** Esther Efua Acquandoh, data engineer
**Date:** 16 December 2026
**Subject:** Live shopper numbers: ready for the fashion sale, and you can run them on less than you are paying for

## What I found

- **Your shoppers' activity is queryable within seconds.** It arrives typically 4 seconds after the storefront sends it and within 6 seconds for 95 in 100 files, against your 30-second target. The slowest file in any normal or flash-sale run took 16 seconds.
- **Re-upload risk: no, a re-sent afternoon cannot be counted twice.** Every shopper action carries its own number. The database refuses a number it already holds, and the scoreboard counts only what the database accepted. We re-sent half of a run's files: every total, including the scoreboard, stayed exactly the same.
- **The feed is messier than it looks.** Four problems would have hurt your figures most:
  * re-sent afternoons (double the afternoon's revenue);
  * prices sent in pesewas (our run's revenue would have read 2.7 times too high);
  * events repeated inside the feed;
  * "purchase" spelt four ways (a simple count would miss nearly half of all purchases).

  All four are handled, and every line of the feed is accounted for.
- **Kloud Kart does not have "big data".** Today's feed is about 26 shopper actions a second. Tripled, with a flash sale on top, it is about 160. A small program on one ordinary laptop handled 5,000 a second.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live numbers under 30 seconds old | Done: 4 seconds typical, 16 at worst with the system running | Measurement report |
| Nothing counted twice; a day's purchases match Finance | Counting twice: proven impossible. Matching Finance: ready to check, needs one day of Finance's figures; each day is final 48 hours after it ends | Data findings |
| Survives files out of order or re-sent, without a call | Done for the feed. If the system itself stops, a person restarts it with one command; the alert tells them | Runbook, post-mortem |
| Proof from a real run | Done: every figure comes from recorded runs | Measurement report |
| Scoreboard per category, updating every minute | Done: updates every few seconds | Data findings |
| Hear from the system when numbers go stale | Done: an email within 40 seconds, a reminder every 15 minutes, an all-clear | Runbook |
| Beyond the brief | An email to your team when a category's carts stop turning into purchases: the flash-sale problem you described | Improvement note |

## What I recommend

1. **Run the fashion sale on this system.** Before it:
   * make the system restart itself after a crash (in our drill, a person needed 36 seconds after the alert);
   * send the staleness alert to a phone during promotions.
2. **Run the small program, not the heavy-duty engine.**
   * The engine the brief asked for needs about 1.4 GB of memory to do this job.
   * A simple program built and tested alongside it gives identical results, line for line, a little faster, in about 30 MB.
   * It handles 30 times your tripled flash-sale peak.
   * Keep the engine ready for growth past about 5,000 actions a second, about 190 times today.
   * No cluster, message queue or cloud spend is needed.
3. **Ask Finance for one day's purchases**, two days old, to confirm the match.
4. **Ask merchandising for the real product list.** Today's is worked out from the feed itself.

## What I could not stand behind

- **The match with Finance:** I had no Finance figures to compare.
- **Your real volume:** the test feed runs faster than 4,000 orders a day, so every test was stricter than real life.
- **Weeks of running:** the tests ran for minutes at a time, not for days.
- **The live drills:** the crash drill is rehearsed and written up. The second drill depends on the scoreboard change chosen on the day, so it can be rehearsed but not settled in advance.
- **Lagos:** a tenth of activity comes from Lagos. Please confirm you sell there.
