# Improvement beyond the brief: a conversion watch that speaks up during the promotion

## The problem it solves

Nana's own example is last month's phone-accessories flash sale. Shoppers
kept adding to cart without checking out, a clear sign the discount was not
enough, and nobody saw it in time to act.

The live scoreboard fixes *when* the numbers are available: within seconds,
not the next morning. It does not fix *who notices*. During a two-hour flash
sale someone would have to be staring at four categories' minute-by-minute
counts and doing the division in their head. The brief makes the same point
about freshness: Nana wants to hear from the system, not discover the
problem herself.

## What I built

`jobs/conversion_watch.py`, a small process next to the freshness monitor. It runs every minute:

1. For each category, it computes **purchases per 100 cart adds** over the
   last 15 minutes, and over the 2 hours before that.
2. If the last 15 minutes fall to **half the usual rate or below**, it emails
   the promotions team. It judges only with at least 100 recent cart adds and
   300 baseline cart adds, so a quiet category or a just-started system
   cannot trip it.
3. The email names the category and gives both rates. It says what to check
   first: checkout itself, because a broken checkout looks exactly like a
   weak discount, and then the offer.
4. It emails once when the drop starts and reminds at most once an hour. It
   says the rate has recovered only once it is back above **three quarters**
   of the usual rate, with enough cart adds to judge. A rate hovering near
   the line, or a category gone quiet, sends nothing.

The thresholds are in `jobs/settings.py`, each with its reason:

| Setting | Value | Why |
|---|---|---|
| Recent window | 15 min | Long enough for about 750 cart adds per category at today's volume (the official run: 4,025 in 20 minutes over 4 categories); short enough to act inside a 2-hour sale |
| Baseline | the 2 hours before | The category's own normal for that part of the day |
| Minimum recent cart adds | 100 | Below that, a few shoppers could swing the rate |
| Minimum baseline cart adds | 300 | About 6 minutes of one category's traffic. Added after the false alarms described below |
| Drop | to half or less | Normal movement is a point or two: Fashion's 15-minute rate ran from 24.9 to 26.6 per 100 in the official run, once it had 100 cart adds. The late 3.5% of events (ADR-003) cannot halve it |
| Recovered | back above three quarters | A gap between "drop" and "recovered" stops fire/clear flapping |

It reads only the scoreboard, so it inherits the scoreboard's guarantees:
nothing counted twice (ADR-002), and every event in the minute it happened (ADR-003).

It was shown firing on the official run, using a test file of 600 cart adds
with no purchases for Phones and Accessories (`jobs/demo_conversion_drop.py`).
The file is clearly named `..._conversion_drill.csv` and is excluded from
every other figure. The email is in `evidence/alerts/`.

## What it is worth to Nana

- **The exact failure she described, caught while it can still be fixed.**
  A flagging promotion is reported within about 15 minutes of shoppers
  stopping, not the next morning. That leaves most of a two-hour sale to
  raise the discount, or to find that checkout is broken.
- **It protects her trial.** The trial is judged on whether her team, not a
  third-party dashboard, can act on shopper behaviour. An email that says
  "phones: carts up, purchases down, check checkout first" is the kind of
  action a dashboard alone does not prompt.
- **No new tools and no new data.** It reuses the scoreboard, the database
  and the alert channel already built. Moving it to a real mailbox or a chat
  channel is one setting.

## What it cost

- 161 lines of Python (`jobs/conversion_watch.py`) and seven settings. It took about an hour to
  build and test.
- One query a minute against a small table (four categories × 135 minutes):
  nothing measurable next to the pipeline.
- **A false alarm, found and fixed.** In the official runs the first version emailed when it should not have:
  * right after a reset (10:56-11:01 UTC), it sent "drop" and "recovered" for Fashion twice, four emails in four minutes;
  * Fashion's own rate held steady at about 25 per 100 cart adds the whole time;
  * the baselines it compared against held between 1 and 6 cart adds, so they read 33-100 per 100;
  * it also sent a "recovered" for Phones against no baseline at all
    (`evidence/run_logs/20261216T102911Z-conversion_watch.jsonl`).

  Two rules now prevent this: the 300-cart-add minimum baseline, and the
  three-quarters line for "recovered". The regression run after the fix
  sent no conversion email (`evidence/regression_run/`).
- **Its limits, stated:**
  * It compares a category with its own recent past, so a promotion that is
    weak from its first minute has no good baseline. Comparing with the same
    category's last comparable promotion would fix that, once a few promotions are stored.
  * It cannot tell a weak discount from a broken checkout. That is why the
    email says to check checkout first.
