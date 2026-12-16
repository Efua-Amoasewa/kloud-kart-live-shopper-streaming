# Requirements checklist: what Lab 05B asked for, and where it is met

Status: **Met**, **Rehearsed** (done on a rehearsal, to be repeated on the
instructor's live drill), or **Not attempted**.

## 1. Deliverables

| Brief asks for | Status | Where |
|---|---|---|
| Written diagnosis: every problem, how detected, effect if uncaught, every row reconciled, ranked by danger to revenue | Met | `data_findings.md` (F-01 to F-13, reconciliation table) |
| A Spark Structured Streaming job, and the SQL for every table it writes, scoreboard included | Met | `jobs/stream_events.py`; `jobs/sql/001`-`004` |
| Reproduces end to end in the provided containers from the feed and `.env` | Met | `README.md` Quick start; tables are created by the job at start |
| ADR on how the job writes to PostgreSQL | Met | ADR-001 |
| ADR on how raw events and scoreboard counts stay duplicate-safe | Met | ADR-002 |
| ADR on how late data is handled | Met | ADR-003 |
| `latency_report.md`: measured landed-to-queryable, and whether 30 s held | Met | `latency_report.md`; checked by an outside probe |
| Measured rate of the normal feed in events per second | Met | 26.35 events/s (`data_findings.md` Summary; profile `volume`) |
| Load test: rate asked, rate achieved, landed-to-queryable per step, past tripling and a flash sale, until it breaks | Met | `latency_report.md`; `evidence/load_test/`; broke at 5,120 events/s |
| ADR "Is Spark justified at this volume?" from the numbers, the simpler design given a fair hearing, the volume where the answer flips, a verdict | Met | ADR-004: the simpler design built and measured |
| Freshness alert shown firing and clearing, delivered where a person sees it; who acts and what they do first; not firing every minute | Met | `jobs/freshness_monitor.py`; `evidence/alerts/`; the 15-minute reminder in `evidence/regression_run/`; settings defended in `runbook.md` |
| `runbook.md` for a teammate on call, both drills, when a checkpoint is safe to delete | Met | `runbook.md` |
| `postmortem.md`, blameless, one drill | Rehearsed | `postmortem.md` (Drill 1 rehearsal); update after the live drill |
| One-page memo to Nana: her hopes, yes/no on re-upload risk, right size, what could not be verified | Met | `client_memo.md` |
| One improvement beyond the brief, built and justified | Met | `improvement.md`, `jobs/conversion_watch.py`, shown firing |
| Drill 1: recover from the runbook, reconcile, explain what was in flight | Rehearsed | `postmortem.md`; `evidence/official_run/drill1_*` |
| Drill 2: ship a checkpoint-breaking change, rebuild the day's history, prove the switch-over | Rehearsed | `runbook.md` Drill 2; `evidence/drill2_rehearsal/` |
| Stretch: swap the folder for a queue | Not attempted | Optional; ADR-004 covers what changes |

## 2. Constraints

| Constraint | Status | How |
|---|---|---|
| PostgreSQL is the analytics database; ordinary hardware; no cloud | Met | Everything runs on one laptop in the provided containers |
| No password written anywhere: code, report, committed config | Met | `.env` only, ignored by git; checked by searching every commit for the value |
| Provably duplicate-safe against a whole-afternoon re-upload and late files, raw events and scoreboard alike; a plain yes or no | Met | ADR-002 ("yes"); re-upload rehearsal left every total unchanged |
| 30 s from landing to queryable, shown on a real run | Met | `latency_report.md` Results |
| Every throughput or latency figure states the CPU and memory | Met | `latency_report.md` Method; every run log records the CPU model and container limits |

## 3. Rubric criteria

| Criterion | Where it is answered |
|---|---|
| Analyze: data diagnosis | `data_findings.md` |
| Apply: ingestion: a streaming query, the 30 s target met and measured | `jobs/stream_events.py`; `latency_report.md` |
| Apply / Create: processing: quarantine, late data threshold, idempotent writes proven | `jobs/parse_events.py`; ADR-002; ADR-003; `evidence/reconciliation/` |
| Evaluate: reasoning: judgement calls, alternatives, cost if wrong, tripling, queue swap | ADR-001 to ADR-004 ("What this survives" in each) |
| Evaluate: load test and "Is Spark justified?" | `latency_report.md`; ADR-004 |
| Apply / Evaluate: freshness alert | `jobs/freshness_monitor.py`; `runbook.md`; `evidence/alerts/` |
| Evaluate / Create: incident recovery, runbook, post-mortem | `runbook.md`; `postmortem.md`; both drill rehearsals |
| Evaluate / Create: what reaches the client | `client_memo.md`; `improvement.md` |

## 4. Professional hygiene: every past deduction checked

| Earlier deduction | How it is handled here |
|---|---|
| Imports inside functions | All imports at the top of each module |
| Cryptic names, dense one-liners | Descriptive names; transforms split into named steps |
| Unexplained numbers | Every setting in `jobs/settings.py` with the reason for its value |
| Settings scattered across files | `jobs/settings.py` holds them all |
| Mutating another module's globals; lambdas bundling side effects | Settings passed as arguments; no side-effecting lambdas |
| Output swallowed; errors without the stage | `jobs/runlog.py`: every stage logged, errors re-raised with the stage name; `--quiet` is opt-in |
| No run log | Every job writes `evidence/run_logs/<time>-<job>.jsonl` |
| Values checked for type only | Range checks on quantity, price and time; pattern checks on ids; quarantine with reasons |
| dtypes not pinned | Files read as text and parsed with an explicit schema; no inference |
| Heuristics not labelled | The conversion watch's thresholds are stated as judgement calls with their limits (`improvement.md`) |
| Invariants only in comments | Keys in the database; the reconciliation fails loudly |
| Destructive rebuilds (`DROP ... CASCADE`) | Schema files only create; resets use `TRUNCATE` and refuse to run unless the job is stopped |
| Timings without the environment | Every run log records OS, CPU model, container CPU and memory limits, Python |
| No lock file | `environment.lock.txt`, referenced in the README |
| Unverified versions, numbers and dates | Versions read from the containers; every figure traced to an evidence file |
| Same fact stated differently | Checked by search, and by an independent review of every document against its evidence |
| README naming files that don't exist | Every path checked |
| Deliverables missing | All present (the post-mortem is rehearsed and will be updated after the live drill) |
| Right answer, no real use (the one-item cart lesson) | The conversion watch answers Nana's own example; the memo answers "right size" with numbers |
