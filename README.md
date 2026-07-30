# Data Engineering Assessment — Starter Repo

Welcome, and thanks for taking the time. This should take about **2 hours — please don't go over.** We're testing judgment under time pressure, not stamina.

> **You do NOT need a running Airflow cluster or a live warehouse.** This is a code review and fix task — everything is reasoning about and editing the DAG locally. You don't need to execute it.

## The situation

This repo contains a single Airflow DAG (`dags/sales_etl.py`) that runs a daily sales ETL: extract from a raw table, transform, load into an analytics table. It was written by someone in a hurry. It "works" in the happy path on day one — but it has serious problems around **idempotency, scheduling, secret handling, resource usage, and reliability** that would bite in production, especially on reruns and backfills.

Your job is to review it like a senior data engineer reviewing a colleague's pull request: find what's wrong, fix what matters most, and clearly explain the rest.

## What's here

```
dags/sales_etl.py     The DAG under review.
requirements.txt
.env
```

## What to do (top-down, by priority)

1. **`REVIEW.md` first (~30 min).** Write up the issues you'd flag in a PR: *what's wrong, why it matters, the fix,* and a priority (blocker / should-fix / nice-to-have). This is the most important deliverable.
2. **Fix the highest-impact issues (~75 min)** by editing the DAG. You won't have time for everything — fix what most reduces real risk (think: what happens on a rerun? on a backfill of last month? when a task fails halfway?), and leave the rest documented. Choosing well *is* the test. You may restructure the DAG, add tasks, or change operators as needed.
3. **One paragraph (~15 min)** in `REVIEW.md`: describe how you'd make this pipeline safe to **backfill 90 days of history** without producing duplicate or incorrect data.

## Submitting

Push your branch (or send a patch) plus `REVIEW.md`. In the follow-up interview we'll screen-share your work and ask you to walk through your reasoning live — and possibly make a small change on the spot — so make sure the decisions are genuinely yours.

Good luck — and remember, a focused fix of the riskiest few things with a clear writeup beats a rushed attempt to fix everything.
