# Databricks ETL with SQL: Language-Learning App Pipeline

A hands-on project for practising incremental SQL ETL pipelines on Databricks, built around data from a fictional language-learning app.

It uses the medallion architecture with **Streaming Tables** for ingestion, **AUTO CDC** for a history-tracking learner dimension, and **Materialized Views** for transformations, and runs on Databricks Free Edition with a serverless SQL warehouse.

## Pipeline

```
bronze.raw_learner_updates (ST) ──► silver.dim_learners (AUTO CDC, SCD 2) ──┐
bronze.raw_courses (ST) ────────────────────────────────────────────────────┼──► silver.lesson_attempts_enriched (MV)
bronze.raw_lesson_attempts (ST) ────────────────────────────────────────────┘        ├──► gold.language_popularity (MV)
                                                                                     └──► gold.daily_active_learners (MV)
```

| Layer | What it does |
|---|---|
| `source` | Volume of raw CSV files landed from the app |
| `bronze` | Incremental CSV ingestion with Auto Loader, plus quality expectations (warn / drop / fail) |
| `silver` | `dim_learners`: SCD Type 2 learner history from a CDC feed. `lesson_attempts_enriched`: attempts joined to the learner version valid at the time, and to courses |
| `gold` | Aggregations by language/level and by day |

Silver and gold use `TRIGGER ON UPDATE`, so refreshing bronze cascades through the whole pipeline.

## How to run

1. Use the CSVs in `data/`, or regenerate them with `python scripts/generate_data.py` (seeded, standard library only).
2. Run `notebooks/01_setup` to create the catalog, schemas and Volume.
3. Upload the CSVs to `/Volumes/language_app/source/raw_files/`, one subfolder per dataset (`learner_updates/`, `courses/`, `lesson_attempts/`). Upload only `cdc_01.csv` and `batch_01.csv` at first.
4. Run notebooks `02` to `06` in order.
5. To see incremental processing:
   - **Lesson attempts:** upload `batch_02.csv` (later `batch_03.csv`) and run `REFRESH STREAMING TABLE language_app.bronze.raw_lesson_attempts`. Silver and gold refresh automatically.
   - **Learner changes:** upload `cdc_02.csv` (later `cdc_03.csv`) and refresh `bronze.raw_learner_updates`, then `silver.dim_learners`.

## Findings

Things I learned that go beyond the course material:

- **Change data feed is legacy for MV sources.** Row tracking is what incremental refresh relies on, and Databricks now enables it automatically on new managed tables.
- **Expectations don't reprocess existing data.** Rules added after a Streaming Table's first load never run on rows already ingested; a full refresh is needed.
- **`COUNT(DISTINCT)` can be incremental** when grouped, as only the groups that receive new rows are recomputed (the same reason window functions need `PARTITION BY`).
- **`CREATE OR REFRESH` silently replaces a definition.** A copy-paste mistake overwrote one gold MV with another; row-count checks caught it.
- **Per-table schedules don't order layers.** Scheduling gold alone refreshes it against stale silver; triggers or a job are needed for an ordered pipeline.
- **Adding a new batch refreshed every layer incrementally:** bronze read only the new file, and silver and gold processed only the changes.
- **`TRIGGER ON UPDATE` cascades across layers.** Refreshing bronze alone refreshed silver and then both gold MVs, so an MV can trigger another MV (the course only shows Streaming Table → MV).
- **AUTO CDC slots late events into the middle of SCD Type 2 history.** An 8 Nov change that arrived after a 20 Nov change still became the middle version, without any MERGE logic.
- **A point-in-time join to an SCD Type 2 table is still incrementally refreshable.** `EXPLAIN` accepted the range join on `__START_AT` / `__END_AT`.
- **Point-in-time joins surface impossible data.** Attempts made after a learner's deletion match no version, so silver flags them as unknown learners instead of hiding them.

## Notes

- Synthetic data: lesson order and attempt IDs aren't chronological, so time-based logic orders by `attempted_at`.
- `dim_learners` tracks history on every learner attribute; the current version has `__END_AT IS NULL`, and deleted learners have no current version.
- Silver joins each attempt to the learner **as they were at the time** (half-open interval `[__START_AT, __END_AT)`), so October attempts keep October's subscription tier.
