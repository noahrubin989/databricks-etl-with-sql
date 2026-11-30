# Databricks ETL with SQL: Language-Learning App Pipeline

A hands-on project for practising incremental SQL ETL pipelines on Databricks, built around data from a fictional language-learning app.

It uses the medallion architecture with **Streaming Tables** for ingestion and **Materialized Views** for transformations, and runs on Databricks Free Edition with a serverless SQL warehouse.

## Pipeline

```
source.raw_learners (managed table) ──┐
bronze.raw_courses (ST) ──────────────┼──► silver.lesson_attempts_enriched (MV) ──┬──► gold.language_popularity (MV)
bronze.raw_lesson_attempts (ST) ──────┘                                           └──► gold.daily_active_learners (MV)
```

| Layer | What it does |
|---|---|
| `source` | Stand-in for the app's user database (learners) |
| `bronze` | Incremental CSV ingestion with Auto Loader, plus quality expectations (warn / drop / fail) |
| `silver` | Lesson attempts joined to learners and courses; types cast, unknown learners flagged |
| `gold` | Aggregations by language/level and by day |

Silver and gold use `TRIGGER ON UPDATE`, so refreshing bronze cascades through the whole pipeline.

## How to run

1. Use the CSVs in `data/`, or regenerate them with `python scripts/generate_data.py` (seeded, standard library only).
2. Run `notebooks/01_setup` to create the catalog, schemas and Volume.
3. Upload the CSVs to `/Volumes/language_app/source/raw_files/`, one subfolder per dataset (`learners/`, `courses/`, `lesson_attempts/`). Upload only `batch_01.csv` at first.
4. Run notebooks `02` to `06` in order.
5. To see incremental processing, upload `batch_02.csv` (later `batch_03.csv`) and run `REFRESH STREAMING TABLE language_app.bronze.raw_lesson_attempts`. Silver and gold refresh automatically.

## Findings

Things I learned that go beyond the course material:

- **Change data feed is legacy for MV sources.** Row tracking is what incremental refresh relies on, and Databricks now enables it automatically on new managed tables.
- **Expectations don't reprocess existing data.** Rules added after a Streaming Table's first load never run on rows already ingested; a full refresh is needed.
- **`COUNT(DISTINCT)` can be incremental** when grouped, as only the groups that receive new rows are recomputed (the same reason window functions need `PARTITION BY`).
- **`CREATE OR REFRESH` silently replaces a definition.** A copy-paste mistake overwrote one gold MV with another; row-count checks caught it.
- **Per-table schedules don't order layers.** Scheduling gold alone refreshes it against stale silver; triggers or a job are needed for an ordered pipeline.
- **Adding a new batch refreshed every layer incrementally:** bronze read only the new file, and silver and gold processed only the changes.
- **`TRIGGER ON UPDATE` cascades across layers.** Refreshing bronze alone refreshed silver and then both gold MVs, so an MV can trigger another MV (the course only shows Streaming Table → MV).

## Notes

- Synthetic data: lesson order and attempt IDs aren't chronological, so time-based logic orders by `attempted_at`.
- Learners are joined directly from `source` as a simplification; in production they would arrive via CDC.
