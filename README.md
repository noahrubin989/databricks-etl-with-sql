# Databricks ETL with SQL: Language-Learning App Pipeline

A hands-on project for practising incremental SQL ETL pipelines on Databricks, built around data from a fictional language-learning app.

**Status: complete.** Built alongside the Databricks Academy course *Building ETL Pipelines with SQL*, on Databricks Free Edition.

It uses the medallion architecture as a single **Spark Declarative Pipeline (SDP)**: **Streaming Tables** for ingestion, **AUTO CDC** for a history-tracking learner dimension, and **Materialised Views** for transformations. It runs on Databricks Free Edition with serverless compute.

## Pipeline

```
 Volume: /Volumes/language_app/source/raw_files/
   learner_updates/*.csv     courses/*.csv          lesson_attempts/*.csv
          │                       │                         │
 ─ BRONZE ┼───────────────────────┼─────────────────────────┼──────────────────────
          ▼                       ▼                         ▼
  raw_learner_updates (ST)   raw_courses (ST)      raw_lesson_attempts (ST)
          │                       │                         │
 ─ SILVER ┼───────────────────────┼─────────────────────────┼──────────────────────
          ▼                       │                         ▼
  dim_learners                    │          staging_lesson_attempts (MV, PRIVATE)
  (AUTO CDC, SCD 2)               │
          │                       │                         │
          └──── point-in-time ────┴──────────┬──────────────┘
                                             ▼
                              lesson_attempts_enriched (MV)
                                             │
 ─ GOLD ─────────────────────────────────────┼─────────────────────────────────────
                                    ┌────────┴────────┐
                                    ▼                 ▼
                       language_popularity    daily_active_learners
```

| Layer | What it does |
|---|---|
| `bronze` | Incremental CSV ingestion with Auto Loader, plus quality expectations (warn / drop / fail) |
| `silver` | `dim_learners`: SCD Type 2 learner history from a CDC feed. `staging_lesson_attempts` (PRIVATE): types and cleanup. `lesson_attempts_enriched`: attempts joined to the learner version valid at the time, and to courses |
| `gold` | Aggregations by language/level and by day |

One pipeline run refreshes everything in dependency order. The DAG is inferred from the table references in the SQL, and independent branches run in parallel.

## Repo layout

| Path | Contents |
|---|---|
| `pipeline/transformations/` | The pipeline: `bronze.sql`, `silver_dim_learners.sql`, `silver_lesson_attempts.sql`, `gold.sql` |
| `notebooks/01_setup` | Creates the catalog, schemas and Volume (a pipeline can't) |
| `notebooks/exploration/` | `EXPLAIN` and window-function experiments |
| `data/`, `scripts/generate_data.py` | Synthetic CSVs and the seeded generator that makes them |

Before the pipeline, each table was a standalone object in its own notebook, chained with `TRIGGER ON UPDATE`. That version is preserved in PR #9.

## How to run

1. Use the CSVs in `data/`, or regenerate them with `python scripts/generate_data.py` (seeded, standard library only).
2. Run `notebooks/01_setup`.
3. Upload the CSVs to `/Volumes/language_app/source/raw_files/`, one subfolder per dataset (`learner_updates/`, `courses/`, `lesson_attempts/`). Hold back `batch_04.csv` and `cdc_04.csv`.
4. Create the pipeline: **Jobs & Pipelines → Create → ETL pipeline**, with these settings:
   - Root folder: `pipeline/`; source code: `pipeline/transformations/`
   - Default catalog: `language_app`; mode: Triggered
   - Configuration: `catalog` = `language_app`
5. **Run pipeline**.
6. Upload `batch_04.csv` and `cdc_04.csv` and run again. Only the new files are processed.

Expected counts:

| | After step 5 | After step 6 |
|---|---|---|
| `bronze.raw_lesson_attempts` | 6231 | 6625 |
| `silver.dim_learners` (rows / current) | 230 / 202 | 238 / 203 |
| `silver.lesson_attempts_enriched` (rows / unknown learner) | 6231 / 30 | 6625 / 37 |
| Gold `num_attempts` | 6201 | 6588 |

## Findings

Things I learned that go beyond the course material:

**Incremental processing**
- **Change data feed is legacy for MV sources.** Row tracking is what incremental refresh relies on, and Databricks now enables it automatically on new managed tables.
- **`COUNT(DISTINCT)` can be incremental** when grouped, as only the groups that receive new rows are recomputed (the same reason window functions need `PARTITION BY`).
- **A point-in-time join to an SCD Type 2 table is still incrementally refreshable.** `EXPLAIN` accepted the range join on `__START_AT` / `__END_AT`.

**Data quality**
- **Expectations don't reprocess existing data.** Rules added after a Streaming Table's first load never run on rows already ingested; a full refresh is needed.
- **Point-in-time joins surface impossible data.** Attempts made after a learner's deletion match no version, so silver flags them as unknown learners instead of hiding them.

**AUTO CDC**
- **Late events slot into the middle of SCD Type 2 history.** An 8 Nov change that arrived after a 20 Nov change still became the middle version, without any MERGE logic.
- **History is the same however events arrive.** Processing the CDC files one at a time (standalone) or all at once (pipeline) produced identical versions.
- **The SQL editor and pipelines accept different AUTO CDC syntax.** The inline `FLOW AUTO CDC` form with bracketed column lists worked standalone, but the pipeline needed a separate target table plus `CREATE FLOW ... AS AUTO CDC INTO`, with plain lists.

**Standalone tables vs a pipeline**
- **`CREATE OR REFRESH` silently replaces a definition.** A copy-paste mistake overwrote one gold MV with another; row-count checks caught it.
- **Per-table schedules don't order layers.** Scheduling gold alone refreshes it against stale silver. `TRIGGER ON UPDATE` fixed this (an MV can trigger another MV, which the course doesn't show), and the pipeline DAG replaced both.
- **A pipeline reads every file in its source paths.** A leftover path to the auto-created sample folder pulled in a `.py` file containing SQL, which failed as a Python error. Check the source paths after moving the root folder.

## Notes

- Synthetic data: lesson order and attempt IDs aren't chronological, so time-based logic orders by `attempted_at`.
- `dim_learners` tracks history on every learner attribute; the current version has `__END_AT IS NULL`, and deleted learners have no current version.
- The pipeline has a daily 7:30 Sydney schedule, paused so it doesn't use compute.
- Pipeline settings live in Databricks, not in this repo (Databricks Asset Bundles would version them).
- **Not yet checked:** whether the PRIVATE staging MV refreshes incrementally. The event log reported full row counts for staging and silver on the second run, which may just be how MVs report output.
