# Kumparan Data Engineer Assessment — Articles Pipeline

An hourly ELT pipeline that moves `articles` data from an OLTP source into a
medallion data warehouse (bronze / silver / gold) on PostgreSQL. Orchestrated
with Apache Airflow and dbt (via Astronomer Cosmos), running locally on Docker.

- **Run evidence:** https://drive.google.com/file/d/1XNmVNd6znZm5Y0J2159FJ_6wh02K2qA_/view?usp=sharing

## Architecture

![Architecture](./architecture_diagram.jpeg)

## Tech Stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 3.4.1 (CeleryExecutor) |
| dbt in Airflow | Astronomer Cosmos (one Airflow task per dbt model) |
| Transformation | dbt (dbt-postgres) |
| Ingestion | Python (psycopg2) |
| Storage | PostgreSQL 14 |
| Infrastructure | Docker Compose |

Environment: Windows + Docker Desktop. Postgres runs natively on the host and is
reached from the containers via `host.docker.internal`. Machine: [CPU / RAM].

## Schemas (medallion by schema)

| Schema | Layer | Owner | Content |
|---|---|---|---|
| `kumparan_source` | Source (OLTP) | manual / seeder | `articles` operational table |
| `kumparan_raw` | Bronze | Python ingestion | `articles` landing (upserted) |
| `kumparan_dwh` | Silver | dbt | `fact_articles`, `dim_date` |
| `kumparan_analytics` | Gold | dbt | `agg_articles_daily` |

Source `articles` schema: `id`, `title`, `content`, `published_at`, `author_id`,
`created_at`, `updated_at`, `deleted_at`.

## Pipeline Design

### 1. Setup
Airflow and dbt run locally on Docker Compose. The project uses the
**Astronomer Cosmos** library so each dbt model is rendered as its own Airflow
task (run + test). This makes the model lineage visible directly in the Airflow
graph instead of hiding the whole transform behind a single `dbt build` task.

### 2. Source dataset
To simulate the OLTP layer, the source `articles` table is seeded with ~1,000,000
rows. `published_at` is spread from 2016 to today, and a portion of the rows are
pre-marked as updated or soft-deleted so the delete and update paths can be tested.

### 3. Ingestion (source → bronze)
Ingestion is a Python task. It reads the source **incrementally** using the
maximum `updated_at` that was already loaded into the raw table as the reference:

- **First run** (raw is empty): the watermark falls back to a very old date, so
  the pipeline loads the full history (backfill from 2016).
- **Subsequent runs**: only rows newer than the stored watermark are read.

A 15-minute buffer is subtracted from the watermark to avoid missing rows that
committed slightly late or landed exactly on the boundary.

### 4. Write method (upsert, not plain insert)
Instead of a plain `INSERT`, the raw write uses `INSERT ... ON CONFLICT (id) DO
UPDATE` (upsert, keyed on the identifier column). This makes the pipeline
**idempotent**: re-running the same window updates existing rows in place rather
than creating duplicates.

### 5. Soft delete
A soft delete sets `deleted_at` in the source and bumps `updated_at`, so the
incremental read picks it up like any other change. The row is kept in the
warehouse with `deleted_at` populated; active records are simply those with
`deleted_at IS NULL`.

### 6. Hard delete reconciliation
A hard delete removes the row from the source entirely, so it cannot be detected
by the incremental read. It is detected by **comparing the ids in the source
against the ids already in the warehouse**: any id present in the warehouse but
missing from the source is a hard delete.

These rows are **not removed** from the warehouse. They are kept and flagged with
a boolean column `is_hard_deleted`. The concept is reconciliation rather than
deletion: the warehouse preserves history, while the counts still line up with
the source when filtered by `WHERE is_hard_deleted = false`.

The `deleted_at` column is reused for hard deletes to record the detection time:
when `is_hard_deleted = true`, `deleted_at` is the time the hard delete was
detected; when `is_hard_deleted = false`, it is the original soft-delete time.

### 7. Idempotency
Idempotency comes from the write method, not from the watermark. The raw upsert is
keyed on `id`, and the dbt silver model is incremental keyed on `id`. Re-running
an already-loaded window produces no duplicate rows.

## Run Evidence

See the evidence link above. It demonstrates:

- Source seeded with ~1,000,000 rows, `published_at` from 2016 to today.
- Two consecutive hourly runs (Airflow screenshots / logs).
- Source vs warehouse row counts after each run (`source` count equals warehouse
  count filtered by `is_hard_deleted = false`).
- One updated, one soft-deleted, and one hard-deleted article between runs, and
  how each appears in the warehouse.
- A rerun of an already-loaded window showing no duplicate rows.

## AI Usage

AI was used across most parts of this assessment: as a brainstorming partner to
validate my ideas and check for gaps or mistakes I might have missed, and to help
with the Docker/Airflow/dbt setup, the code, and this documentation. The design
decisions (incremental strategy, upsert, hard-delete reconciliation, schema
layout) were mine; AI was used to pressure-test and implement them.

### A real AI failure
At one point I asked AI to build the dbt silver model using the `merge` write
method (`incremental_strategy='merge'`). The first run passed, but the second run
failed with a database error: `syntax error at or near "merge"`. On cross-checking,
my PostgreSQL version is 14, and the `MERGE` command was only introduced in
PostgreSQL 15, so the generated statement was invalid on my database.

- **What AI suggested:** `incremental_strategy='merge'` for the incremental model.
- **Evidence it was wrong:** dbt run error `syntax error at or near "merge"` on the
  second (incremental) run.
- **What I did instead:** switched to `incremental_strategy='delete+insert'`, which
  is supported on PostgreSQL 14 and provides the same idempotency guarantee.