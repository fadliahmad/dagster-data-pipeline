# Media Data Pipeline: Dagster + SeaweedFS + DuckDB

Two batch flows load a media platform's data into one DuckDB warehouse. Dagster orchestrates both, and everything runs locally in Docker.

```mermaid
flowchart LR
    N[(Neon<br>PostgreSQL)] -->|Flow 1, daily schedule| D
    F[SeaweedFS<br>CSV files] -->|Flow 2, file sensor| D
    subgraph D[DuckDB]
        B[bronze] --> S[silver] --> G[gold]
    end
```

| Flow | Job | Source | Starts when | Result |
|---|---|---|---|---|
| 1 | `neon_to_duckdb` | Media tables in Neon: articles, authors, users, comments, page views, categories, tags | Every day at 01:00 UTC | Star schema, and article and author aggregates |
| 2 | `seaweedfs_to_duckdb` | Monthly ad spend CSV files from the marketing team | A CSV file is added, replaced or removed | `agg_channel_monthly`: ad spend next to site traffic per channel |

The flows meet in `gold.agg_channel_monthly`. It also refreshes by itself when flow 1 brings new page views.

## Run it

You need Docker, and the source tables in the `postgresql_media_data` schema of a PostgreSQL database.

```bash
cp .env.example .env   # fill in the Neon parameters and choose S3 keys
make up                # build and start everything
make backfill          # flow 1: load everything from 2016 to yesterday
make upload            # put the sample CSV files in SeaweedFS; flow 2 starts within a minute

make query Q="select * from gold.agg_channel_monthly order by 1, 2"
```

- Dagster UI: http://localhost:3000
- SeaweedFS file browser: http://localhost:8889/buckets/media-lake/ads/

Run flow 1 first. Until then, the sensor waits, because the channel report needs page views.

The schedule and the sensors are on from the start, and work while the containers run. To run a flow by hand, use `make neon` (previous UTC day), `make files`, or the UI. To reload one period, use `make backfill START=2025-01-01 END=2025-01-31`.

### Add a new file

Name it `ad_spend_YYYY-MM.csv`, with the columns `date,campaign_id,impressions,clicks,spend_idr`, and drop it into the `ads` folder in the file browser. The files in `data/ads/` are synthetic.

## How it handles the data

**Both flows**

- **Checks before publishing:** each table is written in a transaction and committed only if its checks pass. If one fails, the old table stays, and the tables that depend on it do not run.
- **Dependencies from SQL:** the asset graph is read from the `from` and `join` clauses in `media_pipeline/sql/`, so it cannot drift from the code.
- **One writer:** DuckDB allows one writer at a time. Dagster queues its runs, and a run from the terminal waits for the lock.

**Flow 1**

- **Incremental loads:** articles, comments and page views are partitioned by day and merged on `id`, so a rerun creates no duplicates. A backfill reads its whole range in one run. Small tables are copied in full.
- **Soft deletes:** a delete sets `deleted_at` but not `updated_at`, so the change date is `GREATEST(updated_at, deleted_at)`.
- **Hard deletes:** every run copies all article ids. Missing articles leave `dim_articles` and are recorded in `cdc_article_hard_deletes`. If more than 10% are missing, the run stops before `dim_articles`, because the source is more likely broken.
- **Author history:** `scd_authors` is SCD Type 2. It cannot be rebuilt from the source, so back up the warehouse if you need it.
- **Duplicates and bots:** repeated page view events are removed in silver, and bot traffic in gold.
- **Privacy:** reader names and emails stay in bronze.
- **Dates:** timestamps are stored in UTC, and calendar dates use WIB.

**Flow 2**

- **Corrections:** marketing corrects a past day by repeating it in a later file. The newest file name wins.
- **Channels:** ad platforms map to the same channels as site traffic. An unknown platform fails a check instead of disappearing.
- **Spend per session:** this divides spend by all sessions of the channel, paid and organic, because the source does not mark paid visits.

## Expected results

With the generated dataset (2016 to 2025):

| Entity | Bronze | Silver | Gold |
|---|---:|---:|---:|
| Articles | 50,000 | 50,000 | 50,000 |
| Page views | 505,000 | 500,000 | 488,770 |
| Comments | 120,000 | 120,000 | 120,000 |
| Users | 30,000 | 30,000 | 30,000 |
| Authors | 406 | 406 | 401 |
| Ad spend rows | 462 | 460 | 6 (monthly) |

Gold merges 6 authors who were registered twice and adds one `Unknown` author.

## Limits

- The sensor starts one run per file change. If that run fails, fix the cause and rerun it from the UI or with `make files`.
- Hard deletes are tracked for articles only. Comments and page views deleted in Neon stay in the warehouse.
- Silver and gold are rebuilt on every run. This takes seconds at this size, but larger data would need incremental models.
- Everything runs on one machine, with `dagster dev` and no login. The ports are open to this computer only.
- Use a read-only Neon role if you can. The pipeline also attaches Neon as read-only.

## Structure

```text
docker-compose.yml          SeaweedFS and Dagster
dagster.yaml                Run queue settings
data/ads/                   Sample CSV files for flow 2
media_pipeline/
  definitions.py            Entry point for Dagster
  neon_to_duckdb.py         Flow 1: assets, checks, job, schedule
  seaweedfs_to_duckdb.py    Flow 2: assets, checks, job, sensors
  sql_assets.py             Turns a SQL file into an asset
  warehouse.py              DuckDB connection, and the checked write
  sql/                      Silver and gold models
tests/                      make test
```
