# Useful tips

See DBT docs
```shell
dbt docs generate
dbt docs serve --project-dir transform
```

Go to Airflow UI after running this repo in dev container
http://localhost:8080/dags/csv_to_postgres_dbt




# dbt v2 + Airflow + PostgreSQL: a minimal transformation pipeline

A small, complete example of a modern ELT setup:

- **Input:** a CSV file with `id, column_a, column_b`
- **Transform:** dbt v2 adds a calculated column, `a_plus_b = column_a + column_b`
- **Two load patterns:** a **replace** (full rebuild) model and an **incremental** (append-only) model
- **Orchestration:** an Airflow 3 DAG with a separate task for each model
- **Destination:** PostgreSQL (official `postgres:17` image)
- **Tests:** dbt data tests on every node, plus pytest for the DAG and the end-to-end load behaviour
- **Dev environment:** Docker Compose, opened as a VS Code dev container

```
 transform/seeds/raw_numbers.csv
            │  dbt seed
            ▼
 public_raw.raw_numbers ──────────────┬───────────────────────────────┐
                                      │                               │
                      dbt model (table)                dbt model (incremental)
                                      ▼                               ▼
          public_analytics.numbers_replace     public_analytics.numbers_incremental
          rebuilt from scratch every run       only new ids appended each run
```

---

## Quick start

### Option A: dev container (recommended)

1. Install Docker Desktop and the VS Code **Dev Containers** extension.
2. Open this folder in VS Code and run **Dev Containers: Reopen in Container**.
3. VS Code starts `postgres` and `airflow` from [docker-compose.yml](docker-compose.yml) and attaches to the Airflow container, where `dbt`, `airflow`, `psql` and `pytest` are all available.
4. Open the Airflow UI at http://localhost:8080. There is no login in this local demo.

> After changing [docker/airflow/Dockerfile](docker/airflow/Dockerfile), run **Dev Containers: Rebuild Container**. VS Code otherwise reattaches to the old container.
>
> The base `apache/airflow:3.4.0` image is a hardened, minimal Debian image without `gzip`. VS Code needs `gzip` to install its server, so the Dockerfile adds it, together with `git`, `ps` and `curl`.

### Option B: plain Docker Compose

```bash
docker compose up -d --build                       # start Postgres + Airflow
docker compose exec airflow bash                   # shell with dbt, airflow, psql, pytest
```

### Run the pipeline

From the Airflow UI, trigger **`csv_to_postgres_dbt`**, or from a shell in the container:

```bash
airflow dags unpause csv_to_postgres_dbt
airflow dags trigger csv_to_postgres_dbt
```

Then look at the results:

```bash
psql -h postgres -U dbt -d warehouse      # password: dbt
select * from public_analytics.numbers_replace;
select * from public_analytics.numbers_incremental;
```

From the host, Postgres is on `localhost:5432` (user `dbt`, password `dbt`, database `warehouse`).

---

## Repository layout

| Path | What it is |
|---|---|
| [.devcontainer/devcontainer.json](.devcontainer/devcontainer.json) | Dev container definition. It reuses the Compose file, so dev and runtime are the same environment. |
| [docker-compose.yml](docker-compose.yml) | `postgres` (official `postgres:17` image) and `airflow` services. |
| [docker/airflow/Dockerfile](docker/airflow/Dockerfile) | `apache/airflow:3.4.0` with dbt v2 (`dbt-oss`) installed in its own virtualenv. |
| [docker/postgres/init.sql](docker/postgres/init.sql) | Creates the `airflow` (metadata) and `warehouse` (destination) databases. |
| [dags/csv_to_postgres_dbt.py](dags/csv_to_postgres_dbt.py) | The Airflow DAG. |
| [transform/](transform/) | The dbt project. |
| [transform/seeds/raw_numbers.csv](transform/seeds/raw_numbers.csv) | The input CSV. |
| [transform/models/marts/numbers_replace.sql](transform/models/marts/numbers_replace.sql) | Replace-load model. |
| [transform/models/marts/numbers_incremental.sql](transform/models/marts/numbers_incremental.sql) | Incremental-load model. |
| [transform/tests/](transform/tests/) | dbt singular tests. |
| [tests/](tests/) | pytest: DAG checks and end-to-end pipeline tests. |

---

## The dbt models

Both models select the same columns and add the calculated column:

```sql
column_a + column_b as a_plus_b,
current_timestamp   as loaded_at
```

`loaded_at` makes the difference between the two load strategies visible in the data.

### Replace load: [numbers_replace.sql](transform/models/marts/numbers_replace.sql)

```sql
{{ config(materialized='table') }}
```

Every run drops and recreates the table from the full source.

- **Pros:** simple, self-healing, and always exactly matches the source.
- **Cons:** cost and runtime grow with total data volume, not with the change.
- **Use it for:** small or medium tables, dimensions, and anything where correctness matters more than cost.

### Incremental load: [numbers_incremental.sql](transform/models/marts/numbers_incremental.sql)

```sql
{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert') }}
...
{% if is_incremental() %}
where id > (select coalesce(max(id), 0) from {{ this }})
{% endif %}
```

- **First run:** builds the whole table.
- **Later runs:** process only rows with an `id` higher than any already loaded. Existing rows, and their `loaded_at`, are left untouched.
- **`unique_key` + `delete+insert`:** makes the load idempotent. If the same ids arrive again, they replace the old rows instead of creating duplicates.
- **`dbt run --full-refresh`:** rebuilds the table from scratch when the logic changes or a backfill is needed.
- **Pros:** cost scales with new data, so it suits large fact or event tables.
- **Cons:** more moving parts. Late-arriving or updated records need a better watermark, such as `updated_at`, and a lookback window.

### See the difference yourself

1. Trigger the DAG and note `loaded_at` in both tables.
2. Append a row to [transform/seeds/raw_numbers.csv](transform/seeds/raw_numbers.csv), for example `6,1,2`.
3. Trigger the DAG again.
   - In `numbers_replace`, **every** row has a new `loaded_at`.
   - In `numbers_incremental`, only row **6** has a new `loaded_at`; rows 1 to 5 are unchanged.

---

## The Airflow DAG

[dags/csv_to_postgres_dbt.py](dags/csv_to_postgres_dbt.py):

```
load_csv ──┬──> replace_load       dbt build --select numbers_replace
           └──> incremental_load   dbt build --select numbers_incremental
```

| Task | Command | What happens |
|---|---|---|
| `load_csv` | `dbt build --select raw_numbers` | Loads the CSV into `public_raw.raw_numbers` and runs its tests. |
| `replace_load` | `dbt build --select numbers_replace` | Rebuilds the replace table and runs its tests. |
| `incremental_load` | `dbt build --select numbers_incremental` | Appends new rows and runs its tests. |

Design choices:

- **One Airflow task per dbt model.** Each load pattern is visible, retryable and monitored on its own, and a failure in one model does not block the other.
- **`dbt build` rather than `dbt run`.** Tests run in the same step as the build, so bad data fails the task instead of reaching consumers.
- **The two model tasks run in parallel.** Each gets its own `--target-path` and `--log-path` so concurrent dbt processes don't overwrite each other's artifacts.
- **Configuration through environment variables.** Connection details come from env vars in [docker-compose.yml](docker-compose.yml), and [transform/profiles.yml](transform/profiles.yml) reads them with `env_var()`. The same project runs unchanged in the dev container, in Airflow and in CI.
- **Separate environments.** dbt runs in its own Python virtualenv inside the Airflow image, so Airflow and dbt dependencies never conflict.

---

## Tests

### dbt data tests (run by `dbt build` and therefore by every Airflow task)

| Where | Test |
|---|---|
| Seed `raw_numbers` | `unique` + `not_null` on `id`; `not_null` on `column_a` and `column_b` ([_seeds.yml](transform/seeds/_seeds.yml)) |
| Both models | `unique` + `not_null` on `id`; `not_null` on the inputs and on `a_plus_b` ([_models.yml](transform/models/marts/_models.yml)) |
| Both models | Singular tests that fail if any row has `a_plus_b <> column_a + column_b` ([transform/tests/](transform/tests/)) |

Run them by hand:

```bash
cd transform
dbt build        # seed, models and all tests
dbt test         # tests only
```

### pytest (`tests/`)

```bash
pytest tests -v
```

- [tests/test_dag.py](tests/test_dag.py) checks that the DAG imports without errors, has the three expected tasks, and that both model tasks depend on `load_csv` and each selects the right dbt node.
- [tests/test_pipeline.py](tests/test_pipeline.py) runs end to end against the real Postgres, in an isolated `pytest_*` schema on a temporary copy of the project:
  1. The first run loads every row, and `a_plus_b` is correct.
  2. After new rows are appended, **replace** rewrites every row (all `loaded_at` values move forward), while **incremental** leaves existing rows byte-for-byte identical and inserts only the new ids.
  3. `--full-refresh` rebuilds the incremental model from scratch.

Current result: **7 passed**, and the DAG completes successfully in Airflow.

---

## dbt v2 notes and caveats

dbt v2 is the Rust rewrite of dbt, formerly the "Fusion" engine. It ships as a single binary, and adapters are built in, so there is no `dbt-postgres` package to install. This project uses the Apache-2.0 `dbt-oss` distribution.

Things worth knowing, found while building this:

- **Postgres is an experimental adapter in dbt 2.0.11.** It has to be enabled with `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true`; Compose sets this. The officially supported adapters are Snowflake, BigQuery, Databricks, Redshift, DuckDB, Salesforce and ClickHouse.
- **dbt unit tests (`unit_tests:`) don't work on Postgres yet.** dbt panics with `not yet implemented: PostgreSQL's list_relations_schemas`. The calculation and the incremental logic are covered by the pytest integration tests instead. On a supported warehouse, the natural next step is a dbt unit test that overrides `is_incremental()` to check the incremental filter.
- **The Postgres driver needs the system `libpq` library.** The Airflow image installs `libpq5`. On macOS without `libpq`, the dbt binary crashed when connecting, so run dbt inside the container.
- **Static analysis.** dbt v2 compiles and type-checks SQL before running it, so errors surface at parse time rather than in the warehouse.

## Production considerations

This is a local demo. To go to production:

- Use real secrets management (Airflow connections or a secrets backend), not passwords in Compose.
- Switch the Airflow executor to Celery or Kubernetes, and turn authentication back on.
- Replace the CSV seed with a real ingestion step: an object-store landing zone plus a source and `COPY`, or an EL tool. dbt seeds are meant for small, static reference data.
- Base the incremental watermark on `updated_at` with a lookback window, and use `merge` for upserts.
- Run `dbt build` and `pytest` in CI on every pull request, against an ephemeral schema, as `test_pipeline.py` already does.
- Consider Cosmos (`astronomer-cosmos`) to turn each dbt node into its own Airflow task automatically as the project grows.

## Clean up

```bash
docker compose down        # stop
docker compose down -v     # stop and delete the Postgres data
```
