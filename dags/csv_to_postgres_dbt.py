"""CSV + API -> PostgreSQL with dbt v2.

    load_csv ──┬──> replace_load      (dbt model: numbers_replace,     materialized=table)
               └──> incremental_load  (dbt model: numbers_incremental, materialized=incremental)
    load_api ────> recipes_load      (dbt model: recipes,             materialized=table)

The two branches have no dependency on each other, so load_csv and load_api run
in parallel. load_api is plain Python (dbt seeds can only read CSV files): it
pulls https://dummyjson.com/recipes into public_raw.api_recipes, which dbt reads
as the source `api.api_recipes`.

Each task runs `dbt build` for its node, so the tests attached to that node run
in the same step and a failing test fails the task.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

import recipes_api  # dags/recipes_api.py (the DAGs folder is on sys.path)

# DBT_PROJECT_DIR / DBT_PROFILES_DIR / WAREHOUSE_* come from docker-compose.yml.
# Each task gets its own target/log path so the two model tasks can run in parallel.
DBT = (
    'cd "$DBT_PROJECT_DIR" && dbt {cmd} --select {select} '
    "--target-path target/{task} --log-path logs/{task}"
)

with DAG(
    dag_id="csv_to_postgres_dbt",
    description="Load a CSV and a test API into Postgres and build models from them with dbt v2",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # trigger manually from the UI or CLI
    catchup=False,
    tags=["dbt", "postgres", "api", "demo"],
) as dag:
    load_csv = BashOperator(
        task_id="load_csv",
        doc_md="`dbt seed` the CSV into `public_raw.raw_numbers` and test it.",
        bash_command=DBT.format(cmd="build", select="raw_numbers", task="load_csv"),
    )

    replace_load = BashOperator(
        task_id="replace_load",
        doc_md="Rebuild `public_analytics.numbers_replace` from scratch (full replace).",
        bash_command=DBT.format(cmd="build", select="numbers_replace", task="replace_load"),
    )

    incremental_load = BashOperator(
        task_id="incremental_load",
        doc_md="Append only new ids to `public_analytics.numbers_incremental`.",
        bash_command=DBT.format(
            cmd="build", select="numbers_incremental", task="incremental_load"
        ),
    )

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def load_api() -> int:
        """Fetch all recipes from the test API and upsert them into `public_raw.api_recipes`."""
        return recipes_api.run()

    recipes_load = BashOperator(
        task_id="recipes_load",
        doc_md="Test the raw API table, then rebuild `public_analytics.recipes` from it.",
        # source:api+ = the API source's own tests, then everything built on it.
        bash_command=DBT.format(cmd="build", select="source:api+", task="recipes_load"),
    )

    load_csv >> [replace_load, incremental_load]
    load_api() >> recipes_load
