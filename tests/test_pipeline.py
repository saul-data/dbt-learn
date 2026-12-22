"""End-to-end tests: run dbt v2 against the real Postgres and check the results.

Runs in an isolated schema (WAREHOUSE_SCHEMA=pytest) on a temporary copy of the dbt
project, so it never touches the demo tables or the real CSV.
"""

import csv
import os
import shutil
import subprocess
import sys
from pathlib import Path

import psycopg2
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
import recipes_api  # noqa: E402

PROJECT = Path(os.environ.get("DBT_PROJECT_DIR", Path(__file__).resolve().parents[1] / "transform"))
SCHEMA = "pytest"
RAW, ANALYTICS = f"{SCHEMA}_raw", f"{SCHEMA}_analytics"


def connect():
    return psycopg2.connect(
        host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        port=os.environ.get("WAREHOUSE_PORT", "5432"),
        user=os.environ.get("WAREHOUSE_USER", "dbt"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "dbt"),
        dbname=os.environ.get("WAREHOUSE_DB", "warehouse"),
    )


def query(sql):
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def drop_test_schemas():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"drop schema if exists {RAW} cascade; drop schema if exists {ANALYTICS} cascade;")


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    """A throwaway copy of the dbt project plus a helper to run dbt in it."""
    try:
        query("select 1")
    except psycopg2.OperationalError as exc:
        pytest.skip(f"warehouse not reachable: {exc}")

    work = tmp_path_factory.mktemp("transform")
    for item in ("dbt_project.yml", "profiles.yml", "models", "seeds", "tests"):
        src = PROJECT / item
        (shutil.copytree if src.is_dir() else shutil.copy)(src, work / item)

    env = {**os.environ, "WAREHOUSE_SCHEMA": SCHEMA, "DBT_ALLOW_EXPERIMENTAL_ADAPTERS": "true"}

    def dbt(*args):
        result = subprocess.run(
            ["dbt", *args, "--project-dir", str(work), "--profiles-dir", str(work)],
            env=env, capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result

    drop_test_schemas()
    # Stand-in for the API task (no internet needed): the recipes source must exist
    # before `dbt build` runs the models on top of it.
    conn = connect()
    try:
        recipes_api.load_recipes(conn, FAKE_RECIPES, schema=RAW)
    finally:
        conn.close()
    yield work, dbt
    drop_test_schemas()


FAKE_RECIPES = [
    {"id": 1, "name": "Test Soup", "cuisine": "Test", "difficulty": "Easy",
     "mealType": ["Lunch", "Dinner"], "caloriesPerServing": 200,
     "prepTimeMinutes": 10, "cookTimeMinutes": 25, "rating": 4.5},
    {"id": 2, "name": "Test Salad", "mealType": [], "prepTimeMinutes": 5, "cookTimeMinutes": 0},
]


def append_rows(work, rows):
    with open(work / "seeds" / "raw_numbers.csv", "a", newline="") as f:
        csv.writer(f).writerows(rows)


def snapshot(table):
    return {r[0]: r[1:] for r in query(
        f"select id, column_a, column_b, a_plus_b, loaded_at from {ANALYTICS}.{table} order by id"
    )}


def test_first_run_loads_all_rows_with_calculated_column(project):
    work, dbt = project
    dbt("build")  # seed + both models + all data tests

    source_rows = query(f"select count(*) from {RAW}.raw_numbers")[0][0]
    for table in ("numbers_replace", "numbers_incremental"):
        rows = snapshot(table)
        assert len(rows) == source_rows
        for a, b, a_plus_b, _ in rows.values():
            assert a_plus_b == a + b


def test_api_source_builds_recipes_model(project):
    rows = query(
        f"select id, meal_type, total_time_minutes from {ANALYTICS}.recipes order by id"
    )
    assert rows == [(1, "Lunch, Dinner", 35), (2, "", 5)]


def test_api_load_upserts(project):
    """Re-loading updates existing ids in place, adds new ones, keeps missing ones."""
    def raw_recipes():
        return {r[0]: r[1:] for r in query(
            f"select id, name, fetched_at from {RAW}.{recipes_api.TABLE} order by id"
        )}

    before = raw_recipes()
    conn = connect()
    try:
        recipes_api.load_recipes(conn, [
            {**FAKE_RECIPES[0], "name": "Test Soup v2"},   # existing id -> updated
            {"id": 3, "name": "Test Stew"},                # new id -> inserted
        ], schema=RAW)                                     # id 2 not sent -> kept
    finally:
        conn.close()
    after = raw_recipes()

    assert sorted(after) == [1, 2, 3]
    assert after[1][0] == "Test Soup v2"
    assert after[1][1] > before[1][1]       # updated row got a new fetched_at
    assert after[2] == before[2]            # untouched row unchanged
    assert after[3][0] == "Test Stew"


def test_second_run_replace_rebuilds_but_incremental_only_appends(project):
    work, dbt = project
    replace_before = snapshot("numbers_replace")
    incremental_before = snapshot("numbers_incremental")

    append_rows(work, [[1001, "chicken", 7, 8], [1002, "fish", -1, 1]])
    dbt("build")

    replace_after = snapshot("numbers_replace")
    incremental_after = snapshot("numbers_incremental")

    # Both tables now hold the new rows, calculated correctly.
    for after in (replace_after, incremental_after):
        assert after[1001][2] == 15
        assert after[1002][2] == 0
        assert len(after) == len(replace_before) + 2

    # Replace: every row was rewritten, so every loaded_at moved forward.
    assert all(replace_after[i][3] > replace_before[i][3] for i in replace_before)

    # Incremental: existing rows were left untouched.
    assert all(incremental_after[i] == incremental_before[i] for i in incremental_before)
    # ...and only the new rows got a new load time.
    assert incremental_after[1001][3] > max(r[3] for r in incremental_before.values())


def test_full_refresh_rebuilds_incremental_model(project):
    work, dbt = project
    before = snapshot("numbers_incremental")
    dbt("run", "--select", "numbers_incremental", "--full-refresh")
    after = snapshot("numbers_incremental")
    assert after.keys() == before.keys()
    assert all(after[i][3] > before[i][3] for i in before)
