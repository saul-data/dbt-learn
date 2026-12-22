"""Fetch recipes from the DummyJSON test API and load them into Postgres.

This is the API counterpart of the CSV seed: dbt seeds can only read CSV files in
the repo, so pulling from an API happens in Python, and dbt then reads the loaded
table as a source (see transform/models/sources.yml).

Each run upserts on `id`, in one transaction: new recipes are inserted, recipes
already in the table are updated in place, and rows the API no longer returns
are kept.
"""

import os

import psycopg2
import requests

API_URL = "https://dummyjson.com/recipes"
TABLE = "api_recipes"
FIELDS = (
    "id", "name", "cuisine", "difficulty", "mealType",
    "caloriesPerServing", "prepTimeMinutes", "cookTimeMinutes", "rating",
)


def raw_schema() -> str:
    """Same naming dbt uses for the seed: <target schema>_raw."""
    return f"{os.environ.get('WAREHOUSE_SCHEMA', 'public')}_raw"


def connect():
    return psycopg2.connect(
        host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        port=os.environ.get("WAREHOUSE_PORT", "5432"),
        user=os.environ.get("WAREHOUSE_USER", "dbt"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "dbt"),
        dbname=os.environ.get("WAREHOUSE_DB", "warehouse"),
    )


def fetch_recipes() -> list[dict]:
    """All recipes from the API (limit=0 means no paging)."""
    resp = requests.get(API_URL, params={"limit": 0, "select": ",".join(FIELDS)}, timeout=30)
    resp.raise_for_status()
    return resp.json()["recipes"]


def load_recipes(conn, recipes: list[dict], schema: str | None = None) -> int:
    """Upsert `recipes` into the raw table, keyed on id. Returns the rows sent."""
    schema = schema or raw_schema()
    rows = [
        (
            r["id"], r["name"], r.get("cuisine"), r.get("difficulty"),
            ", ".join(r.get("mealType") or []),
            r.get("caloriesPerServing"), r.get("prepTimeMinutes"),
            r.get("cookTimeMinutes"), r.get("rating"),
        )
        for r in recipes
    ]
    with conn, conn.cursor() as cur:
        cur.execute(f"create schema if not exists {schema}")
        cur.execute(f"""
            create table if not exists {schema}.{TABLE} (
                id                   integer primary key,
                name                 text not null,
                cuisine              text,
                difficulty           text,
                meal_type            text,
                calories_per_serving integer,
                prep_time_minutes    integer,
                cook_time_minutes    integer,
                rating               numeric(3, 1),
                fetched_at           timestamptz not null default now()
            )
        """)
        cur.executemany(
            f"""insert into {schema}.{TABLE}
                (id, name, cuisine, difficulty, meal_type, calories_per_serving,
                 prep_time_minutes, cook_time_minutes, rating)
                values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (id) do update set
                    name                 = excluded.name,
                    cuisine              = excluded.cuisine,
                    difficulty           = excluded.difficulty,
                    meal_type            = excluded.meal_type,
                    calories_per_serving = excluded.calories_per_serving,
                    prep_time_minutes    = excluded.prep_time_minutes,
                    cook_time_minutes    = excluded.cook_time_minutes,
                    rating               = excluded.rating,
                    fetched_at           = now()""",
            rows,
        )
    return len(rows)


def run() -> int:
    """Entry point for the Airflow task."""
    recipes = fetch_recipes()
    conn = connect()
    try:
        count = load_recipes(conn, recipes)
    finally:
        conn.close()
    print(f"Upserted {count} recipes into {raw_schema()}.{TABLE}")
    return count
