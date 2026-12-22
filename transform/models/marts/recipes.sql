-- Recipes from the test API, rebuilt from the raw API table on every run.
{{ config(materialized='table') }}

select
    id,
    name,
    cuisine,
    difficulty,
    meal_type,
    calories_per_serving,
    prep_time_minutes,
    cook_time_minutes,
    prep_time_minutes + cook_time_minutes as total_time_minutes,
    rating,
    fetched_at,
    current_timestamp as loaded_at
from {{ source('api', 'api_recipes') }}
