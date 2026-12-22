-- Replace (full refresh) load.
-- Every run drops and rebuilds the whole table from the source CSV.
{{ config(materialized='table') }}

select
    id,
    category,
    column_a,
    column_b,
    column_a + column_b as a_plus_b,
    current_timestamp   as loaded_at
from {{ ref('raw_numbers') }}
