-- Incremental load.
-- First run: builds the full table. Later runs: only rows whose id is newer than
-- the highest id already loaded are inserted. Existing rows (and their
-- loaded_at timestamps) are left alone.
-- https://docs.getdbt.com/docs/build/incremental-strategy?version=2#deleteinsert
{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='delete+insert'
    )
}}

select
    id,
    category,
    column_a,
    column_b,
    column_a + column_b as a_plus_b,
    current_timestamp   as loaded_at
from {{ ref('raw_numbers') }}

{% if is_incremental() %}
where id > (select coalesce(max(id), 0) from {{ this }})
{% endif %}
