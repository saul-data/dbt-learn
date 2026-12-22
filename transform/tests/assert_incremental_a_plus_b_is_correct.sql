-- Singular data test: returns any row where the calculated column is wrong.
-- The test passes when this query returns zero rows.
select id, column_a, column_b, a_plus_b
from {{ ref('numbers_incremental') }}
where a_plus_b <> column_a + column_b
