-- ClickHouse sums no rows to 0, not NULL, unless aggregate_functions_null_for_empty
-- is set.
SELECT
    sum(l_extendedprice) / 7.0 AS avg_yearly
FROM
    {lineitem} AS lineitem,
    {part} AS part
WHERE
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container = 'MED BOX'
    AND l_quantity < (
        SELECT
            0.2 * avg(l_quantity)
        FROM
            {lineitem} AS lineitem
        WHERE
            l_partkey = p_partkey)
SETTINGS aggregate_functions_null_for_empty = 1;
