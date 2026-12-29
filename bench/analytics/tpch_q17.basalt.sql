-- As published but for the outer table's name before its columns in the correlated
-- subquery, which basalt asks for.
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
            l_partkey = part.p_partkey);
