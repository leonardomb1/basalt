-- ClickHouse fills an outer join's missing side with defaults, not NULL, unless
-- join_use_nulls is set.
SELECT
    c_count,
    count(*) AS custdist
FROM (
    SELECT
        c_custkey,
        count(o_orderkey)
    FROM
        {customer} AS customer
    LEFT OUTER JOIN {orders} AS orders ON c_custkey = o_custkey
    AND o_comment NOT LIKE '%special%requests%'
GROUP BY
    c_custkey) AS c_orders (c_custkey,
        c_count)
GROUP BY
    c_count
ORDER BY
    custdist DESC,
    c_count DESC
SETTINGS join_use_nulls = 1;
