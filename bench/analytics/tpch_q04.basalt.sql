-- As published but for the outer table's name before its columns in the correlated
-- subquery, which basalt asks for.
SELECT
    o_orderpriority,
    count(*) AS order_count
FROM
    {orders} AS orders
WHERE
    o_orderdate >= CAST('1993-07-01' AS date)
    AND o_orderdate < CAST('1993-10-01' AS date)
    AND EXISTS (
        SELECT
            *
        FROM
            {lineitem} AS lineitem
        WHERE
            l_orderkey = orders.o_orderkey
            AND l_commitdate < l_receiptdate)
GROUP BY
    o_orderpriority
ORDER BY
    o_orderpriority;
