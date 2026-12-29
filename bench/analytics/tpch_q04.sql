-- TPC-H Q4, order priority checking, as published, with its validation parameters.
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
            l_orderkey = o_orderkey
            AND l_commitdate < l_receiptdate)
GROUP BY
    o_orderpriority
ORDER BY
    o_orderpriority;
