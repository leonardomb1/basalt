-- TPC-H Q18, large volume customer, as published, with its validation parameters.
SELECT
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice,
    sum(l_quantity)
FROM
    {customer} AS customer,
    {orders} AS orders,
    {lineitem} AS lineitem
WHERE
    o_orderkey IN (
        SELECT
            l_orderkey
        FROM
            {lineitem} AS lineitem
        GROUP BY
            l_orderkey
        HAVING
            sum(l_quantity) > 300)
    AND c_custkey = o_custkey
    AND o_orderkey = l_orderkey
GROUP BY
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice
ORDER BY
    o_totalprice DESC,
    o_orderdate
LIMIT 100;
