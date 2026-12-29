-- TPC-H Q11, important stock identification, as published, with its validation parameters, the
-- fraction for the scale the data is at.
SELECT
    ps_partkey,
    sum(ps_supplycost * ps_availqty) AS value
FROM
    {partsupp} AS partsupp,
    {supplier} AS supplier,
    {nation} AS nation
WHERE
    ps_suppkey = s_suppkey
    AND s_nationkey = n_nationkey
    AND n_name = 'GERMANY'
GROUP BY
    ps_partkey
HAVING
    sum(ps_supplycost * ps_availqty) > (
        SELECT
            sum(ps_supplycost * ps_availqty) * {fraction}
        FROM
            {partsupp} AS partsupp,
            {supplier} AS supplier,
            {nation} AS nation
        WHERE
            ps_suppkey = s_suppkey
            AND s_nationkey = n_nationkey
            AND n_name = 'GERMANY')
ORDER BY
    value DESC;
