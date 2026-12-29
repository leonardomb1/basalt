-- As published but for the outer table's name before its columns in the correlated
-- subquery, which basalt asks for.
SELECT
    s_name,
    s_address
FROM
    {supplier} AS supplier,
    {nation} AS nation
WHERE
    s_suppkey IN (
        SELECT
            ps_suppkey
        FROM
            {partsupp} AS partsupp
        WHERE
            ps_partkey IN (
                SELECT
                    p_partkey
                FROM
                    {part} AS part
                WHERE
                    p_name LIKE 'forest%')
                AND ps_availqty > (
                    SELECT
                        0.5 * sum(l_quantity)
                    FROM
                        {lineitem} AS lineitem
                    WHERE
                        l_partkey = partsupp.ps_partkey
                        AND l_suppkey = partsupp.ps_suppkey
                        AND l_shipdate >= CAST('1994-01-01' AS date)
                        AND l_shipdate < CAST('1995-01-01' AS date)))
            AND s_nationkey = n_nationkey
            AND n_name = 'CANADA'
        ORDER BY
            s_name;
