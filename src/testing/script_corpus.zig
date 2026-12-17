//! Seed scripts and a token dictionary for the lexer, parser and check fuzz
//! harnesses: real basalt statements from the book and the end-to-end tests, each
//! a valid prefix the mutator bends. Paths are bare names, so a mutated script
//! finds no file to read.

pub const corpus = [_][]const u8{
    "SELECT s_name, count(*) AS numwait FROM 'fz_s.csv' s JOIN 'fz_l.csv' l1 ON s.s_suppkey = l1.l_suppkey\n" ++
        "WHERE l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT 1 FROM 'fz_l.csv' l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)\n" ++
        "  AND NOT EXISTS (SELECT 1 FROM 'fz_l.csv' l3 WHERE l3.l_orderkey = l1.l_orderkey)\nGROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100;",
    "SELECT count(*) AS n, sum(running) AS r FROM (SELECT sum(p) OVER (PARTITION BY c ORDER BY d, k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running,\n" ++
        "  lag(p) OVER (PARTITION BY c ORDER BY d) AS prev, row_number() OVER w AS rn FROM 'fz_o.csv' WINDOW w AS (ORDER BY d)) t QUALIFY rn < 3;",
    "SELECT * FROM (SELECT pr, st, tp FROM 'fz_o.csv') t PIVOT (sum(tp) FOR st IN ('F', 'O', 'P')) ORDER BY pr;",
    "SELECT f, s, count(*) AS n FROM 'fz_i.csv' GROUP BY ROLLUP(f, s) HAVING count(*) > 1 ORDER BY f NULLS LAST, s DESC NULLS FIRST;",
    "CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'sql.internal', database = 'totvs');\nPARAM since DATE DEFAULT '2026-01-01';\nPARAM tables JSON;\n" ++
        "LOAD INTO erp.dbo.t USING upsert (id) AS SELECT id, CAST(v AS DECIMAL(20,2)) AS v FROM 'fz_c.csv' WHERE d >= $since;",
    "SELECT * REPLACE (CAST(cep AS STRING) AS cep) EXCLUDE (v), CAST(cep AS STRING) AS c2 FROM 'fz_c.csv' WHERE id = 3000 AND cep LIKE '0%' ESCAPE '!';",
    "WITH j AS (SELECT * FROM 'fz_l.csv' l LEFT JOIN 'fz_r.csv' r USING (id)), k AS (SELECT DISTINCT ON (id) id, v FROM j) SELECT v, v_r FROM j UNION ALL BY NAME SELECT v, NULL AS v_r FROM k;",
    "CREATE FUNCTION copy_to(name STRING) AS BEGIN\n  LOAD INTO IDENTIFIER('fz_' || $name || '.csv') AS SELECT * FROM 'fz_in.csv';\nEND;\nEXPLAIN ANALYZE CALL copy_to('never');\nCALL copy_to('kept');",
    "LET n = 1;\nFOR EACH ROW OF (SELECT name FROM 'fz_names.csv') AS (name STRING) PARALLEL 4 ON ERROR CONTINUE\n  LOAD INTO IDENTIFIER('fz_' || $name || '.csv') AS SELECT * FROM 'fz_in.csv' WHERE CAST(id AS STRING) <> $name;\n" ++
        "  CASE WHEN $name = 'c' THEN LOAD INTO 'fz_c2.csv' AS SELECT id FROM 'fz_in.csv'; ELSE THROW 'no ' || $name; END CASE;\nEND FOR;",
    "PARAM corte INT DEFAULT 25;\nLET peso = 2;\nLET t = TABLE (SELECT id, grp, amt, amt > 3000 AS big FROM 'fz_in.csv' WHERE id % 4 <> 0);\n" ++
        "LOAD INTO 'fz_o.csv' AS SELECT valor > 25 AS f, sum(CASE WHEN valor > $corte THEN $peso ELSE 0 END) AS n, count(*) FILTER (WHERE big) AS b FROM t GROUP BY f ORDER BY f;",
    "SELECT date_add('day', 1, d) AS d1, $$a 'quoted' $$ AS q, $tag$x$tag$ AS r, \"Quoted Name\", x'00ff', 1.5e-3, -7, TRUE AND NOT FALSE, '${x}' AS hole FROM RANGE(1, 10, 2) /* c */ -- tail\nWHERE x BETWEEN 1 AND 3 OR x IN (1, 2) OR x IS NOT NULL;",
    "DELETE FROM 'fz_d.csv' d WHERE NOT EXISTS (SELECT 1 FROM 'fz_b.csv' b WHERE b.EMP = d.IDENTIFIER($t || '_EMPRESA'));\nUPDATE 'fz_d.csv' SET v = v + 1 WHERE id IN (SELECT id FROM 'fz_x.csv');",
    "SELECT a.k, b.v FROM 'fz_a.csv' a ASOF JOIN 'fz_b.csv' b ON a.k = b.k AND a.t >= b.t CROSS JOIN UNNEST([1, 2, 3]) AS u(x) WHERE json_get(a.j, '$.x[0]') = 'y' LIMIT 5 OFFSET 2;",
    "SELECT CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE NULL END AS c, COALESCE(y, z, 0) AS w, x::INT AS i, CAST(t AS TIMESTAMP) AS ts, {'k': 1} AS s, [1, 2][1] AS e FROM 'fz_v.parquet' WITH (header = false, delim = ';');",
    "LOAD INTO 'fz_cdc.parquet' USING changes (id) AS SELECT * FROM 'fz_src.csv' WHERE updated > '$since' ORDER BY updated;\nEXPLAIN SELECT 1;",
};

pub const dict = [_][]const u8{
    "'",        "\"",       "$$",         "$t$",    "$",           "${",        "}",                "(",       ")",        ",",        ";",                             "--",     "/*",      "*/",
    "\n",       " ",        ".",          "::",     "*",           "[",         "]",                "{",       "=",        "<>",       "||",                            "%",      "-",       "e",
    "SELECT ",  "FROM ",    "WHERE ",     "JOIN ",  "ON ",         "GROUP BY ", "ORDER BY ",        "HAVING ", "AS ",      "WITH ",    "UNION ",                        "CASE ",  "WHEN ",   "THEN ",
    "END ",     "ELSE ",    "LOAD INTO ", "USING ", "LET ",        "PARAM ",    "FOR EACH ROW OF ", "END FOR", "CALL ",    "OVER (",   "PARTITION BY ",                 "ROWS ",  "PIVOT (", "UNPIVOT (",
    "EXISTS (", "IN (",     "NOT ",       "NULL",   "IDENTIFIER(", "TABLE (",   "DISTINCT ",        "LIMIT ",  "QUALIFY ", "EXPLAIN ", "CREATE FUNCTION f() AS BEGIN ", "THROW ", "x",       "0",
    "\xff",     "\xc3\xa9",
};
