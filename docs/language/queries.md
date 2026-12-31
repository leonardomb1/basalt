# Queries

A query is a `SELECT`, with `WITH` bindings ahead of it if it needs them. On its
own it prints its rows; after `LOAD INTO … AS` it writes them ([LOAD INTO](load-into.md)).

```sql
WITH pedidos AS (                          -- CTE = named binding
  SELECT filial, num, valor, obra
  FROM erp.dbo.SC5010
  WHERE D_E_L_E_T_ <> '*' AND valor > 0    -- translated into the source's query
), obras AS (                              -- a join's right side is a CTE
  SELECT codigo_obra, nome_obra FROM erp.dbo.obras
)
SELECT p.filial, p.num, o.nome_obra
FROM pedidos p
LEFT JOIN obras o ON p.obra = o.codigo_obra
ORDER BY p.num DESC
LIMIT 100 OFFSET 20;
```

A CTE streams: each reference to it reads its sources again, narrowed to what that
reference takes, and one that aggregates runs once into memory first. A CTE that
CTEs above it would read more than 64 times between them (each reading the one
below twice, seven levels deep) is refused with a message; hold it in a table `LET`
([Scripts](scripts.md)) and read that. A chain of CTEs nested deeper than the stack
holds, tens of thousands of levels, fails with a message too.

## Operators

| clause | plan stage |
|--------|-----------|
| `WHERE <expr>` | filter; one that is FALSE or NULL whatever the row holds — reading no column, as `WHERE false`, `WHERE 1 = 0 AND id > 3` or `WHERE $full` with `full` false — is followed by a `LIMIT 0`, so the source is opened for its columns and never read, and a global aggregate past it still gives its one row. [Parts known before a row is read](#conditions-settled-before-the-read) are settled first |
| `SELECT a, expr AS x` | projection |
| `SELECT * EXCLUDE (a, b)` / `EXCEPT` | all-but projection |
| `SELECT * RENAME (a AS b)` | rename projection |
| `SELECT * REPLACE (upper(b) AS b)` | every column in its place, `b` holding the expression's value |
| `COUNT(*) / SUM / AVG / MIN / MAX ... GROUP BY k` | aggregate (every other item must be a group key, aliased or not, an expression whose columns are all covered by grouping keys or grouping expressions it repeats (`lower(upper(g))` under `GROUP BY upper(g)`; see [Aggregates](aggregates.md)), or a plan-time constant; a `GROUP BY` with no aggregate in `SELECT` or `HAVING` and no window function is refused — use `SELECT DISTINCT`). A numeric aggregate refuses a non-numeric argument at plan time, and casts text per row — so a CSV column read as text still sums, and text that is not a number fails the run. `SUM` over text is exact ([Aggregates](aggregates.md)): an `INT`, or a `DECIMAL(38, s)` when the column's sampled values show `s` decimal places; `AVG` over text is a `FLOAT` |
| `count(*)`, `count(x)` | aggregate — the rows, or the values of `x` that are not null, as an `INT`; `0` for no rows |
| `sum(x)` | aggregate — the total of the values that are not null: an `INT` over ints, an exact `DECIMAL(38, s)` over decimals, a `FLOAT` over floats |
| `avg(x)` | aggregate — the mean of the values that are not null, a `FLOAT` |
| `min(x)`, `max(x)` | aggregate — the least or greatest value that is not null, of `x`'s type |
| `ROUND(AVG(x), 2)`, `SUM(a)/COUNT(*)` | an aggregate inside an expression: the calls are computed by the aggregate, the arithmetic around them by a projection after it (over an INT `a`, `SUM(a)/COUNT(*)` is integer division, as in PostgreSQL) |
| `COUNT(DISTINCT x)` | aggregate — combines freely with other aggregates; ignores nulls |
| `MEDIAN(x)` | aggregate — a float; the mean of the two middle values on an even count; ignores nulls. A NaN orders above every number, as in `ORDER BY` and Postgres, so it is the median only when the middle falls on one. Holds every value of the group until the end, so it is the one aggregate that is not O(1) per group. Engine-side only (never pushed down) |
| `count_if(cond)` | aggregate — the rows where `cond` is true, as an `INT`; `0` for no rows, never null |
| `bool_and(cond)` / `bool_or(cond)` | aggregate — whether `cond` held for every row / for any row; nulls ignored, null when the group has no non-null value |
| `bit_and(x)` / `bit_or(x)` / `bit_xor(x)` | aggregate — the bitwise fold of an `INT` column; nulls ignored, null when there is nothing to fold |
| `var_samp(x)` / `var_pop(x)`, `stddev_samp(x)` / `stddev_pop(x)` | aggregate — the sample and population variance and standard deviation, as floats; nulls ignored. `variance` and `stddev` are the **sample** ones, as in Postgres, DuckDB, Trino and SQL Server (MySQL and StarRocks read them as population). A sample statistic of fewer than two values is null; a population one of a single value is `0` |
| `corr(y, x)`, `covar_pop(y, x)`, `covar_samp(y, x)` | aggregate — the correlation and covariances of the pairs where both values are present, as floats. `corr` is null when either value does not vary |
| `regr_slope(y, x)`, `regr_intercept(y, x)`, `regr_r2(y, x)`, `regr_count(y, x)`, `regr_avgx`, `regr_avgy`, `regr_sxx`, `regr_syy`, `regr_sxy` | aggregate — the least-squares line of `y` on `x` over the complete pairs, as in PostgreSQL: slope and intercept null when `x` does not vary, `regr_r2` 1 when only `y` is constant |
| `weighted_avg(x, weight)`, `geomean(x)` | aggregate — the weighted mean over complete pairs, and the geometric mean, null when any value is not positive |
| `skewness(x)`, `kurtosis(x)` | aggregate — the sample skewness (adjusted Fisher-Pearson) and excess kurtosis, as DuckDB, Excel and pandas give them; null below 3 and 4 values, or when every value is the same |
| `product(x)` | aggregate — the values multiplied, a float |
| `mode(x)`, `entropy(x)` | aggregate — the most frequent value (the least of those tied, so input order never shows) and the entropy of the values' shares in nats. Like `MEDIAN`, they hold the group's values to the end; not over a window |

| `SUM(x) FILTER (WHERE cond)` | any aggregate over only the rows where `cond` holds — under `GROUP BY`, over the whole table or over a window; see [Aggregates](aggregates.md#filter) |
| `f(...) OVER (PARTITION BY .. ORDER BY .. [frame])` | window — a value per row from its partition and frame, anywhere in a `SELECT` item; see [Window functions](windows.md) |
| `HAVING <expr>` | filter after the aggregate; aggregate calls in it refer to the columns it produced, including ones the `SELECT` list never asked for |
| `ORDER BY a DESC, b` | sort — by columns, expressions (`ORDER BY x - 1`, `ORDER BY upper(s)`) or positions (`ORDER BY 2`). A null sorts as larger than every value, as in Postgres: last ascending, first under `DESC`; `NULLS FIRST` / `NULLS LAST` after a key places them either way (`ORDER BY ts DESC NULLS LAST`) |
| `LIMIT n [OFFSET m]` | limit — `n` and `m` are constants: an integer, a `$param`, a `LET`, a loop variable, a scalar subquery or an expression of them (`LIMIT $page_size OFFSET ($page - 1) * $page_size`), evaluated once before the query runs; a column is refused, and so is a negative value; a fraction rounds to a whole number as PostgreSQL rounds it (`LIMIT 2.5` is 3, an exact number rounding half away from zero, a float to the nearest even), and text must spell a whole number. `LIMIT ALL` and `LIMIT NULL` are no limit, `OFFSET` may come first or stand alone, and the standard spelling `OFFSET m ROWS FETCH FIRST n ROWS ONLY` (`NEXT` for `FIRST`, `ROW` for `ROWS`, `n` 1 when left out) means the same. `ORDER BY k LIMIT n WITH TIES` or `FETCH FIRST n ROWS WITH TIES` also keeps the rows tied with the last by the `ORDER BY` keys, and takes no `OFFSET` |
| `SELECT * EXCEPT (a, b)` / `EXCLUDE` | every column but those; a name not present is ignored, so one list serves tables that differ. A local file or a database table read for it leaves those columns unread, unless a filter or another item of the select reads them, so `SELECT DISTINCT * EXCEPT (id)` reads no `id` and a bad value in an excepted column fails nothing. Right after a union (`EACH TABLE OF`, `UNION ALL BY NAME`) the names are dropped *before* the branches are reconciled, so a column one table carries with an incompatible type can be excepted instead of failing the load. A name may be `IDENTIFIER(<expr>)` — a `$param` or loop variable rendered at run time, `'a, b'` excluding both and `''` nothing |
| `SELECT * REPLACE (upper(b) AS b, x * 2 AS x)` | every column, each one named holding its expression's value in its own place, under its own name, as DuckDB and BigQuery have it; the expressions read the input's columns (`x * 2` the input `x`) and may hold a window function or a scalar subquery. It follows `* EXCEPT (..)` (`* EXCEPT (id) REPLACE (..)`), not `* RENAME`; a name `*` does not hand on, or one replaced twice, is refused by `check`. A `DISTINCT` and an `ORDER BY` see the replaced values (`ORDER BY upper(b)` sorts by the new `b`) |
| `SELECT DISTINCT` / `DISTINCT ON (a, b)` | distinct — under a plain `DISTINCT` an `ORDER BY` column must be one the SELECT list outputs (`SELECT DISTINCT g … ORDER BY v` is refused, as in SQL); `ON` keys are input columns: they need not be in the SELECT list, and may be ones it renames (`DISTINCT ON (grp) grp AS k`). `DISTINCT ON` keeps the first row per key in `ORDER BY` order when there is one (`ORDER BY k, ts DESC` keeps the latest), else the first in input order |
| `(SELECT ...) AS v(a, b)`, `WITH v(a, b) AS (...)` | a column list renames the query's first columns in order, as SQL's does (`(VALUES (1, 'x')) AS v(id, name)`); the query's columns must be known as written, so a SELECT list with `*` takes aliases in it instead |
| `VALUES (1, 'a'), (2, 'b')` | a table written row by row, wherever a query goes: alone, in `FROM (VALUES ...) v`, a CTE, a `UNION ALL` branch, an `INSERT INTO t (a, b) VALUES ...`. Its columns are `column1`, `column2`, … as in PostgreSQL; each row holds as many values, and their types meet as a `UNION`'s do |
| `CROSS JOIN UNNEST(SPLIT(tags, ',')) AS tag` | explode (also `UNNEST(col)`, and `t.col` for a table's column); the delimiter cannot be empty. The value split may be any expression (`SPLIT(lower(trim(tags)), ',')`), which keeps the columns it reads; a column split in place is replaced by its pieces. `AS t(tag)`, SQL's table alias with its one column, names the column `tag`, which `t.tag` reads too |
| `CROSS JOIN UNNEST(tags) AS tag` | a `LIST` column: one row per element, typed as the list's element; a `MAP` gives its entries (`tag.key`, `tag.value`); a NULL or empty list gives no rows |
| `CROSS JOIN UNNEST(text_chunks(body, 1000, 200)) AS c` | a function's list, computed per row and exploded as a column's is: any call that returns a `LIST` (`text_chunks`, `list_filter(...)`); without `AS` its column is named `unnest`. A `WHERE` condition that names none of an `UNNEST`'s columns is applied before it, so the list is computed only for the rows it keeps |
| `CROSS JOIN UNNEST(JSON_EACH(tags)) AS tag` | explode a JSON array: one row per element — strings unquoted, objects and arrays as JSON text, a JSON `null` as null. A null or `null` cell gives no rows; an object or scalar is an error. The array may be any expression (`JSON_EACH(json_get(doc, 'items'))`, a literal `'[1,2]'`) |
| `[INNER\|LEFT [OUTER]\|RIGHT [OUTER]\|FULL [OUTER]\|CROSS\|SEMI\|ANTI] JOIN <source> [AS] x ON a = b [AND ...]` | join — the right side a CTE, `(SELECT ...)`, table function, path or connection table; `JOIN LATERAL f(x.col)` passes a column to a table function ([user functions](user-functions.md)), and one whose body reads an http connection is called per row ([HTTP APIs](../connectors/http.md#calling-a-function-per-row)); `FROM a, b` is `FROM a CROSS JOIN b` (and `FROM t, UNNEST(...)` a `CROSS JOIN UNNEST`), its `WHERE a.k = b.k` the join's key; see [Joins](joins.md) |
| `ASOF [LEFT [OUTER]] JOIN <source> [AS] x ON a.k = x.k AND a.t >= x.t` | each left row with the one right row of equal `=` keys nearest it by the one inequality (`>=`: the row in effect at `a.t`; `>`, `<=`, `<` likewise), or none — dropped, or under `LEFT` kept with the right side null; `USING (k, t)` takes its last column as `>=`; see [ASOF JOIN](joins.md#asof-join) |

The pair statistics, `weighted_avg` and `geomean` are written over the stable
variance and the mean: the covariance is `(var(x + y) - var(x) - var(y)) / 2`,
exact to about the float epsilon times the variances, so only two values whose
spreads differ by many orders of magnitude lose precision. Every one of them, like
the variance, takes `FILTER (WHERE ...)` and `OVER (...)`, runs on lanes and
spills.

Row order without `ORDER BY` is not defined in SQL, and `GROUP BY` returns groups
in hash-partition order; at `-j` above 1, groups whose aggregates are all exact
(counts, integer and decimal sums, `MIN`/`MAX`) can come in another order within a
partition from one run to the next, their values the same. A pipeline that only filters, projects or joins keeps the
source's order at any `-j` — to the terminal, a CSV, a parquet or an Arrow file —
so the same run writes the same rows in the same order; lanes still read in
parallel, and their output is put back in order before it is written. A parquet
file's row groups follow those lanes' units (each lane encodes its own), so its
layout, not its rows, can differ from a `-j 1` run. Loading into a database table
does not order its rows (a table has none). `DISTINCT` keeps the first row per
key in input order at any `-j`. Add `ORDER BY` whenever the order is part of
the answer.

A `LIMIT` without `ORDER BY` gives the first rows in that order, and ends the read once it
has them: past a filter or a join it starts on one lane and brings in more while rows are
still missing, so a filter that few rows pass is read on all of them. A kernel's `max_rows`
and `max_bytes` end a read the same way.

An `ORDER BY` whose input passes `--op-memory` sorts it in pieces: each piece is
written as a sorted run to the scratch directory and the runs are merged as rows
are read out. A piece counts its rows and what ordering them takes (the sort keys
laid end to end and their radix records, often as much again as short rows), so a
sort keeps to about `--op-memory` and the last piece is merged from where it is held. Over a local file at `-j` above 1 every lane holds the rows it reads
and spills past its share of `--op-memory`. The result is the same, ties included
and in input order at every `-j`, and the disk it takes is bounded by
`--spill-cap` ([Spilling to disk](../tools/cli.md#spilling-to-disk)).

A `GROUP BY` or `DISTINCT` whose keys outgrow `--op-memory` spills to disk the
same way. The rows are the same — `DISTINCT ON` still keeps the first row per
key — but their order without `ORDER BY` is not that of an in-memory run.

## Conditions settled before the read

A part of a `WHERE` whose value is known before a row is read, one of literals,
PARAMs, LETs and `now()` alone, is worked out once a statement, and what it settles
goes: with `$m` at 7, `$m = 0 OR city = $m` is `city = 7`, sent to a database and
skipping row groups as if written so. With `$m` at 0 no filter is left at all.

```sql
PARAM m INT DEFAULT 7;
LET role = 'clerk';
CREATE FUNCTION sees(c) AS $role = 'admin' OR c = $m;
CREATE VIEW seen AS SELECT * FROM (VALUES (1, 7), (2, 9)) AS t(id, city) WHERE sees(city);
SELECT id FROM seen WHERE CASE WHEN $role = 'auditor' THEN false ELSE id < 10 END;
```

This holds for `AND`, `OR`, `NOT`, `CASE` and `IF`, in a view, a CTE and a function
alike, and for a subquery under the `OR`: `$role = 'admin' OR city IN (SELECT …)` for
anyone but an admin is the semi join it would be alone. The rows are those of the
condition as written, NULL included. So are its failures: conditions run left to
right and stop once settled, so a part goes unread only where it would have been, or
where it cannot fail. The one exception is a top-level `AND` with a part known to be
FALSE or NULL, which reads no row whatever stands before it. `EXPLAIN` shows the
condition that is left.

A view's or a CTE's own filter runs before what its reader asks of the rows, so a
reader's `CAST` never meets, and never fails on, a row the view hides.

## Naming, `GROUP BY` and `ORDER BY`

A plain column keeps its own name, as written in the source (`SELECT MyCol`
is `MyCol`). A computed `SELECT` item does not need `AS`; without one its name
is basalt's choice, since SQL leaves it to the implementation: the text of its
expression with its tokens lowercased and run together, no spaces — `COUNT(*)`
becomes `count(*)`, `ClientIP - 1` becomes `clientip-1`, `CAST(x AS VARCHAR)`
becomes `cast(xasvarchar)` and `$p + 1` becomes `p+1` (a `$name` without its
`$`). A string literal keeps its quotes and its case, so `upper('cat')` and
`upper(cat)` are two names. A number keeps its digits (`1.50`). An explicit
alias always wins, and is the way to give a computed column a name you rely on.

A result may repeat a name, as SQL allows: `SELECT a, a` and two unaliased
`COUNT(*)` print two columns of the same name. `ORDER BY` or `GROUP BY` on such
a name is ambiguous and refused, unless every item of that name is the same
expression (`SELECT x AS a, x AS a ... ORDER BY a`). A CTE, derived table or
subquery may repeat a name too, and so may a CSV header: `*` over it passes both
columns through, and only a reference to the repeated name is refused, as
ambiguous (`SELECT a FROM (SELECT x AS a, y AS a FROM t) d`). A `LOAD INTO`
target, file or table, takes each column by its name, so there a repeat is
refused, naming it, whether written in the SELECT list or brought in by `*`.
Two plain columns of the same name from a join's two sides are not a repeat:
the later is named `_r` — see [Joins](joins.md).

A bare name in `GROUP BY` is an input column first, as in SQL, and a SELECT
item's alias only when no input column has that name: `SELECT upper(g) AS g,
COUNT(*) ... GROUP BY g` groups by the column `g`, and so does `SELECT g,
upper(g) AS g ... GROUP BY g`. `ORDER BY` reads a bare name the other way round,
as the output column first (`SELECT -v AS v ... ORDER BY v` sorts by `-v`). The
parser does not see a file's or table's columns, so an alias whose expression does
not read a column of its own name (`SELECT g AS v ... GROUP BY v`) is taken as the
alias even when the input has a column `v`, where SQL would group by that column —
give such an alias another name. Two cases follow SQL: the alias of a constant
(`SELECT 'all' AS region, SUM(v) ... GROUP BY region`), and one beside the column it
shows (`SELECT g AS v ... GROUP BY g, v`); in a `GROUPING SETS`, `ROLLUP` or `CUBE`
the second is the column alone, and refused when there is none.

A `SELECT` item may read the alias of an item before it, and `WHERE` that of any item
that is no aggregate or window, so an expression is written once:

```sql
SELECT id, amount * 0.1 AS tax, amount + tax AS total
FROM 'orders.parquet'
WHERE total > 100;
```

A column of the input comes first, as DuckDB has it: over a file with a column `tax`,
`amount + tax` reads that column. The alias stands for its expression, so a filter on
it still skips row groups and is sent to a database as if it were written out, and
one that gives another value each time it is read (`random()`) is refused: compute it
in a derived table or CTE. Under `GROUP BY` an item reads the aliases of keys and
aggregates (`SUM(x) AS s, s * 2 AS twice`).

Inside an aggregate a name is the input's column, if the input has one: `SELECT
abs(v) AS v, SUM(v) ... GROUP BY 1` sums the column `v`, as in SQL.

`GROUP BY`, `ORDER BY` and `HAVING` may repeat an expression instead of its alias:
it binds to the one column the projection already produced when it is the same
expression — same columns, same literals to the letter, spacing and keyword case
aside. A column is the same however it is written: `upper(t.g)` under
`FROM 'x.csv' t` repeats `upper(g)`, and so does `upper("g")`. One that differs is a new expression: `ORDER BY upper(s)` beside
`SELECT upper('s')` sorts by the column `s`, uppercased.

```sql
SELECT AdvEngineID, COUNT(*) FROM hits
GROUP BY AdvEngineID ORDER BY COUNT(*) DESC;      -- binds to count(*)

SELECT DATE_TRUNC('minute', EventTime) AS m, COUNT(*) AS c FROM hits
GROUP BY DATE_TRUNC('minute', EventTime);          -- binds to m
```

- **A subquery in `FROM` is a derived table** — `FROM (SELECT ...) x` — and works in a
  join's right side too: `JOIN (SELECT ...) y ON ...`. It lowers to exactly what
  `WITH x AS (...)` produces, so it costs nothing extra to run; the alias is optional.
- **Column order is the `SELECT` list's**, not the aggregate's. `SELECT k, SUM(x), k2`
  writes `k, sum, k2`; the engine folds grouping keys before aggregates internally and
  reorders the projection back on the way out.
- `GROUP BY <n>` is positional — it names the *n*-th `SELECT` item, which may not
  be an aggregate.
- `GROUP BY ALL` groups by every `SELECT` item that is not an aggregate, a window
  function or a plan-time constant, as their positions would (DuckDB, Snowflake and
  PostgreSQL 19 read it alike). With no such item it is one group over all rows. A
  `*` groups by each of its columns, those `EXCEPT` leaves out aside, which an
  aggregate beside it may still read: `SELECT * EXCEPT (amount), SUM(amount) AS total`.
  Under any other `GROUP BY` a `*` is refused.
- `GROUP BY <expr>` accepts a computed key (`GROUP BY ClientIP - 1`). A key the
  `SELECT` list does not name groups the rows but is not written out:
  `SELECT COUNT(*) AS c ... GROUP BY k` has the one column `c`.
- `ORDER BY <n>` is positional too — it sorts by the *n*-th `SELECT` item, or with
  a `*` in the list by the *n*-th column the query outputs, as DuckDB does.
- A query in parentheses stands wherever a `SELECT` may: as a whole statement, a
  CTE, a derived table, a subquery, or an operand of `UNION`, `INTERSECT` or
  `EXCEPT` with its own `ORDER BY` and `LIMIT` (`(SELECT ... LIMIT 1) UNION ALL
  (SELECT ...)`).
- `ORDER BY` may name a column the `SELECT` list does not project, or an
  expression over the columns (`ORDER BY price - discount`). It is carried
  through the projection as a hidden column and dropped after the `LIMIT`, so
  sorting by it costs nothing in the output. One written with its table is that
  table's column, whatever column the list gives the name: `SELECT c.* FROM orders o
  JOIN customers c ON o.customer = c.id ORDER BY o.id` sorts by the order's `id`,
  not the customer's, and so do the keys of a `DISTINCT ON`. In a grouped query `ORDER BY` may
  also name an aggregate the `SELECT` list leaves out (`ORDER BY MAX(x)`,
  `ORDER BY SUM(x) / COUNT(*) DESC`), computed beside the others and dropped
  the same way; under `SELECT DISTINCT` or after a set operation it must repeat
  one the list computes.
