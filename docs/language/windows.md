# Window functions

A window function computes a value for each row from the rows around it — its
**partition** (`PARTITION BY`), in an order (`ORDER BY`), within a **frame** —
without folding them into one, as `GROUP BY` would:

```sql
SELECT conta, data, valor,
       ROW_NUMBER() OVER (PARTITION BY conta ORDER BY data DESC)          AS recencia,
       SUM(valor)   OVER (PARTITION BY conta ORDER BY data)               AS saldo,
       AVG(valor)   OVER (PARTITION BY conta ORDER BY data
                          ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)       AS media_7,
       valor - LAG(valor) OVER (PARTITION BY conta ORDER BY data)         AS variacao
FROM 'movimentos.csv';
```

## Functions

| function | value |
|----------|-------|
| `ROW_NUMBER()` | 1, 2, 3, … within the partition; ties numbered in input order |
| `RANK()` | the row's rank, ties sharing it and leaving a gap (1, 2, 2, 4) |
| `DENSE_RANK()` | the same without gaps (1, 2, 2, 3) |
| `PERCENT_RANK()` | `(rank - 1) / (rows in partition - 1)`, a float from 0 to 1; 0 for a lone row |
| `CUME_DIST()` | the share of the partition ordered at or before the row (its peers included), a float in (0, 1] |
| `NTILE(n)` | which of `n` buckets of near-equal size the row falls in, 1 to `n`; the first `rows mod n` buckets hold one row more |
| `LAG(x[, n[, default]])` / `LEAD(x[, n[, default]])` | `x` from `n` rows before / after (default 1), within the partition; past its edge the `default`, else null |
| `FIRST_VALUE(x)` / `LAST_VALUE(x)` | `x` at the frame's first / last row |
| `NTH_VALUE(x, n)` | `x` at the frame's `n`-th row, null if the frame is shorter |
| every aggregate | `SUM`, `COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`, `AVG`, `MIN`, `MAX`, `MEDIAN`, `count_if`, `bool_and` / `bool_or`, `bit_and` / `bit_or` / `bit_xor`, `var_samp` / `variance` / `var_pop`, `stddev_samp` / `stddev` / `stddev_pop`, `corr`, `covar_*`, `regr_*`, `weighted_avg`, `geomean`, `skewness`, `kurtosis`, `product` — over the frame, as [under `GROUP BY`](queries.md#operators) |

- The ranking and distribution functions, `NTILE`, `LAG` and `LEAD` need an
  `ORDER BY` inside `OVER (...)` — it is what they number by — and take no frame;
  writing one is an error rather than being ignored.
- `NTILE`'s bucket count and `NTH_VALUE`'s position are positive whole numbers;
  `LAG`/`LEAD`'s offset a non-negative one — each a constant: a literal, a
  `$param` or an expression over them (`NTILE($buckets)`, `LAG(amount, 2 * 7)`).
  `LAG`/`LEAD`'s `default` is a constant too, cast to the column's type
  (`LAG(amount, 1, 0)`).
- `DISTINCT` is accepted inside `COUNT` only.
- The names are not reserved: a column called `rank` still reads as a column.

## The window: PARTITION BY, ORDER BY

`PARTITION BY` is optional; without it the whole input is one partition, and its
nulls group together as in `GROUP BY`. `ORDER BY` sorts within the partition, `DESC`
per key, and places nulls as the query's `ORDER BY` does: **last ascending, first
under `DESC`**, unless `NULLS FIRST` / `NULLS LAST` follows the key. Keys and
arguments may be any expression — `PARTITION BY substr(conta, 1, 3)`, `ORDER BY
qtd * preco`, `SUM(qtd * preco)` — computed into hidden columns before the window
runs.

A window used more than once can be named after `HAVING`:

```sql
SELECT conta, data, valor,
       SUM(valor) OVER w                                 AS saldo,
       AVG(valor) OVER (w ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS media_3,
       RANK()     OVER w                                 AS ordem
FROM 'movimentos.csv'
WINDOW w AS (PARTITION BY conta ORDER BY data);
```

`OVER w` takes the named window whole; `OVER (w ...)` may add an `ORDER BY` it lacks
and a frame, never a `PARTITION BY`, and cannot extend a window that has a frame.
One named window may build on another (`WINDOW a AS (PARTITION BY conta), b AS (a
ORDER BY data)`).

## Frames

The frame is the slice of the partition an aggregate or a value function reads:

```sql ignore
{ ROWS | RANGE } <start>                       -- ends at CURRENT ROW
{ ROWS | RANGE } BETWEEN <start> AND <end>
```

| bound | `ROWS` | `RANGE` |
|-------|--------|---------|
| `UNBOUNDED PRECEDING` | the partition's first row | the same |
| `<n> PRECEDING` | `n` rows before | rows whose key is at least the current key minus `n` |
| `CURRENT ROW` | this row | this row's **peers** — every row with an equal `ORDER BY` key |
| `<n> FOLLOWING` | `n` rows after | rows whose key is at most the current key plus `n` |
| `UNBOUNDED FOLLOWING` | the partition's last row | the same |

- **The default frame**: without `ORDER BY`, the whole partition (a share of the
  total); with it, `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — everything
  up to the current row *and its peers* (a running total in which ties share a
  value). So `LAST_VALUE(x) OVER (ORDER BY t)` is the last of the current row's
  peers, not of the partition; write `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED
  FOLLOWING` for that.
- `ROWS` counts positions; `RANGE` compares values:

  ```sql ignore
  -- ties do NOT share: 10, 30, 50 over v = 10, 20, 20
  SUM(v) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  -- ties DO share (the default): 10, 50, 50
  SUM(v) OVER (ORDER BY v)
  ```

- A frame is clipped at the partition's edges, and may be empty
  (`ROWS BETWEEN 3 FOLLOWING AND 5 FOLLOWING` on the last row): an aggregate over
  no rows is null (`COUNT` is 0), a value function null.
- A start after its end is refused where it is written (`ROWS BETWEEN CURRENT ROW
  AND 1 PRECEDING`, `ROWS 2 FOLLOWING`, `ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING`),
  as are `UNBOUNDED FOLLOWING` as a start and `UNBOUNDED PRECEDING` as an end. A
  `ROWS` offset is a whole number of rows. `GROUPS` frames are not supported.
- `EXCLUDE CURRENT ROW`, `EXCLUDE GROUP` (the row and its peers by `ORDER BY`),
  `EXCLUDE TIES` (its peers, not itself) and `EXCLUDE NO OTHERS` (the default) take
  rows out of a frame, after its bounds: `SUM(v) OVER (ORDER BY d ROWS BETWEEN 3
  PRECEDING AND 3 FOLLOWING EXCLUDE CURRENT ROW)` is what the neighbours add up to. A
  frame that excludes is computed row by row over the frame, not slid, so a wide one
  over many rows costs more than one that does not.
- A `RANGE` offset (`<n> PRECEDING` / `FOLLOWING`) needs exactly one `ORDER BY` key,
  a number, date or timestamp — `check` refuses any other. Over a number the offset
  is in its units (`RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW` over a price). Over
  a date or timestamp it is a **number of days**, or an `INTERVAL '<n>' DAY | HOUR |
  MINUTE | SECOND` (also written `INTERVAL '<n> days'`); a `TIME` key takes only the
  interval. With `DESC` "preceding" means larger keys, as the order runs. A row
  whose key is null has its peers, the other nulls, as its offset frame, and a
  non-null row's offset never reaches the nulls (`UNBOUNDED FOLLOWING` does, or
  `UNBOUNDED PRECEDING` when they sort first):

  ```sql
  SELECT data, valor,
         SUM(valor) OVER (ORDER BY data RANGE BETWEEN 6 PRECEDING AND CURRENT ROW)                 AS semana,
         COUNT(*)   OVER (ORDER BY data RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND CURRENT ROW) AS recentes
  FROM 'movimentos.csv';
  ```

- Without `ORDER BY` a `ROWS` frame — and `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` —
  counts in input order, as the rows arrive, whatever other windows of the query
  sort by.

## QUALIFY

`QUALIFY` filters on a window function's result, as `HAVING` filters on an
aggregate's, with no derived table around the query. It takes an inline call, the
alias of a SELECT item computed over one, or a window named in `WINDOW`, and comes
after `HAVING`, before or after `WINDOW`:

```sql
SELECT id, g, updated_at
FROM 'orders.parquet'
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1;

SELECT g, ROW_NUMBER() OVER (ORDER BY v DESC) AS rn
FROM 'orders.parquet'
QUALIFY rn <= 3;
```

A `QUALIFY` that names no window function is refused: `WHERE` or `HAVING` says it.

## IGNORE NULLS

`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` take `IGNORE NULLS` —
after the call, as in the standard, or inside it right after the first argument
(`LEAD(x IGNORE NULLS, 2)`) — to look through null values; one of them, once.
`RESPECT NULLS`, the default, is accepted too. Carrying the last known value
forward:

```sql
SELECT conta, data,
       LAST_VALUE(saldo) IGNORE NULLS OVER (PARTITION BY conta ORDER BY data) AS ultimo_saldo,
       LAG(saldo IGNORE NULLS)        OVER (PARTITION BY conta ORDER BY data) AS saldo_anterior
FROM 'movimentos.csv';
```

`LAG(x, n) IGNORE NULLS` is the `n`-th non-null value before the row (offset 0 the
row's own value), `NTH_VALUE(x, n) IGNORE NULLS` the frame's `n`-th non-null one.

## FILTER

An aggregate takes `FILTER (WHERE <condition>)` — over a window and under `GROUP BY`
alike — and folds only the rows where the condition holds (a null condition counts
as false):

```sql
SELECT conta, data, valor,
       SUM(valor) FILTER (WHERE valor > 0) OVER (PARTITION BY conta ORDER BY data) AS entradas_ate_aqui,
       COUNT(*)   FILTER (WHERE valor < 0) OVER (PARTITION BY conta)              AS saidas_na_conta
FROM 'movimentos.csv';
```

See [Aggregates](aggregates.md#filter) for how it runs.

## Windows inside expressions

A window call can sit anywhere in a `SELECT` item: it is computed first under a
hidden name, then the expression around it — `ROW_NUMBER() OVER (...) + 1`, `valor -
LAG(valor) OVER (...)`, `ROUND(AVG(valor) OVER (...), 2)`, `CASE WHEN RANK() OVER
(...) = 1 THEN 'top' END`. `ORDER BY` may repeat a window item of the `SELECT` list
(or name its alias). Columns a window reads — keys, arguments, columns of the
expression around it — need not be projected.

A bare name a window reads is an input column first, as in SQL: `SELECT -v AS v,
SUM(v) OVER () AS total` sums the column `v`, not its negation. The parser does not
see a file's or table's columns, so, as in [`GROUP BY`](queries.md), it takes a name
for the alias when no item of the `SELECT` list reads a column so named: `SELECT g
AS v, SUM(v) OVER ()` sums the alias even when the input has a column `v`. Write
the column with its table (`t.v`), or give such an alias another name.

A window function cannot be nested in another, nor fed to an aggregate, and is
refused in `WHERE`, `GROUP BY`, `HAVING` and `ON`, as in standard SQL: a row's window
is known only once the rows it filters are. Filter on one through a derived table
or a CTE:

```sql
WITH ranked AS (
  SELECT conta, data, valor,
         ROW_NUMBER() OVER (PARTITION BY conta ORDER BY data DESC) AS rn
  FROM 'movimentos.csv')
SELECT conta, data, valor FROM ranked WHERE rn <= 3;
```

That shape is recognized: a lone `ROW_NUMBER` filtered with `rn <= k` (or `<`, `=`)
keeps only each partition's best `k` rows as they stream, rather than sorting them
all.

Over a local CSV or Parquet file, with only filters and selects between the read
and the window, that work runs on the lanes: each row goes to one of several
buckets by its partition key, and each bucket keeps its partitions' best `k` on its
own. The rows come out as one serial run gives them, in the same order.

## Several windows

Functions with the same `PARTITION BY` and `ORDER BY` share one window stage, each
with its own frame. A different one is a stage of its own, chained after the first
and sorting its own input; the columns still come out in the `SELECT` list's order.
Without an outer `ORDER BY` the rows come out in the last stage's order — add one
when it matters.

## Over a GROUP BY

With `GROUP BY` the windows run after the aggregate and `HAVING`, over one row per
group, and may read the aggregates — the share of the total, a ranking of groups:

```sql
SELECT conta,
       SUM(valor)                                        AS total,
       ROUND(100.0 * SUM(valor) / SUM(SUM(valor)) OVER (), 1) AS pct,
       RANK() OVER (ORDER BY SUM(valor) DESC)            AS posicao
FROM 'movimentos.csv'
GROUP BY conta;
```

A column a window reads there must be a grouping key or inside an aggregate; a
computed key is read as `GROUP BY` writes it (`OVER (ORDER BY upper(conta))` under
`GROUP BY upper(conta)`, or under `GROUP BY 1` when the first item is that
expression).

## Types

| function | type |
|----------|------|
| `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `COUNT`, `count_if` | `INT`, never null |
| `PERCENT_RANK`, `CUME_DIST` | `FLOAT`, never null |
| `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, `MIN`, `MAX` | the column's type |
| `SUM` | `INT` over ints, an exact `DECIMAL(38, s)` at the column's scale over decimals, else `FLOAT` |
| `AVG`, `MEDIAN`, the variances and deviations | `FLOAT`, over INT and DECIMAL too (PostgreSQL's `avg` of those is a `numeric`; see [Aggregates](aggregates.md)) |
| `bool_and`, `bool_or` | `BOOL` |
| `bit_and`, `bit_or`, `bit_xor` | `INT` |

All but the never-null ones are nullable: an empty frame, or one of nothing but
nulls, has no value.

## How it runs

A window is a **breaker**: a row's value is not known until its whole partition has
arrived. An input past `--op-memory` is sorted to disk by partition and order keys
and read back a run of whole partitions at a time, so memory is bounded by
`--op-memory` and the largest partition — without `PARTITION BY`, the whole input
is one ([Spilling to disk](../tools/cli.md#spilling-to-disk)). Over a local file at
`-j` above 1, a window with a `PARTITION BY` sends each row to one of several
buckets by its partition key, as the top-k shape above does, and each bucket sorts
and computes its partitions on a lane of its own; while the rows held stay under
`--op-memory`, else every lane sorts the rows it reads, spilling, and one thread
computes the window. Either way the rows come out the same at every `-j`. Each stage sorts once, then resolves every
row's frame by two forward-moving edges, so a frame of any size costs the same:
an aggregate adds the rows entering and takes back the rows leaving — exactly for
integer and decimal sums, counts and the variances over integers, `MIN`/`MAX`
through a monotonic queue, `COUNT(DISTINCT)` by per-value counts. A float `SUM`,
`AVG` or variance, `bit_and` and `bit_or` combine partial results kept in two
stacks, never subtracting a row that left, so a sliding float total is as accurate
as a fresh one. `MEDIAN` keeps the frame's two halves in two heaps, a logarithmic
cost per row.

`DISTINCT ON (...)` remains the cheaper way to keep one row per key — without an
`ORDER BY` it streams, where `ROW_NUMBER() ... = 1` would not.
