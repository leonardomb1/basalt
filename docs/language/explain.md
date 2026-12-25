# DESCRIBE, SHOW TABLES and EXPLAIN

## DESCRIBE and SHOW TABLES

`DESCRIBE <source>;` prints one row per column — `column`, `type`, `nullable`
— for a file, a `conn.schema.table`, a `conn.QUERY($$...$$)` or a whole query
(`DESCRIBE SELECT ...`, CTEs included). The types are the engine's, i.e. what a
sink would receive; a table or query is asked for no rows, so it is cheap on a
large one. `SHOW TABLES FROM <conn>[.<schema>] [LIKE 'pattern'];` lists a SQL
source's tables and views from its `information_schema` (`table_schema`,
`table_name`, `table_type`), system schemas left out; on an `http` connection
it lists the declared resources ([HTTP APIs](../connectors/http.md)). Both are ordinary result
statements: `basalt run --format json -c "DESCRIBE erp.dbo.SC5010;"` gives a
program the schema, and the REPL's `\d` and `\dt` are the same statements.

## `EXPLAIN`

`EXPLAIN <statement>` prints the plan instead of running it.
`EXPLAIN ANALYZE <statement>` runs it and prints a profile: a summary, then the
operator tree with what each operator actually cost — its own time (its inputs'
taken out), its rows in and out, and across lanes the least and most any lane
spent. See [Reading EXPLAIN ANALYZE](#reading-explain-analyze).

Both print a summary, then the same tree: root first, the scan deepest, which is
the nesting a pull pipeline has, each operator numbered and shown with its SQL.
The summary names the sink and the path; `EXPLAIN` annotates each operator with
the schema it yields, `EXPLAIN ANALYZE` with what it measured.

```console
$ basalt run -c "EXPLAIN SELECT g, COUNT(*) AS c FROM 'x.parquet' GROUP BY g;"
Summary
  Sink: stdout (default)
  Path: parquet parallel aggregate, unless it holds one row group
plan
└─ aggregate (#1)  by g; count(*)
   │  schema: g:string?  c:int
   └─ scan (#2)  parquet x.parquet
         schema: g:string?  v:int?

$ basalt run -j 4 -c "EXPLAIN ANALYZE SELECT g, COUNT(*) AS c FROM 'x.parquet' WHERE v > 0 GROUP BY g;"
Summary
  Wall time: 21.40ms   Operator time: 38.62ms (summed over 4 lanes)
  Rows read: 500.0K (500000)   Rows out: 601   Path: parquet parallel aggregate, 6 row groups
  Sink: stdout, would write 601 rows, 9.4 KB before encoding
  Row groups: 6 read, 0 skipped
  Columns read: 2 of 2
  fold on the lanes: 19.87ms
  merge the lanes' groups: 412.0us
  emit and write the groups: 96.3us
  Top operators by own time:
    1. aggregate (#1): 24.10ms (62.4%)
    2. scan (#3): 11.35ms (29.4%)
    3. filter (#2): 3.17ms (8.2%)
plan (actuals)
└─ aggregate (#1)  by g; count(*)
   │  time: 24.10ms (62.4%) [min=3.92ms, max=8.31ms]  skew 1.4x
   │  rows: 499.6K (499612) -> 2.4K (2404)   batches: 6   rows per lane [min=601, max=601]
   └─ filter (#2)  v > 0
      │  time: 3.17ms (8.2%) [min=0.71ms, max=0.88ms]
      │  rows: 500.0K (500000) -> 499.6K (499612) (99.9% kept)   batches: 6
      └─ scan (#3)  parquet x.parquet
            time: 11.35ms (29.4%) [min=2.48ms, max=3.21ms]
            rows: 500.0K (500000)   batches: 6   rows per lane [min=83.3K (83333), max=166.7K (166667)]
```

`EXPLAIN`'s `Path:` line names the path the run takes, in the words `EXPLAIN
ANALYZE` uses once it has: both come from the one decision the run dispatches on.
`csv parallel …` / `parquet parallel …` is a local CSV cut into byte-range chunks
or a Parquet into row groups, with the shape the lanes run (`map`, `map+join`,
`aggregate`, `aggregate over joins`, `distinct`, `top-n`, `top-n over joins`, `sort`,
`sort over joins`, `window`, `limit`); `postgres
split-parallel …` is a SQL read divided into key ranges, or a PostgreSQL table into page ranges; a SQL source's aggregate
or `ORDER BY … LIMIT` sent to the source comes first, then the split, each
`unless` what would send it to the next; `parquet chunk copy` is a Parquet file
loaded whole into a Parquet file, its column chunks copied as they stand
([Formats](formats.md)), unless a kept column is one the writer would write
otherwise, then the path after `else`; `… read into memory first (…), then
serial` is an aggregating CTE (or a union whose rows something breaks after it)
read on its own path ahead of a serial rest, or, past 65,536 rows, of a rest that
breaks them on lanes over its batches (`then memory parallel aggregate`); `serial` is everything else (a CSV over HTTP is fetched whole, so it
parses serially; an `UNNEST` over a file, or a `LIMIT` over one that is neither filtered, joined nor
ordered, streams on one lane). A parallel path names what only the source can settle — a table's
key and size, a CSV that quotes a newline, a Parquet with one row group (over
joins: unless its first join turns around to hold it), a join build past
`--op-memory` — as the condition that would keep it serial, since
neither `EXPLAIN` nor `check` reads that far. At `-j 1` every path is `serial`.

A source whose schema only the source itself can describe — a database table, a
remote object — reads `schema: unresolved`, said once at the scan rather than
repeated down the tree. Neither form connects.

A SQL read prints the WHERE it will send on a `pushdown:` line under its scan
([Pushdown](pushdown.md)). A join prints its right side's read as its `<build>`
scan, with that read's own `pushdown:` — so a CTE or table function joined in
shows that it filters at the source:

```console
$ basalt run -c "... EXPLAIN SELECT o.id, c.nm FROM pg.orders o JOIN active(1) c ON o.cid = c.cid;"
Summary
  Sink: stdout (default)
  Path: postgres split-parallel map+join, unless the table is under 200K rows (before PostgreSQL 14: has no integer, date or uuid key or is under 2M rows) or the join's build side is past --op-memory
plan
└─ project (#1)  id, nm
   └─ join (#2)  inner on cid = cid
      ├─ <probe> scan (#3)  postgres table orders
      │     schema: unresolved
      └─ <build> scan (#4)  postgres table customers (via binding __tvf1_active)
            pushdown: ("active" = 1)
```

`EXPLAIN` is an ordinary statement: it goes anywhere a terminal `SELECT` or a
`LOAD INTO` goes, and explains that one query against whatever the statements
above it declared — connections, CTEs, `PARAM`s, `LET`s, functions. Everything
before and after it runs normally, at full parallelism, and a script may hold
several. A script that *opens* with `EXPLAIN` still explains the whole script,
offline: no params are bound and nothing runs, which is the form to reach for
when the point is to inspect a job rather than run one.

A plan printed by an `EXPLAIN` **statement** goes to **stderr**, like the
`EXPLAIN ANALYZE` tree and `PRINT`: the statements around it may be writing
rows to stdout, and stdout is the data contract ([Command line](../tools/cli.md)). The whole-script
`EXPLAIN` prefix prints to stdout instead — there the plan is the invocation's
only output, so `basalt run -c "EXPLAIN ..." > plan.txt` still captures it.

```console
$ basalt run -c "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'db', database = 'erp');
                 EXPLAIN SELECT SUM(v) AS v FROM pg.public.t;"
```

`EXPLAIN ANALYZE CALL f(...)` does the same for a statement function: each
statement its body runs is explained with actuals and moves no data, and the
statements after the `CALL` run normally again. `EXPLAIN ANALYZE FOR EACH ...` and
`EXPLAIN ANALYZE CASE ...` do the same for a loop's rows and a `CASE`'s arm, the
discovery query included. These take `ANALYZE` only, as their statements are
rendered as they run; `basalt run --explain` treats every statement of the run so.

An explained loop prints once it ends, one report per plan its rows ran: rows whose
statement ran the same operators are one report, headed `FOR EACH 3 rows of 3 share
this plan` and the rows' values, its figures summed over them. A node whose text
differed between them, a row's own table or query, shows the first row's and says how
many rows differ there; a sink written per row says how many write elsewhere. A row
that took another plan, a `CASE` arm the others did not, has its own report. The
rows are grouped in order, so a `PARALLEL` loop at any `-j` prints the same.

`EXPLAIN ANALYZE` moves no data. The pipeline runs — that is where the numbers
come from — but every sink is discarded: a terminal `SELECT` prints its plan
instead of its rows, and a `LOAD` writes nothing, creates no table and commits
no blob. A database can wrap an explained `INSERT` in `BEGIN ... ROLLBACK`; a
load into a remote lake has no undo, so it is never performed.

It runs at the run's `-j`, on whichever path the pipeline takes: every
parallel path folds the chains its lanes build into one tree, so the plan prints
the same way serial or fanned out, with the figures of the path that ran. `-j 1`
gives a serial profile. The clock is read once per batch, and a run without
`EXPLAIN ANALYZE` collects nothing.

## Reading EXPLAIN ANALYZE

The **summary** comes first:

- **Wall time** is the pipeline from start to finish. **Operator time** is every
  operator's own time added up, over every lane: at `-j 8` eight lanes' work
  fills one wall second, so it can exceed the wall time, and a wall time far
  above it is time spent outside the operators, such as writing.
- **Path** is how the pipeline ran: `serial`, a parallel path and how its input
  divided (`parquet parallel aggregate, 6 row groups`, `postgres split-parallel,
  8 key ranges`), or that the source ran the aggregate or the `ORDER BY ...
  LIMIT` itself. A parallel aggregate that folded only the groups its tail
  keeps says how: `cut to its top 10 by count` is an `ORDER BY COUNT(*) DESC …
  LIMIT` over a local file, read twice, once counting the rows of each key hash
  cell and once folding only the cells that can hold the answer; `its LIMIT's
  groups from the first key hash partition` is a `LIMIT` with no `ORDER BY`,
  whose groups all came from the partition written first.
- **Sink** is where the rows would have gone and how much would have moved: the
  rows, and their size in memory before the target's encoding, so a Parquet file or
  a Stream Load's body comes out at another size.
- **Row groups** read, and skipped by their statistics or, in a remote file, by the
  values of the filters' columns ([Parquet](formats.md)), **Columns read** of
  those the files and tables offer, and how much **spilled to disk** at most.
- The **phases** outside any operator: opening the sources, a parallel path's
  merge and the writing of its result, and a top-k cut's count when the cut gave
  up after it and the whole aggregate read the input again.
- **Top operators by own time**, with each one's share of the operator time.

Then the **tree**, root first, the scan deepest; `<probe>` and `<build>` mark a
join's two sides, and a parallel breaker's tail (`HAVING`, `ORDER BY ... LIMIT`)
stands above a scan of *the lanes' partial results, merged*, the lanes'
operators below it. Each node shows:

- its kind, its number, and what it does in SQL: the predicate, the keys, the
  columns, the file or table;
- `sent:` on a scan that asked a source for its rows, the request as sent: a SQL
  read's query with the `WHERE` that descended into it, a long column list or `IN`
  list cut to its first items and a count of the rest, or an HTTP read's URL. This
  is where pushdown shows. A
  split path's reads say `once per key range:` (`once per page range:` for a
  PostgreSQL table cut by pages) and the query before its ranges are added;
- `time:` its own time and share; a scan's holds its source's opening (the login
  on a connection not yet open, the query sent, the wait for its first rows), so a
  query the source answers whole, an aggregate it runs, shows its time there. The
  first request on a connection, often a schema probe, holds its login. Past 30%
  of the operator time a node is red,
  past 15% yellow, on a terminal without `NO_COLOR`. With lanes,
  `[min=…, max=…]` is the least and most a lane spent on it, and `skew 2.3x`
  calls out a lane far above the lanes' mean (1.5x or more, on a node of 5% or
  more): one lane holding the run up, from uneven row groups or ranges;
- `rows:` in and out — a join counts its probe side — with the share kept by a
  filter, join, distinct or limit, the batches, and with lanes the rows per lane;
- what the operator knows besides: a join's `build rows` and `build size` (its
  shared index counted once, not per lane), `sorted runs spilled`, and
  `spilled, partition levels` for a join, aggregate or distinct past
  `--op-memory`; a filter's `row tests answered by dictionary entry` (rows times
  the conjuncts answered per value of a dictionary-encoded Parquet chunk) and
  `dictionary entries tested`; and the choice the planner made, such as which side of a join
  is held in memory and on what estimates.

Row counts are exact. Times are what the run cost under the profile; reading the
clock per batch adds little, but a run of many tiny batches pays for it.

### Trees outside the plan

Every request the run sends a source appears once, in the order it ran, and so does
what it does on a store. What is not the reading of a scan comes before the plan, in
a tree of its own:

```console
outside the plan (actuals)
├─ scan (#1)  postgres query, discovery
│     sent: SELECT name, SUBSTRING(name, 3, 2) FROM pg_tables WHERE name LIKE 'orders%'
│     time: 4.12ms (0.1%)
│     rows: 3   batches: 2
├─ scan (#2)  postgres table orders_01, schema probe
│     sent: SELECT * FROM "orders_01" WHERE 1 = 0
│     time: 1.80ms (0.0%)
│     rows: 0   batches: 0
└─ scan (#3)  postgres lookup
      sent: SELECT CAST(c.reltuples AS BIGINT) FROM pg_class c WHERE c.oid = to_regclass('orders_01')
      time: 900.0us (0.0%)
      rows: 1   batches: 2
plan (actuals)
└─ union (#4)  3 branches, from discovery
   ├─ project (#5)
   │  └─ scan (#6)  postgres table orders_01
   │        sent: SELECT * FROM "orders_01" WHERE ("updated_at" >= '2026-01-01')
```

A `discovery` lists what a union or a loop reads, a `schema probe` asks a table for
its columns and no rows, a `lookup` asks the catalog or the table for what a plan is
chosen on (a table's size, its key, a key's range), and `opened and not read` is a
read opened to learn its columns, then let go as the path chose another form of it.
These count in the operator time, so a plan that spends its run on them shows it. A
discovery written as a query is its operators, as any other pipeline.

A statement reading two or more database tables asks their catalogs before it is
planned, side by side ([Asking the catalog](pushdown.md#asking-the-catalog)): one
`lookup` for every table of a server, and a `schema probe` of all of each table's
columns, so their times overlap and the wall time is about the slowest of them. In
the kernel and the REPL, what an earlier run asked shows instead as one node per
table, asking nothing:

```console
outside the plan (actuals)
├─ catalog cache (#1)  sqlserver dbo.SRA010: column facts, row count, columns from the session cache, asked 4.2 s ago
│     time: 0ns (0.0%)
│     answers: 3
```

The work on a store is named for what it does, with what it counted in place of rows:

```console
outside the plan (actuals)
├─ log replay (#1)  az://account/lake/orders/
│  │  time: 12.40ms (3.1%)
│  │  live files: 42
│  ├─ list (#2)  az://account/lake/orders/_delta_log/
│  │     time: 38.10ms (9.5%)
│  │     entries: 18
│  └─ log read (#3)  az://account/lake/orders/_delta_log/
│        time: 91.22ms (22.8%)
│        reads: 9
└─ footer (#4)  az://account/lake/orders/
      time: 210.75ms (52.6%)
      reads: 84
```

`log replay` is a Delta table's log read into its state, with the `list` and the
`log read` of its files below it; a table resolved before the run started reports
the replay it took. `list` is a folder or prefix listed, or a local pattern's files
found, `footer` the Parquet footers
read, on any lane, one node under the folder they share rather than a line per file;
a file read at planning and again on a lane counts twice, as it cost twice.
`stat` is the modification times asked for, `download` an `ftp://` file fetched to
read it, and `login` an HTTP read's session opened. An HTTP read that took more than
one page says `pages:` on its scan. A URL shows its query's names, not their values.
The bytes of a scan's data are that scan's time and no node of their own.

What runs for a statement but outside it has a tree of its own, printed as it ends:
`FOR EACH discovery`, `LET x`, `DESCRIBE`, a procedure, and the `scalar subquery` an
`EXPLAIN ANALYZE` lifted out of its query. A `LET` or a loop outside what is explained
is not: a plain `LET x = (SELECT ...)` above an `EXPLAIN ANALYZE` runs normally and
prints nothing, and `basalt run --explain` or an `EXPLAIN ANALYZE CALL` shows them
all, each with a line for what the script chose: `CALL f(a=x)`, `CASE: arm 2 of 3`,
`FOR EACH row 1 of 2: a=t`. A `USING changes` statement's read of
its target's largest `position` shows as a tree of its own beside its plan.

`CALL delta_vacuum`, `CALL delta_optimize`, `CALL delta_restore`,
`CALL iceberg_expire_snapshots`, `CALL iceberg_optimize`, `CALL
iceberg_remove_orphan_files` and `CALL iceberg_rollback` under either form move
no data either: they say what they
would delete, compact, restore, expire or roll back, reading the log or metadata (and file times) to work it out, and
neither delete nor commit.

`EXPLAIN COSTS` is rejected at parse time — there is no cost model to report.
