# Parameters and LET

```sql
PARAM dias   INT DEFAULT 7;              -- -p dias=3
PARAM desde  TIMESTAMP;                  -- no default = required
PARAM job    JSON;                       -- -p job='{"tables":[...]}', a document
```

- Reference with `$`: `$dias`, `$desde`. JSON documents navigate by dotted
  path — `$job.tables`, `$job.source.host` — resolved to literals at plan time.
  A `JSON` param takes its document from `-p job='{"a":1}'` (or a kernel's
  `params`), else a string `DEFAULT`; a
  path to a key the document lacks is an error naming the key. `check` with no
  value bound reads every path as `null`.
- Safe navigation: `$job.filtro?.uf` — a missing intermediate resolves the
  whole path to `null` instead of erroring.
- Types: `BOOL INT FLOAT STRING BYTES DATE TIME TIMESTAMP DECIMAL(p,s) JSON`
  (common synonyms accepted: `INTEGER BIGINT DOUBLE TEXT VARCHAR(n) DATETIME
  NUMERIC ...`). A value bound from text — `-p`, a kernel's `params`, a
  default — is read as a `CAST` reads it and keeps the declared type:
  `-p d=2026-02-01` is a `DATE` (`date_add('day', 1, $d)` works), a date alone
  bound to a `TIMESTAMP` is its midnight, `TIME` takes `HH:MM[:SS[.ffffff]]`,
  and a `DECIMAL(10,2)` rounds `12.345` to `12.35`. Text that is not one fails
  the run, and `check`, naming the param and the value. `DECIMAL` alone is
  `DECIMAL(38,0)`; `DECIMAL(p)` without a scale is refused. `-p` must name a
  `PARAM` the script declares, once: a misspelt name fails `run` and `check`
  rather than running on the default, and a name given twice is a malformed
  command line. A kernel's `params` may carry names a script does not
  declare; those are ignored.
- A PARAM or LET is its file's own. `EXPORT PARAM` and `EXPORT LET` share one
  with the files that `@include` this one, by its name, or as `$st.name`
  through a library included `AS st`. A run binds only the PARAMs the root
  script sees — its own and those its includes export to it, a library's as
  `-p st.name=...` — and every other PARAM takes its `DEFAULT`, so one without
  a `DEFAULT` in a file the script does not expose it from is an error
  ([Scripts](scripts.md)).

**`LET name = <expr>;`** declares a variable, as JavaScript's `let` does: its
expression is evaluated once, when the statement runs (in declaration order; it
may reference `$params` and earlier `$lets`), and `$name` reads the value it then
holds, never the expression again. A value from outside is a PARAM's to take: a
LET cannot be bound externally, and `-p name=...` is an error. A LET and a PARAM
may not share a name. `LET run_ts = now();` gives one consistent timestamp
across every pipeline of a run.

A LET may read an environment variable with `env('NAME')` (or `secret('NAME')`,
the same, as in a connection's options), which keeps a password out of the
script while a value is computed from it once before the run:

```sql
LET token = sha256(env('API_PASS') || strftime(now(), '%d/%m/%Y'));
SELECT * FROM HTTP('https://api.example.com/v1/items')
  WITH (header = 'X-Token: ' || $token);
```

The variable is read when the script runs, never by `basalt check`, which types
the LET without it; one that is not set fails the run before any statement. A
query cannot call `env()` itself: read it into a LET and use `$name`.

`LET name = (SELECT ...);` binds the single cell of a query instead, run when
the statement is reached (so it may read anything the script can) — see
[Subqueries](subqueries.md). An expression LET cannot reference a query
LET: expression LETs fold before any query runs.

## Table LET

**`LET t = TABLE (<query>);`** holds a query's rows: the query runs once, when the
statement is reached, and the statements after it read `t` as a table — `FROM t`,
`JOIN t`, in a subquery, a `UNION`, a CTE's body or a `LOAD`'s query — without
querying its source again. A training set computed once can be saved and returned:

```sql
LET train = TABLE (
  SELECT id, amount, amount > 1000 AS large
  FROM 'transactions.csv'
  WHERE amount > 0
);
LOAD INTO 'train.parquet' AS SELECT * FROM train;
SELECT large, count(*) AS n FROM train GROUP BY large;
```

`transactions.csv` is read once: the run's `rows_read` counts its rows one time.

- **Rows.** They are typed by the query's columns, each under its own name (two
  SELECT items named alike are refused, as for a `LOAD`), and held in memory while
  the run's table LETs fit in its operator memory (`--op-memory`, 2 GiB by default,
  which they share); the rest of a table's rows go to a spill file in the run's
  scratch space (`--spill-dir`, within `--spill-cap`) and are read back from there,
  through the page cache. A run lets them go, files included, when it ends.
- **Names.** `t` is a table's name, read where a CTE's is: `$t` is refused (write
  `FROM t`), and so is a read of `t` before the statement that declares it. A
  `WITH t AS (...)` in a later statement stands in for it through that statement
  alone — inside the CTE's own body `t` is still the table LET, as SQL scopes it —
  and the statements after it read the table LET again. A file path, a
  connection's table (`conn.t`) and a table function's call (`t()`) are read as
  before.
- **Declarations.** PARAMs, LETs and table LETs share one name space: a script
  declares a name once. A table LET is declared at the top level of a script (not
  in a `FOR EACH`, `CASE` or function body), and the file that declares it reads
  it: `EXPORT LET t = TABLE (...)` is refused — share the query as a table
  function (`EXPORT FUNCTION t() RETURNS TABLE AS SELECT ...`) instead.
- **check and EXPLAIN.** `check` types `t` by its query's columns where they are
  known offline (a file's), and knows it as a table of unknown columns where they
  are not (a database's). `EXPLAIN` shows a read of it as `scan … memory table LET
  t`, followed by `(held, N rows)` once the run holds it.

In the [kernel](../tools/kernel.md) and the [REPL](../tools/repl.md) a table LET is
held across the session's scripts until it is declared anew or the session resets.
