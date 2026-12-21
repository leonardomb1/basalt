# Sandbox

`basalt kernel --sandbox prelude.sql` serves SQL that someone else writes: a
public endpoint, a tool an assistant calls. The prelude, a file the operator
writes, declares the tables the kernel serves and the connections behind them.
Every request after it may read those tables and nothing else. It may not read a
file, a URL or a connection of its own, call the operating system, or change
anything.

## The prelude

The kernel runs the prelude first, as its session's first script, with the rights
any script has. It may only declare:

- `CREATE CONNECTION`s to databases and stores, their credentials from `env()` or
  `secret()` as usual;
- `CREATE VIEW`s ([Views](../language/user-functions.md#views)), the tables a
  request reads by name;
- `CREATE FUNCTION`s, among them table functions a request calls with arguments;
- `LET`s, among them table LETs whose rows the kernel holds for every request.

A `PARAM` is not one of them, since a request's values come as request params.
The prelude is one file, without `@include`. A prelude that holds anything else,
or one that fails, stops the kernel before it reads a request, with the reason and
line on stderr and exit status 2.

```sql
CREATE VIEW fund_quotes AS
  SELECT cnpj, dt, cota, patrimonio FROM 's3://vent-data/serve/cvm_fund_quotes.parquet';

CREATE FUNCTION quotes_of(fund STRING) RETURNS TABLE AS
  SELECT dt, cota FROM fund_quotes WHERE cnpj = $fund;

LET classes = TABLE (SELECT DISTINCT classe FROM 's3://vent-data/serve/cvm_funds.parquet');
```

An `s3://` read takes its credentials from the kernel's environment
(`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_ENDPOINT_URL` for R2 or
MinIO), which a request cannot read. A database's are the connection's, from
`env()` or `secret()` in the prelude.

A view is read lazily, as a CTE is, so each request reads only the row groups
and columns it needs from the current files (`--scan-cache` keeps them for the
next request). A table LET's rows are read once, when the prelude runs, and held.
Whatever a prelude function or view does runs with the prelude's rights. A table
function that builds a path from its argument lets a request read any path of
that shape.

## What a request may do

A request is one or more queries: `SELECT`, `WITH … SELECT`, `VALUES`, and plain
`EXPLAIN` or `DESCRIBE`. It may read:

- the views, table functions and table LETs the prelude declares;
- its own CTEs and subqueries over them;
- `VALUES`, `range()` and `UNNEST`.

Its values come as the request's `params`, read as `$name`. Each param is a
`PARAM` of its JSON value's type (`INT`, `FLOAT`, `BOOL`, `STRING`), named by an
identifier:

```json
{"op":"run","id":"q1","script":"SELECT dt, cota FROM quotes_of($fund) WHERE dt >= $since;",
 "params":{"fund":"00.000.000/0001-00","since":"2026-01-01"}}
```

It is refused, before anything runs or the session changes, when it:

- reads a file, a URL or a connection's table or query, `stdin`, `HTTP(...)`, or
  a table built-in that reads files (`lines`, `fixed`, `split`, `chunks`,
  `table_history`), wherever it stands: in a CTE, a subquery or a join;
- calls `env()`, `secret()`, `read_bytes()` or `file_size()`, or builds a name
  with `IDENTIFIER(...)`, however it is spelled or spaced;
- writes (`LOAD INTO`, `INSERT`, `UPDATE`, `DELETE`), declares anything (`CREATE`,
  `PARAM`, `LET`, `EXPORT`), or holds `CALL`, `FOR EACH`, a `CASE` statement,
  `PRINT`, `THROW` or `EXPLAIN ANALYZE`;
- makes a per-row lookup or discovers tables (`EACH TABLE OF`);
- starts with `@include`.

A refusal says which rule it broke, where in the request, and what to read
instead:

```text
sandbox: a request reads no file or URL; query one of the tables this kernel serves: fund_quotes, quotes_of, classes
```

`check` reports the same refusal as a diagnostic, so a service can refuse a
request before running it. `format` and `catalog` are answered. `complete`,
`hover` and `definition` are not, as they would show the prelude's declarations,
and `reset` is refused: the prelude's tables stay for the kernel's life. Each
status carries its [cost](kernel.md#cost), to meter the requests by.
