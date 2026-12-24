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
- `CREATE VIEW`s and `CREATE MATERIALIZED VIEW`s
  ([Views](../language/user-functions.md#views)), the tables a request reads by name;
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
Whatever a prelude function or view does runs with the prelude's rights, so the
prelude writes each file it reads as text. A table built-in (`lines`, `fixed`,
`split`, `chunks`, `table_history`), `read_bytes()` or `file_size()` whose file
comes from an argument, a `$param` or an expression is refused, as a request
would choose that file.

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

## The kernel's files

On Linux the kernel confines itself with Landlock before the prelude runs. From
then on no thread of it opens a file or folder outside those below, or makes,
writes, renames or removes one outside its spill folder; on Linux 6.12 and later
none signals another process or reaches an abstract Unix socket outside the
kernel. Nothing the kernel starts can lift this. It may open:

- the local files and folders the prelude reads: a view's, function's or LET's
  path, a table built-in's file, an archive for its members, a pattern's folder up
  to its first wildcard, an SFTP connection's `key_file` and `known_hosts`;
- the CA certificates TLS verifies with (the system's, and `BASALT_CA_BUNDLE` or
  `SSL_CERT_FILE`), and `/etc/hosts` and `/etc/resolv.conf`, for name lookups;
- the folder of its [store](kernel.md#store), given with `--store`, to read: a copy
  refreshed later is read without a restart. A sandboxed kernel never writes it;
- its spill folder, `$TMPDIR/basalt-sandbox-<uid>` (under `/tmp` without
  `TMPDIR`), which it makes private to the user the first time and keeps. Each run
  spills in a folder of its own under it, removed when the run ends.

Remote reads (`s3://`, `https://`, databases) open no file. A file the prelude
names must exist when the kernel starts, or it stops with the file's line. A
folder stands for everything under it, its files coming and going. A file is the
one the kernel found at the start: one replaced by a rename, as refresh jobs often
write, is another file, which a read refuses with `AccessDenied` until the kernel
restarts. A pattern (`'data/*.parquet'`) names its folder instead.

Where Landlock is missing (Linux before 5.13, left out at boot, or refused by a
container's seccomp filter) or the system is not Linux, the kernel says so on
stderr and runs without it; the request rules above still hold.
