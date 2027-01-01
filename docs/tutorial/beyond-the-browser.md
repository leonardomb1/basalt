# Beyond the browser

Everything in the earlier lessons runs the same with the `basalt` binary: one static
file with no dependencies, for Linux on x86-64 and ARM.

```console
$ curl -fsSL -o basalt https://github.com/leonardomb1/basalt/releases/latest/download/basalt-x86_64-linux
$ chmod +x basalt
$ ./basalt run -c "SELECT 1 AS hello;"
```

## Run a script file

Save a lesson's script as `daily.sql`. `check` reads it without running anything:
every name, type and parameter is checked, and a mistake comes with its line. `run`
runs it, `-p` binds its parameters:

```console
$ basalt check daily.sql
ok: daily.sql checks out
$ basalt run daily.sql -p since=2026-04-01
Loaded 12 rows into daily.parquet in 41ms
```

A script that checks out runs from a scheduler (cron, Airflow, Windmill, a CI
job) as it ran by hand. `--log-format json` gives a log a machine reads, with a
`run_complete` event that says what was read and written. See
[Shell scripts and schedules](../tools/shell.md) for cron and systemd,
[Calling basalt from a program](../tools/programs.md) for other languages, and
[Command line](../tools/cli.md) for every option.

## Explore interactively

`basalt repl` opens an interactive session with completion, history and the plan of a
query on demand. A Jupyter notebook drives the same engine through the
[kernel](../tools/kernel.md).

## Reach databases and object storage

A connection names a database once; its tables are then `name.schema.table`, read and
written like files. The password comes from the environment (`ERP_USER` and
`ERP_PASS` for a connection named `erp`), never from the script:

```sql
CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'sql.internal', database = 'sales');

LOAD INTO 's3://lake/bronze/orders/' UPSERT ON (order_id) AS
SELECT order_id, customer_id, sku, qty, ordered_at, status
FROM erp.dbo.orders
WHERE ordered_at >= today() - INTERVAL 3 DAY;
```

That script reads three days of a SQL Server table and merges them into a Delta
table on S3: the filter runs in the database, only the rows it keeps cross the
network, and a rerun merges the same rows again rather than doubling them. The
databases are PostgreSQL, MySQL, SQL Server, StarRocks, Doris and ClickHouse; the storage is
S3 (and anything that speaks it), Azure Blob Storage, SFTP, FTP, SMB shares
and HTTP APIs. See [Connections](../language/connections.md) and
[Sources](../language/sources.md).

## Catalogs

Lake tables are often registered in a catalog rather than reached by their folder.
An Iceberg REST catalog and Unity Catalog are connections too, their tables named
`conn.schema.table`:

```sql
CREATE CONNECTION lake TYPE iceberg OPTIONS (uri = 'https://catalog.example.com', warehouse = 's3://lake/');
CREATE CONNECTION uc   TYPE unity   OPTIONS (uri = 'https://uc.example.com', catalog = 'main');

LOAD INTO lake.sales.orders UPSERT ON (order_id) AS SELECT * FROM erp.dbo.orders;
SELECT region, sum(amount) AS revenue FROM uc.sales.daily GROUP BY region;
```

## Where to go next

- [Scripts](../language/scripts.md): `@include`, modules and the rest of the script language.
- [LOAD INTO](../language/load-into.md): every way of writing, staging and merging.
- [File formats](../language/formats.md): CSV, Parquet, JSON, Excel, Avro, XML, Delta and Iceberg in depth.
- [Scalar functions](../reference/functions.md): the full function reference.
- [Playground](../playground.md): an editor to try your own scripts in the browser.
