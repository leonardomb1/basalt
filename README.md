# basalt

**Move data with SQL scripts.** A data movement engine with a parallel,
vectorized query engine, in a single static binary: read from files, object
storage, file servers, databases and APIs, transform with real SQL (joins,
window functions, subqueries, aggregates), and write the result to a file, a
bucket, a share or a table.

[![CI](https://github.com/leonardomb1/basalt/actions/workflows/ci.yml/badge.svg)](https://github.com/leonardomb1/basalt/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/leonardomb1/basalt/graph/badge.svg)](https://codecov.io/gh/leonardomb1/basalt)
[![Release](https://img.shields.io/github/v/release/leonardomb1/basalt)](https://github.com/leonardomb1/basalt/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

[Documentation](https://leonardomb1.github.io/basalt/) ·
[Tutorial](https://leonardomb1.github.io/basalt/tutorial/index.html) ·
[Playground](https://leonardomb1.github.io/basalt/playground.html) ·
[Language](https://leonardomb1.github.io/basalt/language/scripts.html) ·
[Functions](https://leonardomb1.github.io/basalt/reference/functions.html) ·
[Connectors](https://leonardomb1.github.io/basalt/connectors/databases.html)

**Try it without installing anything:** the [tutorial](https://leonardomb1.github.io/basalt/tutorial/index.html)
teaches the language with examples that run in your browser, and the
[playground](https://leonardomb1.github.io/basalt/playground.html) runs your own
scripts there, on the same engine built for WebAssembly.

![One script joins orders in PostgreSQL with a product catalog as Parquet in S3 and today's exchange rate from a web API, loads the result into a Parquet file, reads it back, and shows the plan it ran, with the filter and the catalog's keys sent into the PostgreSQL query](.github/assets/demo.gif)

The first five examples run as written, against public data; paste one into
`basalt run -c "..."` or a `.sql` file.

A CSV on the web, summarized into a local Parquet file:

```sql
LOAD INTO 'survival.parquet' AS
SELECT Pclass AS class, Sex AS sex, count(*) AS passengers,
       round(avg(Survived) * 100, 1) AS survived_pct
FROM 'https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv'
GROUP BY Pclass, Sex;
```

```console
$ basalt run titanic.sql
Read 891 rows, loaded 6 into survival.parquet in 320ms (2,784 rows/s)
$ basalt run -c "SELECT * FROM 'survival.parquet' ORDER BY class, sex;"
class  sex     passengers  survived_pct
-----  ------  ----------  ------------
1      female  94          96.8
1      male    122         36.9
2      female  76          92.1
2      male    108         15.7
3      female  144         50
3      male    347         13.5
(6 rows)
```

A JSON feed, its rows in a nested array, its fields in nested objects:

```sql
SELECT json_get(properties, 'place') AS place,
       CAST(json_get(properties, 'mag') AS DOUBLE) AS magnitude
FROM 'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson'
  WITH (format = 'json', items = 'features')
ORDER BY magnitude DESC LIMIT 5;
```

A REST API, through a connection that names its base URL (retries, paging and
auth are options of the connection and the read):

```sql
CREATE CONNECTION gh TYPE http OPTIONS (base_url = 'https://api.github.com');

SELECT tag_name, CAST(published_at AS DATE) AS published, json_get(author, 'login') AS author
FROM gh.GET('/repos/duckdb/duckdb/releases', per_page = 10)
ORDER BY published DESC;
```

A 50 MB Parquet file over HTTPS, read by ranged requests: only the two columns
the query uses are fetched.

```sql
SELECT payment_type, count(*) AS trips, round(avg(tip_amount), 2) AS avg_tip
FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet'
GROUP BY payment_type ORDER BY trips DESC;
```

Sources federate: each side of a join can come from anywhere. Taxi trips from
that Parquet file, joined to the zone names in a CSV at another URL:

```sql
SELECT z.Borough AS borough, count(*) AS trips, round(avg(t.total_amount), 2) AS avg_fare
FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet' t
JOIN 'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv' z
  ON t.PULocationID = z.LocationID
GROUP BY z.Borough ORDER BY trips DESC;
```

```console
borough        trips    avg_fare
-------------  -------  --------
Manhattan      2646948  22.38
Queens         273128   68.25
Brooklyn       25258    32.81
Unknown        10360    29.36
Bronx          6905     35.7
N/A            1658     93.43
EWR            295      104.2
Staten Island  72       55.09
(8 rows)
```

A script is parsed, type-checked and planned before a row is read, so a typo
fails at once, not an hour into a load; `basalt check` finds it without running
anything wherever the columns are known offline, as for a local file:

```console
$ basalt run -c "SELECT Pclass, Survivd FROM 'https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv';"
<command>:1:16: error: unknown field `Survivd`
```

The same shape joins two databases on the way into a lake, each `WHERE` run by
the database it filters:

```sql
CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'sql.internal', database = 'erp');
CREATE CONNECTION sales TYPE postgres OPTIONS (host = 'pg.internal', database = 'sales');

LOAD INTO 's3://lake/silver/paid_orders.parquet' AS
SELECT o.id, o.amount, o.placed_at, c.segment, c.region
FROM erp.dbo.orders o
JOIN sales.public.customers c ON c.id = o.customer_id
WHERE o.status = 'paid';
```

An API can be called per row, too. Documents split into chunks, each chunk sent to
an embeddings model in batches of 128, and the vectors upserted into pgvector; a
rerun skips the chunks the table already holds, so it pays only for new text:

```sql ignore
CREATE CONNECTION ai TYPE http OPTIONS (base_url = 'https://api.openai.com',
    auth = 'bearer', token = env('OPENAI_API_KEY'));
CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'pg.internal', database = 'search');

CREATE FUNCTION embed(input) RETURNS TABLE AS
  SELECT CAST(embedding AS LIST(DOUBLE)) AS embedding
  FROM ai.POST('/v1/embeddings')
  WITH (body_type = 'json', body = '{"model": "text-embedding-3-small", "input": ${input}}',
        items = 'data', batch = 128);

LOAD INTO pg.public.doc_chunks UPSERT ON (doc_id, no) AS
SELECT d.id AS doc_id, c.no, c.text, sha256(c.text) AS text_hash, e.embedding
FROM 'docs.parquet' d
CROSS JOIN UNNEST(text_chunks(d.body, 1000, 200)) AS c
CROSS JOIN LATERAL embed(c.text) e
WHERE sha256(c.text) NOT IN (SELECT text_hash FROM pg.public.doc_chunks);
```

## Install

A prebuilt binary for Linux, statically linked; pick the one for your CPU:

| Binary | CPU |
|---|---|
| `basalt-x86_64-linux` | x86-64 with AVX2 (Haswell, Zen and on): the default |
| `basalt-x86_64-linux-baseline` | any x86-64, for CPUs and VMs without AVX2 |
| `basalt-x86_64-linux-avx512` | x86-64 with AVX-512 (Skylake-SP, Ice Lake, Zen 4 and on) |
| `basalt-aarch64-linux` | 64-bit ARM (Graviton, Ampere, Raspberry Pi 4, Docker on Apple silicon) |

```console
curl -fsSL -o basalt https://github.com/leonardomb1/basalt/releases/latest/download/basalt-x86_64-linux
chmod +x basalt
./basalt help
```

A container image for amd64 and arm64, with scripts mounted rather than baked in:

```console
docker run --rm -v "$PWD:/scripts:ro" -w /scripts ghcr.io/leonardomb1/basalt check pipeline.sql
```

From source, with [Zig 0.15.2](https://ziglang.org/download/):

```console
zig build -Doptimize=ReleaseFast
./zig-out/bin/basalt help
```

In a browser, Node, Deno or Bun: `basalt.wasm` and its module `basalt.mjs`, attached
to each release, run scripts over files handed to them in memory: every format,
Delta and Iceberg, without the network, on one thread
([WebAssembly](docs/tools/wasm.md)); the book's
[playground](https://leonardomb1.github.io/basalt/playground.html) is one.

```js
import { Basalt } from "./basalt.mjs";

const db = await Basalt.load(await fetch("basalt.wasm"));
db.writeFile("sales.csv", "region,amount\nnorth,10\nsouth,7\n");
db.query("LOAD INTO 'sales.parquet' AS SELECT * FROM 'sales.csv';");
const parquet = db.readFile("sales.parquet");
```

## What it reads and writes

| | read | write |
|---|---|---|
| **Files** — CSV (any delimiter, Latin-1 and CP1252), Parquet, Arrow IPC, Excel, JSON and NDJSON, XML, Avro | ✓ | ✓ |
| **Record files** — fixed-width and bank or EDI lines a query composes | | ✓ |
| **Compressed and archived** — `.gz`, `.zst`, a member of a `.zip` | ✓ | `.gz` (CSV, JSON, XML) |
| **Delta Lake** — time travel, history and restore, the change data feed; append, replace, upsert, update and delete (copy-on-write, deletion vectors); table features, constraints, generated and identity columns; UniForm | ✓ | ✓ |
| **Apache Iceberg** — format versions 1 to 3 read, 2 and 3 written; time travel, history and rollback; append, replace, upsert (copy-on-write or equality deletes), update and delete; partition, schema and sort order evolution; row lineage | ✓ | ✓ |
| **Lake catalogs** — Iceberg REST catalogs, Unity Catalog and its catalog-managed tables | ✓ | ✓ |
| **Object storage** — S3 and S3-compatible, Azure Blob / ADLS Gen2 | ✓ | ✓ |
| **File servers** — SFTP, Windows and Samba shares (SMB 2.1–3.1.1, NTLMv2 or Kerberos); FTP | ✓ | ✓ (not FTP) |
| **Databases** — PostgreSQL, MySQL, SQL Server, StarRocks, Apache Doris, ClickHouse | ✓ | ✓ |
| **Change feeds** — SQL Server CDC, PostgreSQL logical decoding and a Delta table's feed, applied to any table by `UPSERT ... USING changes` | ✓ | ✓ |
| **HTTP APIs** — paginated REST, with bearer, basic, OAuth2 and login flows; an endpoint called per row, in ordered batches (embeddings, geocoding, enrichment) | ✓ | |
| **Standard input and output** — `FROM STDIN` reads CSV, JSON, NDJSON or XML; a final `SELECT` prints a table, CSV, TSV, JSON or Arrow | ✓ | ✓ |

A folder — local, remote or a storage prefix — reads as one table, and so does a
local pattern (`'data/hits_*.parquet'`). Parquet is
read by column and row group, over the network too, so a narrow query fetches
only what it needs. A connection named `erp` takes its login from `ERP_USER` and
`ERP_PASS`, so scripts carry no secrets.
Each connector's page in the [documentation](https://leonardomb1.github.io/basalt/)
has the details.

## Lake tables

A folder with a `format` is a Delta or Iceberg table: the first load creates it, later
ones append, merge (`UPSERT ON`), update or delete, and every write is a version a
read can go back to. Spark reads and writes the same tables, and DuckDB, ClickHouse,
Polars and DataFusion read what basalt writes.

![A Delta table created from a CSV, merged into and deleted from, its history listed and two earlier versions counted, then copied into an Iceberg table partitioned by month and queried](.github/assets/lake.gif)

`CALL delta_optimize` and `iceberg_optimize` compact small files and the deletes
that updates leave behind; `delta_vacuum`, `delta_restore`, `iceberg_expire_snapshots`,
`iceberg_rollback` and `iceberg_remove_orphan_files` keep the tables tidy. See the
[tutorial's lesson](https://leonardomb1.github.io/basalt/tutorial/lake-tables.html) and
[File formats](https://leonardomb1.github.io/basalt/language/formats.html#delta-lake).

## Reuse

`CREATE FUNCTION` names an expression, a block of statements or a parameterized
query (a table function, read with `FROM name(...)`). Every file is a module:
what it declares is its own until it says `EXPORT FUNCTION` (or `EXPORT
CONNECTION`, `PARAM`, `LET`), and only a file that includes it directly sees
that. A file of declarations is a library: `@include 'lib/finance.sql' AS fin;`
makes its exports `fin.name(...)`, and a library can live in a repository,
pinned to a version and a hash:

```sql ignore
@include 'github.com/acme/sql-kit/finance.sql@v1.2.0' AS fin;

SELECT fin.business_days(opened, closed) AS sla FROM 'tickets.csv';
```

`basalt check --pin` fetches a remote library and records its SHA-256 in
`basalt.sum` beside the script; a run refuses a library that is not pinned or no
longer matches, and runs pinned ones from a local cache, with no network. See
[Scripts](https://leonardomb1.github.io/basalt/language/scripts.html).

## Commands

```console
$ basalt run pipeline.sql -p since=2026-01-01   # run once; -p binds a PARAM
$ basalt check pipeline.sql                     # validate without connecting
$ basalt check --pin pipeline.sql               # ...and pin its remote @includes
$ basalt repl                                   # an interactive session
$ basalt kernel                                 # a session a notebook or editor drives
```

`run` takes `--format table|json|csv|tsv|arrow` for what it prints, and `-j N`
for parallel lanes. Exit code `75` means a transient failure worth retrying,
`1` a permanent one. See [Command line](https://leonardomb1.github.io/basalt/tools/cli.html).

## Interactive

`basalt repl` is a session to explore and move data by hand, with the language
and the connectors of a script:

![A REPL session: a query completes a table name with Tab, a loop exports one Parquet file per country to S3 with live progress, and a large join opens in the full-screen viewer, sorted, filtered and searched](.github/assets/repl.gif)

- **An editor for the entry** — highlighting as you type, multi-line entries,
  brackets and quotes that close themselves, undo, history search (`^R`), and a
  parse error shown with a caret under its column.
- **Tab completes** keywords, functions, `$params`, paths, a connection's tables
  and the columns of every table or file the entry names, asked of the source
  once per session.
- **Results fit the terminal** — types under the names, values coloured by type,
  the middle rows and columns elided, and the true size in the footer.
- **`\view`** opens the last result full-screen: scroll it, sort by a column,
  filter as you type (`Tea`, `>= 100`, `!= 0`) and find across every column.
- **A load shows its progress** — what moves where, rows, rate and clock — and
  a `FOR EACH` reports each target as it finishes.
- **`\connect`** builds a connection from a form, and `\save` keeps the session's
  connections in `~/.config/basalt/repl.sql` for the next one.

See [REPL](https://leonardomb1.github.io/basalt/tools/repl.html).

## Performance

Against DuckDB, ClickHouse Local, Polars and DataFusion on TPC-H scale factor 1 as
Parquet (6 million `lineitem` rows), the same tables as Iceberg and Delta tables, and
moving its 1.5 million `orders` rows out of and into PostgreSQL, MySQL and SQL Server,
on a bare-metal server (AMD Ryzen 7 PRO 8700GE, 8 cores), each engine run as a process
with 8 threads, best of three; every engine's answers match DuckDB's, and every load
lands all its rows. A query's time is its wall time less the engine's startup; a dash
is something the engine cannot do (DataFusion reads no Iceberg and has no database
connector, only Polars of the others writes lake tables, and only basalt writes SQL
Server). The harness, its queries and the full results with memory are in
[`bench/`](bench/README.md) ([this run](bench/results/2026-12-26-amd-ryzen-7-pro-8700ge-w-radeon-780m-gra.md)).

| | basalt 0.20.0 | DuckDB 2.0 | ClickHouse 26.11 | Polars 2.1 | DataFusion 55 |
|---|---|---|---|---|---|
| startup | **1 ms**, 15 MB | 27 ms, 48 MB | 48 ms, 215 MB | 126 ms, 136 MB | 92 ms, 118 MB |
| `count(DISTINCT)` | **18 ms** | 67 ms | 62 ms | 59 ms | 64 ms |
| `LIKE` over long strings | **45 ms** | 77 ms | 52 ms | 67 ms | 73 ms |
| TPC-H Q6 (filter) | **13 ms** | 24 ms | 30 ms | 18 ms | 28 ms |
| TPC-H Q1 (aggregate) | **38 ms** | **38 ms** | 72 ms | 62 ms | 67 ms |
| TPC-H Q3 (join, top-N) | 31 ms | 41 ms | 71 ms | **28 ms** | 46 ms |
| TPC-H Q5 (six-table join) | 31 ms | 42 ms | 69 ms | **26 ms** | 67 ms |
| TPC-H Q18 (IN, HAVING) | 80 ms | **57 ms** | 74 ms | 59 ms | 146 ms |
| TPC-H Q21 (EXISTS, NOT EXISTS) | **59 ms** | 80 ms | 112 ms | 113 ms | 135 ms |
| running total, `LAG` | 65 ms | 65 ms | **51 ms** | 77 ms | 113 ms |
| `ROLLUP` | **25 ms** | 30 ms | 44 ms | 88 ms | 55 ms |
| `PIVOT` | **13 ms** | **13 ms** | 15 ms | 17 ms | **13 ms** |
| exact median | 95 ms | **56 ms** | 82 ms | 155 ms | 93 ms |
| Q1 over an Iceberg table | **36 ms** | 96 ms | 109 ms | 347 ms | — |
| Q5 over an Iceberg table | **29 ms** | 104 ms | 172 ms | 326 ms | — |
| Q1 over a Delta table | **37 ms** | 97 ms | 151 ms | 114 ms | 237 ms |
| Q5 over a Delta table | **28 ms** | 114 ms | 165 ms | 75 ms | 217 ms |
| `lineitem` Parquet → CSV | 1.27 s | 1.43 s | **0.47 s** | 1.59 s | 0.72 s |
| `lineitem` Parquet → Parquet | **0.32 s** | 0.65 s | 0.72 s | 0.61 s | 1.08 s |
| `lineitem` CSV → Parquet | 1.18 s | 1.13 s | 1.03 s | **0.98 s** | 1.19 s |
| `lineitem` NDJSON → Parquet | **1.03 s** | 1.28 s | 1.79 s | 1.46 s | 1.67 s |
| `lineitem` CSV.gz → Parquet | 1.77 s | 2.20 s | **1.26 s** | 1.44 s | 3.22 s |
| `lineitem` Parquet → Iceberg | **0.77 s** | — | — | 1.78 s | — |
| `lineitem` Parquet → Delta | 0.86 s | — | — | **0.77 s** | — |
| `orders` PostgreSQL → Parquet | 0.47 s | **0.39 s** | 0.99 s | 1.34 s | — |
| `orders` Parquet → PostgreSQL | **1.06 s** | 1.60 s | 3.38 s | 2.51 s | — |
| `orders` MySQL → Parquet | **0.81 s** | 3.83 s | 0.89 s | 1.00 s | — |
| `orders` Parquet → MySQL | **8.59 s** | 17.60 s | 11.00 s | — | — |
| `orders` SQL Server → Parquet | **1.32 s** | — | — | 6.56 s | — |
| `orders` Parquet → SQL Server | 1.21 s | — | — | — | — |
| `orders` PostgreSQL → MySQL | **8.95 s** | 18.20 s | 11.20 s | — | — |

basalt starts in a millisecond and holds the least memory on 18 of the 19 analytical
queries. It is the fastest on 11 of them, level with another engine on three of those:
filters, distinct counts, `LIKE`, `EXISTS`, `ROLLUP`, `PIVOT`, top-N and grouping by a
few keys. On the others, joins, windows and exact medians among them, it takes 1.03 to
1.70 times the fastest engine's time. Lake tables are where it leads most: it is the
fastest on all ten Iceberg and Delta queries, with the least memory on each, and writes
Iceberg fastest, Delta an eighth slower than Polars. It is the fastest into and out of
PostgreSQL, MySQL and SQL Server but for reading PostgreSQL, a table both it and DuckDB
read as page ranges on parallel connections, DuckDB a sixth faster. It copies Parquet to
Parquet without decoding it, and is the fastest at loading NDJSON. A file it writes is
synced to disk before it replaces the target, which the others do not do and a write of
`lineitem` as CSV pays for.

## What sets it apart

DuckDB, ClickHouse, Polars and DataFusion are query engines: fast at answering a
question about data they can read. basalt is built around the rest of a pipeline,
getting data out of the systems that hold it and into the ones that need it:

- **One script across systems.** A join can take a SQL Server table, a Postgres
  table and a CSV on a Windows share, and write the result to a lake or another
  database. Each `WHERE` runs in the database it filters, and a large SQL read is
  split into key ranges (a PostgreSQL table into page ranges) read in parallel.
- **The systems pipelines actually touch.** SFTP, FTP and SMB shares (NTLMv2 or
  Kerberos); SQL Server, StarRocks, Doris and ClickHouse as well as Postgres and MySQL; REST
  APIs with paging, retries and OAuth2; Excel and XML written as well as read;
  fixed-width record files; Latin-1 and CP1252 text; a file inside a `.zip`.
- **Writes the way a target wants them.** `UPSERT` into every database it writes,
  StarRocks and Doris through Stream Load; a `REPLACE` into PostgreSQL, MySQL or
  SQL Server loads a staging table and swaps the rows in one transaction, so readers
  never see an empty table and grants, views and indexes stay.
- **A lake it can maintain.** Delta and Iceberg tables, in a folder or behind an
  Iceberg REST catalog or Unity Catalog, read at any version and written by append,
  replace, upsert, update and delete (copy-on-write, deletion vectors, equality
  deletes, row tracking, the change data feed); compacted, vacuumed, restored and
  rolled back.
- **Change data capture without a server.** `UPSERT ... USING changes` applies a
  change feed, a SQL Server table's CDC, a PostgreSQL table's logical decoding or
  a Delta table's, to any table it writes, each run taking what is new since the
  target's last position.
- **Embeddings and statistics in the same SQL.** Text chunked by `text_chunks`,
  embedded through a model's API per row, stored in pgvector, StarRocks or SQL
  Server 2025 vector columns and searched with `list_cosine_similarity`;
  correlation, regression (`regr_*`), skewness and kurtosis over groups and
  windows, and the elementary math (`ln`, `atan2`, `gcd`, ...) beside them.
- **Checked before it runs.** A whole script is parsed, typed and planned before a
  row is read; `basalt check` does it without connecting. Exit code `75` tells a
  scheduler a failure is worth retrying.
- **Scripts, not just queries.** `PARAM`, `LET`, `FOR EACH` (a load per row, to a
  target named per row), `CASE`, functions and table functions (an API endpoint
  is one), libraries pinned by hash.
- **Easy to run anywhere.** One static binary, no runtime, starting in a millisecond,
  or a WebAssembly module for the browser and JavaScript runtimes; logins from environment variables; `EXPLAIN ANALYZE` shows every request each
  source was sent.

## Development

```console
zig build test          # unit, end-to-end and documentation tests
zig build coverage      # line coverage of src/ (needs kcov)
zig build fuzz -Doptimize=ReleaseSafe   # every fuzz harness, 200000 mutations or 60 s each
zig build wasm && node tests/wasm/smoke.mjs   # basalt.wasm and its smoke test
zig fmt --check src tests tools build.zig
```

`tests/integration/run.sh` runs the connectors against real services in Docker.
The documentation is an [mdBook](https://rust-lang.github.io/mdBook/) in
[`docs/`](docs/); `zig build test-docs` checks every SQL example in it and in
this README.

`tools/demo/record.sh` records this README's terminal demos again, from a release
binary, and `tools/demo/playground.sh` the book's playground GIF, from the latest
release's `basalt.wasm`.

Commit subjects and version numbers follow [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT — see [LICENSE](LICENSE).
