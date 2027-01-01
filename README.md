# basalt

[![CI](https://github.com/leonardomb1/basalt/actions/workflows/ci.yml/badge.svg)](https://github.com/leonardomb1/basalt/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/leonardomb1/basalt/graph/badge.svg)](https://codecov.io/gh/leonardomb1/basalt)
[![Release](https://img.shields.io/github/v/release/leonardomb1/basalt)](https://github.com/leonardomb1/basalt/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Move data with SQL.** basalt reads from files, databases, data lakes and APIs,
transforms with SQL, and writes the result to files, databases and data lakes. It is
one small binary with nothing else to install.

[Try it in the browser](https://leonardomb1.github.io/basalt/playground.html) ·
[Tutorial](https://leonardomb1.github.io/basalt/tutorial/index.html) ·
[Documentation](https://leonardomb1.github.io/basalt/) ·
[Connectors](https://leonardomb1.github.io/basalt/connectors/databases.html)

![One script joins orders in PostgreSQL with a product catalog as Parquet in S3 and today's exchange rate from a web API, loads the result into a Parquet file, reads it back, and shows the plan it ran, with the filter and the catalog's keys sent into the PostgreSQL query](.github/assets/demo.gif)

## Examples

A CSV on the web, summarized into a Parquet file:

```sql
LOAD INTO 'survival.parquet' AS
SELECT Pclass AS class, Sex AS sex, count(*) AS passengers,
       round(avg(Survived) * 100, 1) AS survived_pct
FROM 'https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv'
GROUP BY Pclass, Sex;
```

```console
$ basalt run titanic.sql
Read 891 rows, loaded 6 into survival.parquet in 201ms (4,432 rows/s)
```

A Parquet file joined to a CSV, each at its own address:

```sql
SELECT z.Borough AS borough, count(*) AS trips, round(avg(t.total_amount), 2) AS avg_fare
FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet' t
JOIN 'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv' z
  ON t.PULocationID = z.LocationID
GROUP BY z.Borough
ORDER BY trips DESC LIMIT 3;
```

```console
borough    trips    avg_fare
---------  -------  --------
Manhattan  2646948  22.38
Queens     273128   68.25
Brooklyn   25258    32.81
(3 rows)
```

Two databases joined on the way into S3, each `WHERE` run by the database it filters:

```sql
CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'sql.internal', database = 'erp');
CREATE CONNECTION sales TYPE postgres OPTIONS (host = 'pg.internal', database = 'sales');

LOAD INTO 's3://lake/silver/paid_orders.parquet' AS
SELECT o.id, o.amount, o.placed_at, c.segment, c.region
FROM erp.dbo.orders o
JOIN sales.public.customers c ON c.id = o.customer_id
WHERE o.status = 'paid';
```

In a pipe, like any other Unix tool
([more](https://leonardomb1.github.io/basalt/tools/shell.html)):

```console
$ cat orders.csv | basalt run --quiet --format csv -c "
    SELECT region, sum(amount) AS total
    FROM STDIN GROUP BY region ORDER BY total DESC" | column -t -s,
region  total
east    310
north   162.75
south   80
```

## Interactive session

`basalt repl` explores and moves data by hand, with completion asked of the database
itself, a full-screen viewer for results and a form for new connections
([more](https://leonardomb1.github.io/basalt/tools/repl.html)).

![A REPL session: a query completes a table name with Tab, a loop exports one Parquet file per country to S3 with live progress, and a large join opens in the full-screen viewer, sorted, filtered and searched](.github/assets/repl.gif)

## Install

basalt runs on Linux. Pick the binary for your CPU:

| Binary | CPU |
|---|---|
| `basalt-x86_64-linux` | most x86-64, with AVX2 |
| `basalt-x86_64-linux-baseline` | any x86-64 |
| `basalt-x86_64-linux-avx512` | x86-64 with AVX-512 |
| `basalt-aarch64-linux` | 64-bit ARM |

```console
curl -fsSL -o basalt https://github.com/leonardomb1/basalt/releases/latest/download/basalt-x86_64-linux
chmod +x basalt
```

There is also a [container image](https://leonardomb1.github.io/basalt/getting-started.html#as-a-container) and a
[WebAssembly module](https://leonardomb1.github.io/basalt/tools/wasm.html) for browsers and Node.

## What it reads and writes

| | Read | Write |
|---|---|---|
| **Files:** CSV, Parquet, Excel, JSON, XML, Avro, Arrow | ✓ | ✓ |
| **Databases:** PostgreSQL, MySQL, SQL Server, StarRocks, Doris, ClickHouse | ✓ | ✓ |
| **Lake tables:** Delta Lake, Apache Iceberg | ✓ | ✓ |
| **Storage:** S3, Azure | ✓ | ✓ |
| **File servers:** SFTP, Windows shares (SMB) | ✓ | ✓ |
| **REST APIs, FTP** | ✓ | |

## Inside other programs

`basalt kernel` keeps a session open for another program: SQL goes in as JSON lines,
and results come out as Arrow, JSON, CSV or Parquet. It completes and checks SQL for
editors, limits the time, memory and data each query may use, and can hold SQL that
others write to the tables you name
([more](https://leonardomb1.github.io/basalt/tools/kernel.html)). Two projects run on it:

**[vent](https://github.com/leonardomb1/vent)** turns a folder of SQL files into an HTTP
API, and into tools for AI assistants (MCP). This file, `queries/survival.sql`, reads what
the first example wrote:

```sql ignore
PARAM class INT;

SELECT sex, passengers, survived_pct FROM '../survival.parquet' WHERE class = $class;
```

```console
$ vent http queries/
$ curl 'http://127.0.0.1:8080/v1/q/survival?class=1'
{"rows":[{"sex":"female","passengers":94,"survived_pct":96.8},{"sex":"male","passengers":122,"survived_pct":36.9}], ...}
```


## Performance

TPC-H at scale factor 10 (60 million `lineitem` rows) on an 8-core server, 8 threads,
best of five. Lower is better, and bold is the best of each row.

| | basalt 0.20.2 | DuckDB 2.0 | ClickHouse 26.12 | Polars 2.2 | DataFusion 56 |
|---|---|---|---|---|---|
| All 22 TPC-H queries | 5.8 s | 5.6 s | 9.4 s | **4.8 s** | 11.2 s |
| 10 analytics queries¹ | **2.8 s** | 3.2 s | 3.6 s | 4.8 s | 5.5 s |
| Peak memory of a query² | **203 MB** | 457 MB | 1267 MB | 461 MB | 1073 MB |
| CSV → Parquet | 11.1 s | 10.6 s | **8.5 s** | **8.5 s** | 11.7 s |
| Parquet → CSV | 15.3 s | 17.3 s | **5.5 s** | 13.6 s | 6.2 s |
| NDJSON → Parquet | **9.7 s** | 13.0 s | 16.1 s | 15.5 s | 16.9 s |
| Parquet → PostgreSQL³ | **0.77 s** | 1.44 s | 2.71 s | 2.36 s | — |
| MySQL → Parquet³ | **0.77 s** | 3.83 s | 0.88 s | 0.93 s | — |

¹ What TPC-H leaves out: an exact median, `PIVOT`, `ROLLUP`, `count(DISTINCT)`, `LIKE`
over long text, grouping by text, a star join, a top-N and two window functions.
² The median of the 32 queries above. ³ 1.5 million `orders` rows.

[Every query and engine version](bench/results/2026-12-29-amd-ryzen-7-pro-8700ge-w-radeon-780m-gra.md), and [how to run it yourself](bench/README.md).

## Development

```console
zig build test
zig fmt --check src tests tools build.zig
```

Building needs [Zig 0.15.2](https://ziglang.org/download/).
[CONTRIBUTING.md](CONTRIBUTING.md) has the other test suites, how commits are named and
how releases are numbered.

## License

[MIT](LICENSE)
