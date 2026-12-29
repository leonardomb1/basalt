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

## Performance

TPC-H at scale factor 10 (60 million `lineitem` rows) on an 8-core server, 8 threads,
best of five. Lower is better, and bold is the best of each row.

| | basalt 0.20.2 | DuckDB 2.0 | ClickHouse 26.12 | Polars 2.2 | DataFusion 56 |
|---|---|---|---|---|---|
| The 22 TPC-H queries¹ | 1.35 | 1.36 | 2.08 | **1.06** | 2.27 |
| 10 other queries¹ | **1.20** | 1.45 | 1.67 | 1.88 | 2.41 |
| Typical peak memory² | **203 MB** | 457 MB | 1267 MB | 461 MB | 1073 MB |
| CSV → Parquet | 11.1 s | 10.6 s | **8.5 s** | **8.5 s** | 11.7 s |
| Parquet → CSV | 15.3 s | 17.3 s | **5.5 s** | 13.6 s | 6.2 s |
| NDJSON → Parquet | **9.7 s** | 13.0 s | 16.1 s | 15.5 s | 16.9 s |
| Parquet → PostgreSQL³ | **0.77 s** | 1.44 s | 2.71 s | 2.36 s | — |
| MySQL → Parquet³ | **0.77 s** | 3.83 s | 0.88 s | 0.93 s | — |

¹ How many times the fastest engine's time, on average: 1.00 is the fastest on every
query. ² The median over the 32 queries. ³ 1.5 million `orders` rows.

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
