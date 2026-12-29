# Benchmarks

basalt against DuckDB, ClickHouse Local, Polars and DataFusion on TPC-H data:
startup, query time, and memory, peak and average. Results are committed in
[`results/`](results/), one file per run, dated and naming the machine; the
README's table comes from the latest.

## What is measured

- **Every engine runs as a process,** one per query and repetition, and engines
  take turns on each repetition, so warm caches and heat favour none. basalt,
  DuckDB and ClickHouse run as their command-line programs; Polars and DataFusion,
  which have none, as a small Python process that imports the library, registers
  the tables and runs the query.
- **Startup** is that same process running `SELECT 1`, best of three or more.
- **Query time** is the process's wall time, best of `-n`, less the engine's
  startup, so a library that takes 300 ms to import is not charged for it on
  every query. A process that fails or runs past `--timeout` is not tried again.
- **Overall**, the 22 TPC-H queries and the other ten apart: the geometric mean of an
  engine's time over the fastest engine's on each query, how many it was the fastest
  at, and its times added up.
- **Memory** is the process's resident memory: the peak, from the kernel when it
  exits, and the average of samples taken from `/proc` every millisecond while it
  runs. For Polars and DataFusion it includes Python and the library.
- **Threads** are the same for every engine (`--threads`, default all cores):
  `basalt -j`, DuckDB's `threads`, ClickHouse's `max_threads`,
  `POLARS_MAX_THREADS`, DataFusion's target partitions. Memory limits are each
  engine's default.
- **Answers** are checked before anything is timed: `check` runs every query on
  every engine at SF0.01, and with `--sf 10` at the scale that is timed, and compares
  the rows with DuckDB's, numbers within a relative 1e-4, a NULL however an engine
  spells it in CSV and rows that tie in any order; a movement task's
  output is read back and counted, and a database task's target table counted
  against the table it moved.

## The suites

[`analytics/`](analytics/), one query per file: the 22 TPC-H queries as the standard
publishes them, with its validation parameters (Q11's fraction is 0.0001 over the scale
factor, as it asks), comma joins, correlated subqueries and all, so no engine is given a
wording that suits it; and ten of our own, each a path TPC-H leaves out: a star join,
`count(DISTINCT)`, `LIKE` over long strings, grouping by strings, a top-N sort, a top-k
window, a running total with `LAG`, `PIVOT`, `ROLLUP` and an exact median. A table is
written `{lineitem}`, which each engine fills in its own way. `<query>.<engine>.sql`
replaces the query for one engine where it cannot take it or would answer something
else, saying why at its head: basalt asks for the outer table's name before its columns
in the correlated subqueries of Q2, Q4, Q17, Q20 and Q22; ClickHouse needs a setting for
NULLs in Q13 and Q17, a cast in Q8, and its own words for an exact median, `PIVOT` and
the NULLs of `ROLLUP`; DataFusion has no `PIVOT`.

The lake suite: TPC-H Q1, Q3, Q5, Q6 and Q18 again, over the tables as Iceberg and
as Delta tables, which `gen` writes with basalt beside the Parquet files. DuckDB
reads them with its `iceberg` and `delta` extensions, ClickHouse with `icebergLocal`
and `deltaLakeLocal`, Polars with `scan_iceberg` and `scan_delta`, DataFusion a Delta
table through `deltalake`'s dataset; DataFusion reads no Iceberg.

[`movement.json`](movement.json): `lineitem` (6 million rows at SF1, 60 million at SF10) from Parquet
to CSV and to Parquet, from CSV, gzipped CSV and NDJSON to Parquet, from Parquet to
an Iceberg and a Delta table, and a filtered, computed projection of `orders` to
Parquet; each engine's statement written out, as each writes files its own way.
Of the others only Polars writes lake tables: Delta with `write_delta`, Iceberg
through `pyiceberg` with a SQLite catalog.

[`database.json`](database.json): `orders` (1.5 million rows at SF1, which `--db-data` keeps it at when the rest runs at SF10) out of and
into PostgreSQL, MySQL and SQL Server, to and from Parquet, and PostgreSQL to MySQL.
Each engine moves it the way it can: DuckDB through its `postgres` and `mysql`
extensions, ClickHouse through its `postgresql()` and `mysql()` table functions,
Polars reading through ConnectorX and writing to PostgreSQL through ADBC;
DataFusion has no database connector, and SQL Server only basalt writes. A task
that writes starts from an empty table, made before each run and not timed.

## Running

[`Dockerfile`](Dockerfile) holds every engine but basalt, each at the version it names.
basalt is `--basalt`: a release's binary, or a build with the CI's flags. From the
repository's root:

```sh
docker build -t basalt-bench -f bench/Dockerfile bench
B="docker run --rm --network host -u $(id -u):$(id -g) -v $PWD:$PWD -v <data>:<data> -v <tmp>:/work -e TMPDIR=/work -w $PWD basalt-bench"
$B gen --sf 0.01 --data <data>/tpch-sf0.01 --basalt <basalt>
$B gen --sf 10 --big --data <data>/tpch-sf10 --basalt <basalt>
$B check --sf 0.01 --data <data>/tpch-sf0.01 --basalt <basalt>
$B check --sf 10 --data <data>/tpch-sf10 --basalt <basalt>
$B run --sf 10 --data <data>/tpch-sf10 --basalt <basalt> -n 5
```

A run at SF10 with the database suite takes about 50 minutes on the machine of the
latest results. Without Docker the libraries come through `uv run --with duckdb --with
polars --with datafusion --with pyarrow --with deltalake --with
'pyiceberg[pyarrow,sql-sqlite]'`, and DuckDB and ClickHouse are their binaries, on `PATH`
or given with `--duckdb` and `--clickhouse`.

`gen` lays the data out as `parquet/`, `csv/`, `ndjson/`, `iceberg/` and `delta/`,
about 4 GB at SF1 and 40 GB at SF10, and keeps what is already there (`--no-lake` skips the lake
tables); it refuses SF10 and above without `--big`.
`--engine` and `--filter` narrow a run, which then writes no results file; `-v`
shows a differing answer.

The database suite runs only with `--db`, against servers that are up: by default
the integration tests' containers, each setting from `BENCH_PG_HOST`,
`BENCH_MY_PORT`, `BENCH_MS_PASSWORD` and so on. `gen --db` loads `bench_orders`
into each with basalt; Polars needs ConnectorX and the PostgreSQL ADBC driver.

```sh
docker compose -f tests/integration/compose.yaml up -d --wait postgres mysql mssql
$B gen --sf 0.01 --db --data <data>/tpch-sf0.01 --basalt <basalt>
$B check --db --sf 0.01 --data <data>/tpch-sf0.01 --basalt <basalt>
$B gen --sf 1 --db --data <data>/tpch-sf1 --basalt <basalt>
$B run --db --sf 10 --data <data>/tpch-sf10 --db-data <data>/tpch-sf1 --basalt <basalt> -n 5
```

## Comparing two builds, and scaling

```sh
python3 bench/bench.py ab --a <baseline basalt> --b <candidate basalt> --data <data>/tpch-sf1 -n 10
python3 bench/bench.py ab --a <basalt> --data <data>/tpch-sf1 -n 10            # the noise floor
python3 bench/bench.py scale --basalt <basalt> --data <data>/tpch-sf1 --threads-list 1,2,4,8,16
```

`--suite database` takes the database tasks into `ab` and `scale`, whose `all`
is analytics and movement. `ab` runs two basalt builds in the order A B B A on every task, so drift favours
neither, and prints each one's median wall time, CPU time (user and system) and
page faults, with the ratio of B's median wall time to A's and a 95% bootstrap
interval: a change is real only when the interval leaves 1. Running it with one
build gives the machine's noise floor; measure it before trusting a difference.
`scale` runs one build at each thread count, printing the median wall time, the
speedup over the first count and the total CPU time against the first's, which
separates work a wider run adds from cores it waits on. Neither samples memory, so
nothing wakes beside the process measured. Both need only Python's standard
library.

Prefer a bare-metal machine with identical cores for numbers that decide a change:
a laptop's mixed performance and efficiency cores, its thermal limits and a VM's
missing hardware counters spread the same run by a third or more.

