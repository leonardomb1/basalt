# Getting started

Download the binary for Linux from the latest release (`basalt-x86_64-linux`
for x86-64 with AVX2; `-baseline` without AVX2, `-avx512` with AVX-512, and
`basalt-aarch64-linux` for ARM):

```console
$ curl -fsSL -o basalt https://github.com/leonardomb1/basalt/releases/latest/download/basalt-x86_64-linux
$ chmod +x basalt
```

Or build it from a copy of the repository with
[Zig 0.15.2](https://ziglang.org/download/); the binary is `zig-out/bin/basalt`:

```console
$ zig build -Doptimize=ReleaseFast
```

### As a container

The image runs on amd64 and arm64. Mount the folder with your scripts:

```console
$ docker run --rm -v "$PWD:/scripts:ro" -w /scripts ghcr.io/leonardomb1/basalt run pipeline.sql
```

A script that writes into that folder needs it mounted without `:ro`, and
`-u "$(id -u):$(id -g)"` before the image's name, as the image's own user cannot
write there.

## A first query

Save this as `orders.csv`:

```text
id,region,amount,placed_at
1,north,120.50,2026-03-01
2,south,80.00,2026-03-01
3,north,42.25,2026-03-02
4,east,310.00,2026-03-02
5,south,15.75,2026-03-03
```

A `SELECT` on its own prints its rows. `-c` runs a script given on the command
line:

```console
$ basalt run -c "SELECT * FROM 'orders.csv' LIMIT 3;"
id  region  amount  placed_at
--  ------  ------  ----------
1   north   120.5   2026-03-01
2   south   80      2026-03-01
3   north   42.25   2026-03-02
(3 rows)
```

The file's extension picks the reader, and the column types are read from the
data: `amount` is a number and `placed_at` a date. Queries are SQL:

```console
$ basalt run -c "SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue
                 FROM 'orders.csv' GROUP BY region ORDER BY revenue DESC;"
region  orders  revenue
------  ------  -------
east    1       310
north   2       162.75
south   2       95.75
(3 rows)
```

## A first load

A script in a file can take parameters and write its result instead of
printing it. Save this as `daily.sql`:

```sql
PARAM since DATE DEFAULT '2026-03-02';

LOAD INTO 'daily.parquet' AS
SELECT placed_at AS day, region, SUM(amount) AS revenue
FROM 'orders.csv'
WHERE placed_at >= $since
GROUP BY placed_at, region
ORDER BY day, region;
```

`check` validates a script without running it — every name, type and
parameter — and `run` executes it. `-p` binds a parameter:

```console
$ basalt check daily.sql
ok: daily.sql checks out
$ basalt run daily.sql
Read 5 rows, loaded 3 into daily.parquet in 86ms (58 rows/s, 12 lanes)
$ basalt run daily.sql -p since=2026-03-01
Loaded 5 rows into daily.parquet in 90ms (55 rows/s, 12 lanes)
```

A mistake is reported where it is, before anything runs:

```console
$ basalt check -c "SELECT regoin FROM 'orders.csv';"
<command>:1:8: error: unknown field `regoin`
```

## Seeing the plan

`EXPLAIN` prints how a query will run without running it:

```console
$ basalt run -c "EXPLAIN SELECT region, SUM(amount) AS revenue FROM 'orders.csv'
                 WHERE amount > 50 GROUP BY region;"
Summary
  Sink: stdout (default)
  Path: csv parallel aggregate, unless a quoted field holds a newline
plan
└─ aggregate (#1)  by region; sum(amount)
   │  schema: region:string?  revenue:float?
   └─ filter (#2)  amount > 50
      │  schema: id:int?  region:string?  amount:float?  placed_at:date?
      └─ scan (#3)  csv orders.csv
            schema: id:int?  region:string?  amount:float?  placed_at:date?
```

## Next

- [Scripts](language/scripts.md) describes what a script may hold.
- [Connections](language/connections.md) reaches databases, APIs and file servers.
- [Sources](language/sources.md) and [LOAD INTO](language/load-into.md) list what
  can be read and written.
- [REPL](tools/repl.md) is the interactive way to explore data.
