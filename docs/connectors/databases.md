# SQL databases

Postgres, MySQL, SQL Server, StarRocks, Doris and ClickHouse are read with a SQL
query and written by bulk load or insert; their options are listed under
[Connections](../language/connections.md). What is particular to each follows.

## Timeouts and dead peers

A long extraction is not cut short by a clock: once a session is up, a query
may run, and wait for its first row, as long as the server keeps the connection
alive. What fails is a server that never answers, or one that is gone.

- `connect_timeout` (seconds, default 60, `0` for none) bounds the TCP connect,
  then each read and write until the session is up: TLS, the login and the
  session's setup. A host that never answers, or a server that accepts the
  connection and then goes silent, fails with `ConnectionTimedOut` naming the
  host and phase, as `db.internal:5432: connect did not answer within 60 s` or
  `db.internal:5432: login did not answer within 60 s`. On macOS the TCP connect
  is left to the operating system, which gives up after about 75 s.
- `query_timeout` (seconds, default `0`, none) keeps a limit on once the session
  is up, for a server that is alive but wedged. It is the longest a read may wait
  for a byte, or a write for the server to take one, not a deadline for the whole
  query: a query that takes longer than this before its first row fails too, as
  does a load the server stops reading for that long. A read's error names the
  host, as `db.internal:5432: no reply within query_timeout (300 s)`.
- On Linux, a server that dies or drops off the network mid-query is noticed by
  TCP keepalive (probes after 60 s idle, every 15 s) and by a fifteen-minute
  limit on sent data left unacknowledged: either way the run fails within about
  fifteen minutes instead of hanging. That limit also ends a load into a server
  that is up but has stopped reading for fifteen minutes; a shorter stall, such as
  a lock wait or log growth, is ridden out. Elsewhere the operating system's
  keepalive defaults apply (about two hours idle on macOS).

These failures, and a server that resets or closes the connection, exit with
code 75, so a scheduler can rerun. Both options are whole numbers, checked
before the run like `port`, and also taken by `sftp` and `smb` connections.
StarRocks' and Doris' `connect_timeout` and `query_timeout` cover the FE's
MySQL port. `connect_timeout` also bounds each stream load's connect to its
load URL; once connected, the HTTP request keeps its own limit.

## Reused connections and retries

A run keeps a connection open between its queries to one server and login, so a
statement's schema probe, its catalog questions and its read log in once, and the
next statement reuses that login (up to four idle per server). A connection is kept
only once its reply was read to the end outside any transaction, so an idle one
holds no lock the run's own writes could wait on; one the server or a proxy
dropped while idle is noticed on its next query and dialed again.

A query is sent again, with backoff, until its first row: on a network failure,
and when the server rolled it back under contention and says to run it again — a
deadlock victim, a serialization failure, a lock wait that timed out. So is every
write, each being a statement of its own whose failure left nothing behind: a
batch of INSERT or UPSERT rows, a bulk segment (on a fresh connection), and each
step of a REPLACE. Past five tries or 30 s of waiting the run fails, a write that
kept losing to contention as `LockConflict`, exit 75 like a network failure
([exit codes](../tools/cli.md)).

## Joins in the database

A join between tables of one PostgreSQL, MySQL, SQL Server or ClickHouse connection runs in
that database, as one query, wherever its answer is the engine's own ([Join
pushdown](../language/pushdown.md)): a database usually joins its tables on
their indexes far faster than their rows cross the wire, and an aggregate or a
top-N over the join then runs there too. `join_pushdown = false` in the
connection's `OPTIONS` keeps every join between its tables in the engine, as
`WITH (join_pushdown = false)` after a join keeps that one:

```sql
CREATE CONNECTION legado TYPE mysql OPTIONS (host = 'mysql.internal', database = 'erp', join_pushdown = false);
```

On SQL Server, which compares text ignoring trailing spaces under every
collation (and case under the default one), a join on text keys under a binary
collation — a Protheus `RA_CC = CTT_CUSTO` between `char(n)` columns under
`Latin1_General_BIN` — runs there with the keys' byte lengths compared too, so
`LEFT JOIN`s and an aggregate or a top-N over the join run there as well; under
any other collation an inner join runs there with the engine checking each pair
again byte for byte, which keeps an aggregate or a top-N over it in the engine,
and a `LEFT JOIN` on a text key stays in the engine. A join on numbers, `float`s
included, dates, `datetime`s and the other temporal types of one declared type
to the microsecond, `bit`s or `uniqueidentifier`s runs there as is. StarRocks
and Doris keep their joins in the engine for now, and take no `join_pushdown`.

## PostgreSQL and MySQL

Every session runs in UTC, the zone basalt's timestamps are in: PostgreSQL's
with `TimeZone=UTC`, MySQL's with `SET time_zone = '+00:00'` (the offset form,
which needs no time-zone tables on the server). A PostgreSQL `timestamptz` and a
MySQL `TIMESTAMP` therefore read as the same UTC instant whatever the server's
or database's default zone, a timestamp loaded into a MySQL `TIMESTAMP` column
is stored as that UTC instant, and a pushed-down timestamp literal compares in
UTC. A `DATETIME`, a PostgreSQL `timestamp` and StarRocks' and Doris' columns
carry no zone and read as written.

The session zone also sets the server's own clock in basalt's sessions. On
MySQL, StarRocks and Doris, `NOW()`, `CURRENT_TIMESTAMP` and `FROM_UNIXTIME` in
a query basalt sends give UTC. On MySQL so does a `DATETIME` column's `DEFAULT`
or `ON UPDATE CURRENT_TIMESTAMP` filled by a row basalt writes, and on
PostgreSQL a `timestamp` column's `DEFAULT now()` is the UTC wall-clock time.
StarRocks and Doris are written by Stream Load, outside the session, so their
defaults keep the server's zone, as do other sessions on the same server.

A PostgreSQL `bytea` reads as `BYTES`, decoded from whichever `bytea_output`
format the server uses, and a PostgreSQL `time` as `TIME`. A basalt `TIME` is a
time of day below `24:00:00`, so PostgreSQL's `24:00:00` fails the read, naming
the column, rather than read as midnight; a `timetz` reads as text. A MySQL
`TIME` reads as text: it may hold an elapsed time (`-838:59:59` to `838:59:59`)
that no time of day can, and `CAST(t AS TIME)` reads one that is a time of day.

A MySQL `BIGINT UNSIGNED` reads as `DECIMAL(20,0)`, as a Parquet `UINT64` and an
Arrow `UInt64` do, so every value up to 18446744073709551615 reads exactly. A
`BIGINT UNSIGNED` primary key still splits a read under `-j`, over its whole
unsigned range.

Under `-j`, a PostgreSQL table (or materialized view) the catalog estimates at
200K rows or more reads in page ranges, cut by `ctid`, with no key or index: each
range is a TID range scan, which PostgreSQL 14 brought. One read-only transaction
exports its snapshot and every lane reads under it, so the lanes see the table at
one moment, as a single read does; that transaction stays open until the
statement ends. A view, a partitioned table, an older server, or one that exports
no snapshot is cut by key ranges instead, as the other databases are: a
single-column integer, date or uuid primary key, from 2M rows. `SPLIT BY (col)`
cuts by `col` all the same, and `WITH (splits = n)` sets the number of ranges and
cuts a smaller table too.

## StarRocks

A `starrocks` connection is both ends: `LOAD INTO sr.t` writes by stream load
(`be_url`), and `FROM sr.db.t` / `sr.QUERY($$...$$)` reads through the FE's
MySQL protocol (`fe_host`/`host`, `fe_port`/`port`, default 9030) with the same
`user`/`password` — no second `mysql` connection pointed at the FE is needed.
Reads get everything a SQL source gets: `WHERE` and whole-aggregate pushdown in
the StarRocks dialect, key-range splits under `-j`, and `FOR EACH ROW OF
(sr.QUERY(...))` discovery. `tls = 'require'` (or `'insecure'` for a
self-signed certificate) encrypts the FE connection, its DDL and catalog queries
included; it is needed where the FE authenticates by LDAP, as basalt sends a
password in clear text (`mysql_clear_password`) only over TLS, here and on a
`mysql` connection alike.

Before a load, the target's database and table are created only if
`information_schema` does not list them (`auto_create = false` skips this
altogether). A role allowed to load into an existing table therefore needs no
CREATE privilege; one that does lack a privilege it needs gets StarRocks' own
message in the error (`starrocks refused 'CREATE TABLE …': Access denied; you
need …`), not only in the log.

A table basalt creates holds a list column as a native `ARRAY` of its element's
type (`ARRAY<DOUBLE>` for an embedding, `ARRAY<ARRAY<BIGINT>>` nested); a struct
or a map column, and a list of them, is `JSON` or text, as before.

A load streams its rows into one stream-load transaction until the body reaches
`load_size` (default `'128MB'`; a size like `'512MB'` or a byte count) or has
been open five minutes, then commits it and starts the next, so rows become
visible a transaction at a time and a failed run leaves the open one
uncommitted. Each transaction is also written to a spool file in the run's
spill directory (`--spill-dir`, counted against `--spill-cap`; on a RAM-backed
`/tmp` that is memory, up to one `load_size` per lane), so a connection lost
along the way — the server restarting, say — resends it under the same label
instead of failing the load. A load the server refuses is not resent: the run
fails with the server's message. An answer that is not a stream load response
(a proxy's error page) is resent only under a status every HTTP path retries
(408, 429, a 5xx other than 501, 505 and 511); under any other error status the
run fails with that status. Loads run in strict mode, so a value too long
for its column, or one that does not convert to the column's type, fails the
load instead of landing as NULL.

`compression = 'gzip'` (the default is `'none'`) sends each transaction's body
as one gzip stream, compressed on the fly at a fast level — about 2.5x smaller
on typical rows, at well over 100 MB/s per lane — for a link slower than the
lane. `load_size` still counts the body before compression, so a transaction
holds the same rows either way; the spool keeps the compressed bytes, and a
resend replays them unchanged.

### Reading over Arrow Flight SQL

```sql
CREATE CONNECTION sr TYPE starrocks OPTIONS (
  host = 'fe.internal', port = 9030, arrow_flight_port = 9408,
  database = 'sales', user = 'etl', password = env('SR_PASSWORD'));

LOAD INTO 'orders.parquet' AS SELECT * FROM sr.orders WHERE o_date >= DATE '2026-01-01';
```

Over the MySQL protocol the backends' columns are turned into text rows and
relayed through the FE, which holds the read to the FE's pace. With
`arrow_flight_port`, the FE's Arrow Flight SQL port (`arrow_flight_port` in
`fe.conf`, StarRocks 3.5.1 on; Doris has it as `arrow_flight_sql_port`), reads go
over Flight instead: the FE plans the query and names where its rows are, and
basalt fetches them as Arrow record batches from there — each backend's own
Flight port when the FE hands out its address, or the FE when it proxies them
(StarRocks' `arrow_flight_proxy_enabled`, on by default). Reading TPC-H SF1's
`lineitem` (6M rows) whole on one backend took 0.6 s over Flight against 1.7 s over
MySQL from StarRocks 4.0, and 0.9 s against 3.2 s from Doris 4.1.

The query is the one a MySQL read sends: the same pushdowns, splits and `QUERY`
text. What comes back is typed as the server holds it: a `BOOLEAN` is `bool`
rather than 0/1, a `LARGEINT` an exact `DECIMAL(38,0)` rather than text, a
`DECIMAL(p,s)` keeps its precision, and `ARRAY`, `MAP` and `STRUCT` columns are
basalt's nested types rather than JSON text. Writes, DML, `execute_on` and the
catalog's DDL still go over the MySQL port (`port`), opened only when one is
needed.

Flight follows the connection's `tls` as the MySQL protocol does, on both ports:
`'require'` verifies the server's certificate and name against the system's CA
certificates and the PEM file `BASALT_CA_BUNDLE` (or `SSL_CERT_FILE`) names, and
`'insecure'` encrypts without verifying. Neither StarRocks nor Doris serves TLS on
its own Flight port, so encrypted Flight is a TLS front before the FE that passes
gRPC on, such as nginx:

```nginx
server {
  listen 9443 ssl;
  http2 on;
  ssl_certificate     /etc/nginx/fe.pem;
  ssl_certificate_key /etc/nginx/fe.key;
  location / { grpc_pass grpc://fe.internal:9408; }
}
```

```sql
CREATE CONNECTION sr TYPE starrocks OPTIONS (
  host = 'fe.example.com', port = 9030, arrow_flight_port = 9443, tls = 'require',
  database = 'sales', user = 'etl', password = env('SR_PASSWORD'));
```

The front must take HTTP/2 over TLS: basalt offers only `h2` by ALPN, as gRPC
needs, and a server that does not choose it is named in the error. Under `tls`,
a place the server names in cleartext (`grpc://`) on another address is refused,
naming it, so the login's token and the rows never cross the network unencrypted.
A StarRocks FE names its own Flight port for its rows, and in proxy mode for the
backends' too, unless `arrow_flight_proxy` points at the front:
`SET GLOBAL arrow_flight_proxy = 'grpcs://fe.example.com:9443'` has it name
`grpc+tls://` places there. A `grpc+tls://` place is reached over TLS even under
`tls = 'off'`, verified as `'require'` verifies.

A StarRocks FE whose JVM lacks `--add-opens=java.base/java.nio=ALL-UNNAMED` in
`JAVA_OPTS` fails Flight calls with `UNKNOWN: Application error processing RPC`
once Arrow's memory allocator first loads (the `starrocks/allin1-ubuntu:4.0.13`
image starts its FE without it); add it and restart the FE.

## Doris

A `doris` connection is the same in every respect — Doris is the project
StarRocks forked from, read through its FE and loaded by stream load — except
for the tables it creates. Doris takes no FLOAT, DOUBLE or STRING column as a
key, so an `APPEND` or `REPLACE` target is a duplicate table with no sort key
(`DISTRIBUTED BY RANDOM`), where StarRocks keys on the first column; an `UPSERT
ON (k)` target is a `UNIQUE KEY` table with merge-on-write, its text keys
`VARCHAR(65533)`, and `PARTIAL COLS` loads as Doris' `partial_columns`.
Timestamps are `DATETIME(6)`, to keep microseconds.

## ClickHouse

```sql
CREATE CONNECTION ch TYPE clickhouse OPTIONS (
  host = 'ch.internal', port = 8123, database = 'events',
  user = 'etl', password = env('CH_PASSWORD'));

LOAD INTO 'daily.parquet' AS
SELECT day, count(*) AS n, sum(amount) AS total
FROM ch.orders WHERE day >= DATE '2026-01-01' GROUP BY day;

LOAD INTO ch.orders_copy REPLACE AS SELECT * FROM 'orders.parquet';
```

A `clickhouse` connection speaks ClickHouse's HTTP interface (port 8123; with `tls =
'require'` HTTPS, usually 8443, its certificate verified, or taken unchecked with
`'insecure'`). The user, password and database go in request headers, not the URL.

**Reads.** A query is sent as written and its rows come back as an Arrow stream, so
the columns arrive typed as the server holds them. Reads get what a SQL source gets:
`WHERE`, aggregates, top-N and joins between the connection's tables run in
ClickHouse in its dialect (`join_pushdown = false` keeps the joins in the engine), and
under `-j` a table of 2M rows or more is read in ranges of the first column of its
sorting key. Every read is sent with `join_use_nulls = 1`, so a `LEFT JOIN`'s
unmatched side is NULL, as SQL has it, where ClickHouse would fill it with each type's
default. `SUM` over an integer column is sent as `accurateCast(SUM(toInt128(x)),
'Int64')`: ClickHouse's own `SUM` of an `Int64` wraps past its range without an
error, where the engine's fails. A date compared in a pushed filter must fall within
1900-01-01 and 2299-12-31, what `Date32` and `DateTime64` hold; one outside stays in
the engine, as ClickHouse would clamp it.

A failure the server meets after rows have started to arrive (a `throwIf`, a memory
limit) fails the read with the server's message, and a reply cut before its end
fails it too, so a lost connection never reads as a shorter result.
`connect_timeout` bounds the login and `query_timeout` each request after it.

Types map as Arrow carries them: `Nullable`, `LowCardinality`, every integer up to
64 bits (a `UInt64` as an exact `DECIMAL(20,0)`), floats, `Decimal`, `Bool`,
`String`, `Date`, `Date32`, `DateTime64`, `Array`, `Map` and `Tuple`. A `FixedString`
keeps the zero bytes that pad it. A table's `Enum`, `UUID`, `IPv4`, `IPv6` and 128-
and 256-bit integer columns, which Arrow carries only in their stored form, are read
as their text (`toString`, by the type the catalog declares); in a `QUERY` they come
as stored unless the query names `toString(col)` itself.

**Writes.** A load is an `INSERT … FORMAT ArrowStream` per segment of about 32 MB,
one per lane under `-j`, the rows written checked against the rows sent. A segment
that fails is not sent again: ClickHouse drops a repeated insert only in a replicated
table, so one whose reply was lost could land twice. A table basalt creates is a
`MergeTree` sorted by the UPSERT's keys or the REPLACE's `primary_key` (by nothing,
`tuple()`, without), every other scalar column `Nullable`; dates are `Date32` and
timestamps `DateTime64(6, 'UTC')`, as `Date` clamps a day before 1970 and a zoneless
`DateTime64` follows the server's time zone; a list, struct or map is ClickHouse's
own `Array`, `Tuple` or `Map`.

- `REPLACE` loads into a staging table made `AS` the target and swaps the two with
  `EXCHANGE TABLES`, at once for every reader, then drops the old rows; a new target
  is the staging table renamed.
- `INSERT INTO ch.t (a, b)` stages its columns and copies them in with one
  `INSERT … SELECT`, the target filling the rest with its defaults.
- `UPSERT ON (k)` stages the rows, refuses a key given twice, then deletes the
  target's rows of the staged keys and inserts the staged rows. ClickHouse has no
  transaction, so these are two statements: a reader between them misses those keys.
- `DELETE` is ClickHouse's lightweight `DELETE FROM`; `UPDATE` is `ALTER TABLE …
  UPDATE … SETTINGS mutations_sync = 2`, which waits for the rewrite. An `UPDATE …
  FROM` another source is refused, as `ALTER TABLE … UPDATE` takes no other rows.
- `CALL execute_on('ch', $$...$$)` sends a statement as written, one per call.

## SQL Server

**Named SQL Server instances:** write `host = 'sql01.corp.local\SALES'`. When a `host`
carries a `\INSTANCE` and no explicit `port` is given, basalt resolves the
instance's TCP port via the SQL Server Browser (UDP 1434) before connecting.
Give an explicit `port` to skip the lookup — the robust choice where UDP 1434
is firewalled but the TDS port is open. (`*.dynamics.com` / Azure SQL are
default-instance cloud endpoints, so this never applies there.)

**Windows authentication (`auth = 'ntlm'` or `'kerberos'`):** authenticates to
an on-prem SQL Server with a domain account. Give the domain either inline —
`user = 'CORP\myuser'` — or as its own option, `domain = 'CORP'`; when both
appear the `domain` option wins and the `CORP\` prefix is stripped off the user
name. Either way it is a login **with an explicit password**, *not* single
sign-on from the host's logged-in identity: basalt runs on Linux, holds no
system ticket, reads no keytab, and always needs `password`.

`auth = 'kerberos'` is for a server or domain that refuses NTLM. It needs the
realm — `realm = 'CORP.LOCAL'`, the domain's DNS name, or a user written
`myuser@CORP.LOCAL` — and asks the KDC for a ticket to `MSSQLSvc/<host>:<port>`
with the resolved port (a named instance's included), so `host` is the server's
DNS name as registered in AD; when it is not (an IP, an alias), `spn` names the
service: `spn = 'MSSQLSvc/sql01.corp.local:1433'`. The KDC is `kdc =
'host[:port]'`, else the one DNS lists for `_kerberos._tcp.<realm>`, else the
realm's own name; AES keys only, RC4 refused, tickets reused until they expire.
The server's reply must prove it holds the service's key, or the login is
refused. The channel is always TLS (`tls = 'off'` is taken as `'require'`).
Extended Protection set to *Required* on the server is not supported.

Encryption is mandatory for `auth = 'ntlm'`: `tls = 'off'` is a plan-time
error, refused before any socket opens, because an unencrypted NTLM exchange
hands the challenge/response to any passive observer for offline cracking.
`tls = 'require'` verifies the server certificate and is the right setting;
`tls = 'insecure'` encrypts without verifying and is accepted, since on-prem
instances usually present a self-signed certificate — but an unverified channel
still leaves an active man-in-the-middle able to relay the handshake. Point
`BASALT_CA_BUNDLE` at the PEM of your internal CA and use `tls = 'require'` to
close that gap. The NTLM response names `MSSQLSvc/<host>:<port>` (or `spn`) as
its target and, when the server's challenge carries a timestamp as Windows'
does, a MIC over the three handshake messages, so a server that checks them
refuses it relayed to another service or altered in flight. It is not bound to
the TLS channel, so Extended Protection set to *Required* refuses it. Note that
NTLMv2 never puts the password on the wire — only a
challenge-response derived from it — whereas a SQL login sends it under
LOGIN7's trivially reversible scrambling, so on an unverified channel NTLM is
the stronger of the two, not the weaker.

**Text:** `varchar`, `char` and `text` read by the code page of their column's
collation, which every result carries:

- A windows-1252 collation (`Latin1_General_*`, `SQL_Latin1_General_CP1_*`,
  `French_*`, `Modern_Spanish_*` and the other Western European ones) is
  transcoded with the table a `cp1252` CSV uses. Its five unassigned bytes
  (0x81, 0x8D, 0x8F, 0x90, 0x9D) read as the C1 controls of the same number, as
  Windows' code page 1252 best-fit table, the WHATWG Encoding standard and MySQL
  read them.
- A `_UTF8` collation (SQL Server 2019 and later) reads as UTF-8; a value that is
  not valid UTF-8 fails the read, naming the column.
- Any other code page (Cyrillic, Greek, Turkish, Japanese, ...) is not decoded.
  ASCII reads the same in all of them, so ASCII values pass, but the first value
  holding a byte above 0x7F fails the read, naming the column and its
  collation's LCID and sort id, rather than turning into mojibake. Read such a column
  `CAST(col AS nvarchar(...))`.

`nvarchar`, `nchar`, `ntext` and `xml` read as UTF-16, surrogate pairs joined. An
`nvarchar` value holding an unpaired surrogate half fails the read, naming the
column, rather than being altered, as PostgreSQL, DuckDB and StarRocks refuse
text that is not valid Unicode. A column in a non-`_SC` collation can come to
hold one, since such columns store "only the subset of character data supported
by the UCS-2 character encoding" (Microsoft's `nchar` and `nvarchar`
reference). Fix it at the source (for example `REPLACE` it) or read the column `CAST(... AS varbinary)`.
A column name or a server error message with one shows U+FFFD in its place. A bulk load
(`LOAD INTO`) refuses text that is not valid UTF-8, naming the column, rather
than repairing it.

**Date-times:** a `datetime` holds 1/300 s ticks and reads to the microsecond
below its own (`.003` as `.003333`); a `datetime2`, `datetimeoffset` or `time`
of 7 places reads its first 6 (a `datetimeoffset` as its UTC instant), a
`smalldatetime` and the others exactly. A filter or a join's keys sent to such a
column are written for its declared type, so the database keeps the rows basalt
would ([SQL Server date-times](../language/pushdown.md)).

A load into an existing SQL Server table reads its columns first: a `(max)`
column (`varchar(max)`, `nvarchar(max)`) takes each value whole, a `NOT NULL`
one is loaded as such, and an IDENTITY column the load carries keeps the values
it brings, under `IDENTITY_INSERT`, for `APPEND`, `REPLACE` and `UPSERT` alike; a
load that leaves the IDENTITY column out lets the table number its rows.

An `UPSERT` into SQL Server bulk loads its rows, from every lane, into a staging
table of the run's own holding only the loaded columns, typed as the table types
them, then merges them in with one `MERGE ... WITH (HOLDLOCK)` in a transaction,
matched by the keys: a row whose keys match one of the table's updates its other
columns, any other is inserted (one with a NULL key matches nothing), and the
staging table is dropped. The table is joined to the rows once, whether or not
an index covers the keys, readers see the rows only once they are all there, and
a failure anywhere leaves the table as it was. A key the rows hold more than
once is refused before anything changes, naming it, as one `MERGE` would update
a row from two of them: give each key once (the newest, by an aggregate or
`USING changes`).
