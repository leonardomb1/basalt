# Kernel protocol

`basalt kernel` keeps one session alive for a program to drive, the way `repl`
keeps one for a person. Each script it runs sees every `CREATE CONNECTION`,
`CREATE FUNCTION`, `CREATE VIEW`, `PARAM` and `LET` an earlier script declared: they are kept as text and replayed ahead of the next script, so a
script behaves exactly as it would in one file below them all, and re-declaring
a name replaces it. A `WITH` belongs to its query and is not kept — two scripts
may reuse a CTE name. A `LET` holds the value it was given in the script that
declares it (even one that only declares), whatever its type, as a JavaScript
`let` holds its value from line to line: `LET t = now()` is one instant for
every later script, and `LET n = (SELECT count(*) ...)` or a list from
`array_agg` is not queried again, however its source changes. Declare it again
to recompute it. The REPL keeps `LET`s the same way. A script whose declarations
do not check with the session's still runs to report why, but none of them is
kept, so it cannot fail the scripts after it. An `@include` lasts for its script:
its declarations may read what it exports, and are kept as any others, a `LET`
holding the value it was given, but the include's own exports are not kept.

A table LET, `LET t = TABLE (<query>)` ([Parameters and
LET](../language/parameters.md#table-let)), holds its query's rows the same way:
the script that declares it runs the query, and every later script reads `FROM t`
from the rows held, its query not run again (its `rows_read` counts none of
them). It is a `LET` like any other: declaring `t` again — a table LET or a value
LET, either replacing the other — runs the new declaration and lets the old rows
go, and so do `reset` and the end of the session. The session's table LETs share
one operator memory (`--op-memory`, 2 GiB by default, or a run's `op_memory`): a table whose rows would take more than is left keeps
the rest in a spill file under `$TMPDIR`, read back through the page cache, until
it is let go. `declared` marks one `"table": true` with the `rows` it holds;
`check` types a read of it by the columns held, `complete` offers `t` as a
`table` and its columns as a source's, and `hover` shows its columns and rows.

The session also keeps what database catalogs answered its scripts — each SQL
table's column facts, row count and columns, each zero-row probe's columns, a
split read's key ([Pushdown](../language/pushdown.md#asking-the-catalog)) — so a
query run again plans without a catalog round trip, and its `EXPLAIN ANALYZE`
shows a `catalog cache` node for each table it took from there instead of its
lookups and schema probes. An answer is kept by the server, database and login it
came from, then the table, and used while it is younger than `--catalog-ttl`
seconds (300; `0` keeps nothing past a script). It goes sooner: `reset` forgets
every one; a script's `LOAD INTO`, `INSERT`, `UPDATE`, `DELETE`, `execute_on` or
`conn.query('…')` read drops those of its database as that statement ends; a
statement that fails after using one drops its database's, and so does a read that
opens on columns other than the ones kept, failing its statement with `table … changed
after its columns were read to plan this statement`, so running it again asks the
catalog afresh. An answer made of a failure (a catalog that could not be asked) is
kept for its script only.

It keeps its SQL connections between scripts too, so a script polling a database
does not log in again each time. A connection goes back to the session only once
its query was read to the end with no transaction open; one that ran a statement,
failed or was cut short is closed, and one the server dropped meanwhile is dialed
again. One idle for five minutes is closed, as `reset` closes them all.

### Sandbox

`basalt kernel --sandbox prelude.sql` runs the prelude, a file of declarations,
first and trusted, and holds every request after it to reading the tables that
prelude serves: no file, URL, connection or environment of its own, no write, no
declaration. On Linux it also confines its own files with Landlock to what the
prelude reads. See [Sandbox](sandbox.md).

### Store

`basalt kernel --store DIR` reads object-store files and folders from the local copies
that [materialized views](../language/user-functions.md#materialized-views) keep in
`DIR`. One kernel refreshes them, started `--store DIR --store-write`; any number
read them. A reading kernel needs no declaration: whatever names a path that has a
copy reads the copy, a view's query, a path a script writes or one it builds, and so
does a read of one file of a copied folder. A file the folder's copy lacks is missing,
as in the store.

```sql
CREATE MATERIALIZED VIEW jobs_city REFRESH EVERY 1 MINUTE AS
  SELECT * FROM 's3://vent-data/serve/jobs_city.parquet';
CREATE MATERIALIZED VIEW trade_cities REFRESH EVERY 1 HOUR AS
  SELECT * FROM 's3://vent-data/serve/trade_cities/';

REFRESH MATERIALIZED VIEW jobs_city, trade_cities;
```

```text
name,outcome,bytes,files,seconds,checked_at,reason
jobs_city,unchanged,0,0,0,2026-12-24 20:50:29.017000,
trade_cities,copied,17435278,31,0.604,2026-12-24 20:50:29.017000,
```

- **Refreshing** compares each object's ETag and size with the copy's, several views
  under one folder of a bucket by one listing, and fetches the objects that changed,
  over several connections. `bytes`, `files` and `seconds` are what it fetched;
  `checked_at` (UTC) is when the copy was last found to be the newest. One view that
  fails does not stop the others.
- **Outcomes:** `unchanged`; `copied`; `skipped`, as the disk would be left with less
  than `--store-keep-free` (`40GB`; nothing is kept free without it); `unreachable`,
  the store not answering; `failed`; and `busy`, as another process refreshes this
  store. `reason` says why for the last but `busy`. The first refresh of a kernel takes
  the store, and holds it until the kernel ends, however it ends.
- **Versions:** a refresh never writes over a file a query may be reading. It puts the
  new version beside the old one and switches in one rename, so a refresh killed half
  way leaves the old version in use. A script reads one version of a source from its
  first read to its last. An older version's files are deleted `--store-keep-old`
  seconds after (600), which must be longer than any script runs, and so are the
  copies of views no longer declared, once they are too old to be read.
- **Age:** a copy is read while its last good check is no older than two of its
  intervals, and never less than five minutes. An older one is passed over for the
  source. While the store does not answer, the copy is read however old it is: a read
  that has one gives the store two tries of five seconds, and for a minute after the
  kernel reads that store's old copies without asking it.
- **Writing:** a script that writes to a path reads it from the source from then on,
  as do the kernel's later runs until a refresh has checked the copy again. An
  `UPDATE`, a `DELETE`, or a `LOAD INTO … REPLACE` that reads what it replaces starts
  from the source's newest rows, not the copy's. Other kernels read the copy until it
  is refreshed.
- **Catalogs:** a table opened by its name in an Iceberg or Unity catalog is read from
  its source, as the catalog says which version is the newest.

A `run`'s status counts what served its reads, a folder as one, when the kernel has a
store: `"store":{"copy":2,"source":1}`.

### Scan cache

`basalt kernel --scan-cache 2GB` keeps the rows a script reads from a file or a
lake table in memory, so a later script that reads the same source is served
from there, as if it had held the read in a table LET itself. Every stage after
the read still runs: a `WHERE` over a `PARAM` applies to the held rows, so a
script run again with other values reads nothing. The plan is the one the query has
over the files: which side of a join is held, and what is read first, do not depend
on whether the rows come from the cache.

- **What is held:** a read of a local, S3 or Azure file, a local folder of files,
  or a Delta or Iceberg table (pinned to a version or not), whose `WITH` options
  are all literals. A change feed (`changes_from`), a remote plain folder, an
  SFTP, SMB, FTP or HTTP file and every database read are read as before.
- **Columns:** a read holds the columns the query takes. A later read of fewer is
  served a view of them; one of a column the source has and the entry lacks reads
  both sets anew into one entry.
- **Never stale:** the source's version is checked on every read: a local file's
  size, modification time and inode (each file's, for a folder), an S3 or Azure
  object's ETag (a HEAD request, or for a Parquet file the cache does not hold the
  request that opens it), a lake table's snapshot as the read resolves it. A source that changed is read anew; nothing ages out by time.
- **Memory:** the entries share the size given and never spill. A Parquet file
  whose footer shows that the query's columns cannot fit is read as before, with
  nothing tried; any other read whose rows pass the size is abandoned and read as
  before, and that version is not tried again.
  The least recently used entries go first, except those the running script
  reads, which stay until it ends. `reset` empties the cache.
- **Cost:** holding a source reads the query's columns of all of it, without
  skipping row groups by the query's filters. So a read whose `WHERE` skips row
  groups of a Parquet file, or files of a Delta or Iceberg table, goes past the
  cache and is read as before, until the reads let past add up to one read of the
  whole: a query that takes 3 of 220 row groups runs 73 times that way, and the
  next one fills the cache. A read that skips nothing is held at once, as is one
  narrowed only by a join's keys, which are not known when the choice is made.

The status of each `run` carries the cache's counts: `hits` and `misses` (reads
held anew; a read that goes past the cache is neither) of that script, and the `bytes` and `entries` the cache holds after
it:

```text
{"type":"status","id":"c3","ok":true,...,"scan_cache":{"hits":1,"misses":0,"bytes":172749754,"entries":1}}
```

`EXPLAIN ANALYZE` names such a read `scan cache hit` or `scan cache miss`, with
its rows and the columns held.

## Requests

Requests are NDJSON on stdin, one object per line:

```text
{"op":"run","id":"c1","script":"SELECT ...;","params":{"days":7},"format":"arrow"}
{"op":"run","id":"q1","script":"SELECT ...;","format":"json","max_rows":1000,"max_bytes":"1MB",
 "timeout_ms":5000,"max_scan_bytes":"10GB","op_memory":"256MB","spill_cap":"1GB"}
{"op":"cancel","id":"c1"}     stop that script, running or waiting; the session survives
{"op":"complete","id":"c2","script":"SELECT erp.","pos":11}
{"op":"check","id":"c3","script":"SELECT ...;","tables":["enrich"]}
{"op":"catalog","id":"c4"}
{"op":"hover","id":"c5","script":"SELECT tax(1);","pos":8}
{"op":"definition","id":"c6","script":"SELECT tax(1);","pos":8}
{"op":"format","id":"c7","script":"SELECT  a,\n b FROM t ;"}
{"op":"reset"}                forget every declaration and every catalog answer
{"op":"close"}                exit 0 (as does EOF)
```

`complete` answers what `basalt complete` would, against the session's
declarations as well as the script's own; its status carries
`complete: {start, end, items}`. Connections are asked for their tables and
columns once per session and remembered, as the REPL does (`"connect": false`
keeps it offline); `reset` forgets that too. `pos` is a byte offset, or — with
`"utf16": true` — a UTF-16 offset, the unit a JavaScript editor counts in, and
the answer's `start`/`end` then count the same way. `"utf16": true` holds for
every column a request is answered with: an error's `col`/`end_col`,
`check`'s diagnostics, the `result` and `load` frames of a `run`, and what
`hover` and `definition` place.

`catalog` lists what the engine answers to, so an editor completes, colours and
documents it with no list of its own; its status carries `catalog: {version,
functions, keywords, types}`, as `basalt catalog --format json` prints it.
Each function is `{name, kind, signature, params, returns, doc, aliases}`:
`kind` is `scalar`, `aggregate`, `window` or `table`; `params` are `{name,
optional, variadic}` in order, one entry per function, its optional parameters
covering its shorter forms; `returns` is the type it gives whatever its
arguments, null when that depends on them (`abs`, `sum`, `lag`); `doc` is the
reference's one sentence; `aliases` are the other names it answers to
(`variance`, `year`, `datediff`). `keywords` are the reserved and contextual
words, and `types` each name a `CAST` or `PARAM` reads as `{name, is, form}`
(`bigint` is `int`, `varchar` takes `(n)`). `WITH` options are read by each
format on its own and are not listed. Nothing connects, and the answer is the
same for the life of the process.

`hover` says what the name at `pos` is, and `definition` where it is
declared, against the session's declarations, the script's own and what its
`@include`s export to it — a library's as `alias.name` — read from the text, so
a script half typed resolves too; `pos` and `utf16` work as for `complete`.
`hover` carries `{start, end, kind, name, signature, type, doc}`, or `null`
when nothing is under the cursor: `start`/`end` bound the name, and `kind` is
`function`, `param`, `let`, `connection`, `table` or `column`. A built-in
function adds `builtin`, its kind in the catalog, with the catalog's signature,
return type and doc. A declared function shows its signature as written, with
`type` `table` for a table function and its `body` for an expression function;
a `PARAM` its `type`, its `default` and the `value` the request's `params` bind
it to; a `LET` the `value` it holds, as JSON, and its `type`, once a script has
given it one — the script hovered too, when it declares that LET as the session
ran it; a table LET, under the cursor where the script reads it (`FROM t`) or
declares it, `type` `table` with the `columns` and `rows` the session holds for it;
a connection its `TYPE` as `type`, and in `signature` the
`OPTIONS` whose values are literals — never a password, a token, an `env()` or
`secret()` value, or a URL's user and password; a `conn.schema.table` its
`columns`, asked as `complete` asks; a column its `type`, where the file or
table it comes from says it. A declaration's `doc` is the comment above it.
`definition` carries `{file, line, col, end_line, end_col}`, the name's place,
or `null` for a built-in, a column or nothing: `file` is `script`, an
`@include`d file's path — a pinned remote include's copy in the local cache — or
`session`, whose `line` and `col` count in the script that declared it, named by
its `id`. `col` counts bytes, or UTF-16 units with `"utf16": true`. Nothing runs,
and the session is left as it was.

`format` lays a script out as `basalt fmt` does ([Command line](cli.md)),
changing nothing but blanks, and its status carries the text as
`formatted`. The script is checked after the session's declarations, reading
the `tables` it names as `check` does: one that
does not parse is refused with `ok: false` and an `error` placed in it as a
`run`'s is, and the layout is refused too, the script left as it was, should
it ever read differently. Nothing runs, and the session is left as it was.

`check` lists every problem in a script without running it, against the
session — its connections, params, LETs and functions — as `basalt check
--format json` does; its status carries `"diagnostics": [...]`, `[]` when the
script checks out, each placed in the script as sent (`file` is `session` when
the fault is in a declaration an earlier script made). `tables` names what
the script may read that no script declared, such as other cells' results:
a name alone (`"enrich"`) is checked as a table with unknown columns;
`{"name": "enrich", "columns": [{"name": "id", "type": "int"}, …]}` types
everything read from it (any type a `PARAM` takes: `int`, `decimal(10,2)`,
`varchar(20)`, `timestamp`, …, each column nullable). A script's own `WITH`
of the same name wins. Nothing runs and nothing connects, and the session is
left as it was: a `check`ed script's declarations are checked, not kept.
`params` binds the script's `PARAM`s for that script only, as `-p` does for a
run — those its `@include`s export to it too, a library's as `"st.name"`
([Scripts](../language/scripts.md)) — and a key that names no `PARAM` of the script or the session is refused
(`check` lists it); `format` overrides `--format` (default `arrow`) and `max_rows` overrides
`--max-rows` for that script. `max_bytes` caps each result of that script by its
bytes as `max_rows` caps it by rows, overriding the kernel's `--max-bytes` (no cap
unless given), each a byte count or a size as the flags take one: a result's rows
are written while they keep its bytes within the cap, the batch that would pass it
is cut at the last row that fits, the result's `truncated` and the status's say
so, `result cut at --max-bytes N` is logged (level `warn`), and its statement
stops reading as a row cap stops it (`0` keeps no row). The
bytes are those of the result's `data` frames. What a format writes before any row
— a CSV header, Arrow's schema message — counts, and is written even when it alone
passes the cap; Arrow's closing message, which carries the row count, follows the
rows and is not counted. Only a format written as its rows come takes a byte cap,
`arrow`, `csv`, `tsv` or `json`: one with `table`, `parquet` or `xlsx`, laid out
whole when the result closes, is refused before it runs, and so is `--max-bytes`
beside such a `--format`. `op_memory` and `spill_cap` give that script's run
less operator memory or spill disk than the kernel's `--op-memory` and
`--spill-cap` (2 GB and 8 GB unless the kernel was started with others; [Spilling
to disk](cli.md#spilling-to-disk)), each a byte count or a size as the flags take
one (`"op_memory": "256MB"`). One asking more than the kernel's is refused before
anything runs, its error naming both (`` `op_memory` 4 GB is above this kernel's
--op-memory 2 GB ``), so a service that starts the kernel sets the most any
request may have.

`timeout_ms` and `max_scan_bytes` stop that script's run as a `cancel` stops it:
past `timeout_ms` milliseconds, counted from where its `elapsed_ms` starts, when
the kernel takes the request up (time spent waiting behind another run is not
counted), or once it has read `max_scan_bytes` (a byte count or a size), counted
as its status's `cost.bytes_read` counts ([Cost](#cost)). A thread of the run's
own looks at both every 25 ms while it goes, so a run goes on up to that long
past either and reads what it reads meanwhile. Its status is `ok: false` and
`cancelled: true`, with `"limit": "timeout"` or `"limit": "max_scan_bytes"`, and
carries what the run did before it stopped, as a cancelled run's does; a
declaration's query (`LET t = TABLE (...)`) is stopped too, and its LET not kept.
A run that finishes first is answered as it would be without them, and a run the
frontend cancels names no `limit`. `max_scan_bytes` needs the process's read
counts and is refused where the platform has none (off Linux); the WebAssembly
host, which has no thread to watch a run with, refuses both. A `cancel`
acts at once, even mid-script, on the `run` whose `id` it names, wherever that
run is: a running one stops; one the kernel took but has not started yet stops
before it starts; one still waiting its turn is dropped and answered `cancelled:
true`, with no other frame. A `cancel` with no `id` stops the running script,
else the one about to start, else the first one waiting. One naming a run the
kernel has finished, or never had, does nothing. SIGINT cancels the running
script too — however many times it is sent, it never ends the process.

Requests are answered in the order they come, but for this: while the kernel
is busy — a script running or about to start, or any request being answered
or waiting its turn — a `check`, `complete`, `hover`, `definition`, `format`
or `catalog` is answered at once, on a thread of its own, so an editor's
features keep working through a long query. It reads the session as it
stands — a script's declarations among it once that script parsed — and asks
no connection, as one may be busy with the script, so `complete` and `hover`
offer only what the connections already said. Its status may come before an
earlier request's; each status names its request's `id`.

## Replies

Replies are frames on stdout, each a JSON header line. A `data` header is
followed by exactly `len` raw bytes: what the script wrote to stdout — its
results in `format`, in order, possibly over several frames. A `result` frame
follows the last byte of each result, so the data between two `result` frames
is exactly one result in any format — NDJSON rows of two SELECTs never run
together, and an Arrow reader that cannot read streams in turn gets one stream
at a time. Exactly one `status` closes each request, listing the results again,
and nothing for that request follows it:

```text
{"type":"data","id":"c1","len":1184}
<1184 bytes>
{"type":"result","id":"c1","statement":0,"kind":"select","line":2,"col":1,"rows":12,"elapsed_ms":40,"truncated":false,
 "columns":[{"name":"day","type":"date"},{"name":"total","type":"decimal(10,2)"}]}
{"type":"status","id":"c1","ok":true,"cancelled":false,"truncated":false,"elapsed_ms":42,"declared":[{"kind":"param","name":"days"}],"results":[...]}
{"type":"status","id":"c2","ok":false,"cancelled":false,"truncated":false,"elapsed_ms":3,"declared":[],
 "error":{"msg":"unknown field `nope`","file":"script","line":3,"col":8,"transient":false}}
```

A `result` frame's `columns` are the result's columns in select order, a repeated
name kept, by the type names `DESCRIBE` prints, in every format and for a result of
no rows too: JSON writes a decimal, a date and a string alike as text, and an empty
NDJSON result names no column. The status's `results` leave them out.

### Cost

Every `run`'s status, a failed or cancelled one's too, carries what the run
cost, for a service that meters the queries it serves:

```json
"cost":{"cpu_ms":14,"bytes_read":2256,"bytes_out":7,"row_groups_read":1,"row_groups_skipped":2}
```

- `cpu_ms`: the process's CPU time over the request, user and system, every
  thread's.
- `bytes_read`: what the run read from files, object stores, URLs and
  databases. It is the process's reads through the operating system (Linux's
  `/proc/self/io`), less the kernel's own reads of its requests and of the
  pipe its output comes through, plus the chunks lanes took from memory-mapped
  local files (CSV, NDJSON, record files, Arrow), which no read call counts. A
  Parquet read counts its footer and the column chunks it fetched, so a row
  group its statistics skip costs nothing.
- `bytes_out`: the bytes of the run's `data` frames.
- `row_groups_read`, `row_groups_skipped`: its Parquet reads' row groups.

A field the platform cannot tell is left out: `bytes_read` off Linux. A run's
`max_scan_bytes` stops it by this same `bytes_read`, taken while it goes. The
kernel runs one script at a time, so the counts are that run's; a `complete`
or `hover` answered meanwhile adds its own small share of CPU time.

## Progress and loads

A statement that runs past 400 ms also sends a `progress` frame a second —
`{"type":"progress","id":…,"target":"…","rows":…,"rows_per_sec":…,"elapsed_ms":…}`
— for a `SELECT` as well as a `LOAD`, since a notebook shows either filling.
Inside a `FOR EACH` it adds `loop_done` and `loop_total`: rows of the
outermost loop finished, and rows in all — the terminal's `[3/12]`.

Each `LOAD` sends a `load` frame as it finishes, written or failed, in the
order they finish — what the CLI's ` + target` and ` x target` lines say:

```json
{"type":"load","id":"c3","load":0,"target":"/tmp/a.parquet","line":1,"col":1,"rows_read":30000000,
 "rows_written":30000000,"elapsed_ms":3270,"lanes":12,"ok":true}
{"type":"load","id":"c3","load":1,"target":"sr.bronze.x","line":2,"col":1,"rows_read":0,"rows_written":0,
 "elapsed_ms":4,"lanes":1,"ok":false,"reason":"sqlserver connect failed: ServerClosedConnection","transient":true}
```

`load` numbers the loads in the order they finished; `line`/`col` are where
the `LOAD` stands, as for a result. `target` is the path or `conn.table` as the
script spelled it, `IDENTIFIER()` and `${...}` rendered. `rows_read` is the
load's own, loads running side by side in a parallel `FOR EACH` included.
A load that fails — before writing a row, too — still reports, with
`reason` and `transient`. Inside a `FOR EACH`, each row's load carries
`loop_row` and `loop_rows` (its row, 1-based, of its own loop) and the
outermost loop's `loop_done`/`loop_total`; a row that fails under `ON ERROR
CONTINUE` reports and the loop goes on.

The status of a `run` repeats them, so a reader that skips frames still has
them — `"loads":[…]` (the frames' fields, without `type`/`id`) — with the
run's totals: `loads_ok`, `loads_failed`, `rows_read`, `rows_loaded` and
`lanes`, the facts of the CLI's closing sentence (`Loaded 11 of 12 targets,
9,482,004 rows in 3m 12s (49.3k rows/s, 12 lanes)`). A failed or cancelled
run carries them too, for the loads that ran before it stopped.

A `DELETE` or `UPDATE` that ran gives a `change` frame as it finishes: its
`kind`, its `target` as the script spelled it, where it stands, and the `rows`
it deleted or updated, a file's, a lake table's or what the database said;
a database that does not say leaves `rows` out.

```json
{"type":"change","id":"c4","kind":"delete","target":"pg.orders","line":2,"col":1,"rows":1,"elapsed_ms":6}
```

The status repeats them as `"changes":[…]`, with `rows_changed` their sum,
so `rows_loaded + rows_changed` is every row a run wrote, deleted or updated.
`INSERT` and `UPSERT` are loads.

A result's `line`/`col` count in the script as sent, as its Arrow metadata
does; `truncated` says a row or byte cap cut it, and the status's `truncated` says any
result was. `declared` lists what the script added to the session — a script's
declarations join the session once it parses, whether or not it then runs
cleanly; a table LET's entry adds `"table": true` and the `rows` it holds once the
script has run its query (`{"kind":"let","name":"t","table":true,"rows":1500}`). An error's `line`/`col` count in the script as sent; `file` is
`script`, an `@include`d file's path, or `session` when the fault lies in a
declaration an earlier script made. `end_line`/`end_col`, when present, end
the offending name, as under `--log-format json`. `transient` is the exit-`75`
class above. `"thrown": true` marks an error that is a fired `THROW`, its `msg`
the script's own message verbatim, so a frontend may show it where it would
hide what the engine says; any other error leaves the field out, a `THROW`
inside a `FOR EACH` too, as the loop's message wraps it.

Results written before a failing statement are still delivered. Logs and
`PRINT` stay on stderr (`--log-level`, `--log-format`); the item lines and
the per-run summary are left out — the `load` frames and the status carry
them.
