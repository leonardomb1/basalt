# Command line

```text
basalt run      <script>|-|-c "<inline>" [-p key=value ...] [-j threads] [--format table|json|csv|tsv|arrow|parquet|xlsx] [--max-rows N] [--op-memory SIZE] [--spill-dir DIR] [--spill-cap SIZE] [--trace FILE]
basalt check    <script>|-|-c "<inline>" [-p key=value ...] [--format json] [--known t1,t2] [--pin]
basalt complete <script>|-|-c "<inline>" [--pos N] [--connect] [--utf16]
basalt catalog  [--format json]
basalt fmt      <script>|-|-c "<inline>" [--check] [--known t1,t2]
basalt repl
basalt kernel   [--format table|json|csv|tsv|arrow|parquet|xlsx] [-j threads] [--max-rows N] [--max-bytes SIZE] [--op-memory SIZE] [--spill-cap SIZE] [--catalog-ttl SECONDS] [--scan-cache SIZE] [--store DIR [--store-write [--store-keep-free SIZE] [--store-keep-old SECONDS]]] [--sandbox FILE]
basalt version
```

`run` takes the log options `--log-level error|warn|info|debug`,
`--log-format text|json|auto` and `-q`; `kernel` takes the first two.

## Options

Options may come before or after the script path, and `-` (the script on
stdin) may sit anywhere among them: `basalt run --format json job.sql` and
`basalt run job.sql --format json` are the same run.

## Parallelism

`-j N` runs a query that can fan out on exactly `N` lanes — fewer only when
the input has fewer pieces than that, as a Parquet file with three row groups
has three. Without `-j`, `run` and `kernel` use one lane per physical
core the process may run on (`taskset` and container CPU sets count), not one
per hardware thread: a second hyperthread adds little to a lane that streams
memory, and on a 14-core, 20-thread laptop twenty lanes ran Parquet aggregates
and top-N 15–30% slower than fourteen. Without `-j` a CSV also gets no more than
one lane per MiB, so a small file is not spread over threads that cost more to
start than the file takes to read. A float `SUM` is reproducible for a given
lane count, so pass `-j` when two machines must agree to the last bit.

`--trace FILE` writes a timeline of the run's parallel work as Chrome trace
JSON: a span for each lane's fold, each row group a lane reads, each merge
partition and each emit, on the thread that ran it. Open it at
[ui.perfetto.dev](https://ui.perfetto.dev) or `chrome://tracing` to see which
lanes finished last and where threads waited. A build made with
`zig build -Dstats=true` also prints, after the run, how its key tables were
probed: lookups, slots probed past the first, inserts, rehashes and the
entries they moved.

## Output formats

`--format json` makes stdout machine-readable: a terminal `SELECT` emits one
JSON object per row (NDJSON, streamed — decimals as strings, temporals as ISO
text, bytes as base64), and a `LOAD` run emits one summary object instead.
`--format csv` and `--format tsv` emit a header line and the rows — quoted exactly as
a `.csv` sink quotes them, a null as an empty field — and nothing else: no rule,
no `(N rows)` footer, so `| wc -l`, `| cut` and `| column -t` see only data. The
default `table` is for reading and does close with `(N rows)`, on stdout, the way
`psql` does; reach for `csv`, `tsv` or `json` when a program is the reader. It
shows a `BYTES` cell as PostgreSQL does, `\x` and its hex (`\x0a00ff`), and
`csv` and `tsv` write it as base64, as a `.csv` sink does.
`--format arrow` emits the `SELECT` as an Arrow IPC stream — one record batch
per engine batch, typed (`DECIMAL` as decimal128, dates as date32, times and
timestamps in microseconds), readable with `pyarrow.ipc.open_stream`,
`polars.read_ipc_stream` or Arrow JS `tableFromIPC`. An empty result is still a
valid stream: the schema followed by the end-of-stream marker.

`--format parquet` and `--format xlsx` emit the `SELECT` as the file `LOAD INTO
'out.parquet'` or `'out.xlsx'` would write, with the same defaults (Parquet's
codec, one sheet). Both end in an index, a footer or a zip directory, so the
file is written in the run's scratch space (`--spill-dir`) and copied to stdout
whole when the result ends; a script with several results writes one file per
result, back to back.

A script with several results writes one stream per result, back to back, and
each describes itself. Its schema carries `custom_metadata`: `basalt.statement`
(the result's ordinal in the run, from `0`), `basalt.kind` (`select`, `show`,
`describe` or `explain`), and `basalt.line` / `basalt.col` where the statement
starts. Just before its end-of-stream marker comes a zero-row record batch whose
message metadata holds `basalt.rows`, `basalt.elapsed_ms` and `basalt.truncated`
— plain Arrow, so a reader that ignores metadata sees the same table. pyarrow
reads the streams in turn from one file object (`ipc.open_stream(f)` until `f`
is exhausted; the trailer through `read_next_batch_with_custom_metadata`). A
statement `EXPLAIN` under arrow is a result of its own — one string column,
`plan`, a row per line — rather than text on stderr, and so is a whole-program
`EXPLAIN`.

Logs are stderr-only, plain text, level `warn` by default (`--log-level`,
`--log-format json`, `-q`).

## Capping rows

`--max-rows N` keeps the first `N` rows of each result printed to stdout and
stops the query there: once a result has more rows than it keeps, every source
reports end of input at its next read, so `SELECT * FROM 'huge.parquet'`
returns its first rows after decoding one row group, not the file. A blocking
operator is unaffected — an aggregate, a sort or a join's build side has read
its whole input before the first row reaches stdout, so what is kept is exactly
the first `N` rows of the full answer. A cut result logs `result cut at
--max-rows N` (level `warn`), carries `basalt.truncated = true` in its Arrow
trailer, and in a kernel status. A `LOAD` is never capped. The kernel also caps
a result by its bytes, `--max-bytes SIZE` ([Kernel protocol](kernel.md#requests)).

## Spilling to disk

A blocking operator — a join's build side, a sort, a window, an aggregate — holds its
input in memory up to `--op-memory` (default `2GB`) and spills the rest to
disk; a sort counts the memory ordering its rows takes as well. The process
takes some hundreds of MB more than `--op-memory` for reading and writing
(about 450 MB for a sort of a wide Parquet file at `-j 3`), so in a container
leave that room above it. Spill files go in a directory of the run's own under `--spill-dir`
(default `$TMPDIR`, else `/tmp`), made only when something first spills and
removed with everything in it when the run ends, however it ends. `--spill-cap`
(default `8GB`) bounds the disk a run's spills hold at once — a file counts until
it is deleted, so a sort's merge passes do not add up; a run that needs more
fails cleanly rather than filling the disk. Sizes take `512MB`, `8GB` or `2GiB`
(units are binary: `1GB` is 1024 MiB).

## Errors and editors

Errors point at what is wrong, not at the statement it sits in: an unknown
column or function is reported at the name itself, on its own line of a
multi-line query. Under `--log-format json` an error is one NDJSON line in the
log's shape, with the range an editor underlines — `end_line`/`end_col` are just
past the offending text, and absent when the error is about a whole stage — and
whether a retry could help (`class`, the exit-`75` distinction below):

```json
{"ts":1790592941244,"level":"error","event":"script_error","msg":"unknown field `nope`",
 "file":"orders.sql","line":2,"col":14,"end_line":2,"end_col":18,"class":"permanent"}
```

`event` is `parse_error`, `script_error` or `aborted`; `file` is the script, or
the `@include`d file the fault is in.

For an editor: `basalt check --format json` prints its diagnostics as a JSON
array on stdout — `[]` when the script checks out, else one object per error in
the shape above without `ts`/`event` — and still exits `1` on an error. `check`
does not stop at the first problem: every statement is checked on its own and
each that fails is listed, in script order. A statement that does not parse is
skipped to its `;` and parsing resumes after it — except inside a `FOR`, `CASE`
or `CREATE FUNCTION` body, whose own `;`s make the statement's end unknowable,
so the problems after a broken block go unreported until it is fixed. `--known
enrich,daily` names tables the script reads but does not declare — a notebook's
other cells — so `FROM enrich` is checked as a table whose columns are unknown
rather than failing as an unknown source. `--pin` fetches each remote `@include`
not yet pinned and records its SHA-256 in `basalt.sum` beside the script
([Scripts](../language/scripts.md)); without it an unpinned one is an error, as it
is for `run`. `basalt complete --pos N` prints what
Tab would offer at byte offset `N` (the end, without `--pos`; `--utf16` counts
`N` and the answer in UTF-16 units):
`{"start":S,"end":N,"items":[{"text":…,"kind":…,"detail":…}]}`, the items
replacing `script[S..N]`, with `kind` one of `keyword`, `function`, `param`,
`cte`, `connection`, `table`, `column`, `path`. `S` is where the word under the
cursor begins even when nothing matches. `detail`, present only when there is
one, is a built-in function's signature (`date_add(unit, n, ts)`) or a column's
type — the engine's for a file, the database's `data_type` for a table. A word
comes back once: a column named `name` is not offered again as the keyword
`name`, and a column shadows a function of its name. It completes against the
script's own declarations, so a script half typed still has its names; local
files named in it give their columns; connections are asked for their tables and
columns only under `--connect`, since that is a round trip to each.

`basalt fmt` lays a script out in one house style, with no options: each
line indented two spaces a level — inside parentheses, a `BEGIN … END` or
`FOR EACH … END FOR` body and a `CASE` — a line that carries a statement on
from the line before two further in unless it opens a clause (`FROM`,
`WHERE`, `JOIN`, `ORDER BY`, …), runs of blanks inside a line one space —
none after `(` or before `)`, `,` or `;`, one after a `,` — at most one blank
line in a row, no trailing blanks, and one newline at the end. It changes
nothing but blanks: no line is broken or joined, keywords keep the case they
were written in, strings, `$$` bodies, comments and the leading `@include`
lines stay as written, and no other characters that touch are parted
(`x'0D0A'`). The script is parsed before and after, with its includes, and
the two must read the same, positions aside; one that does not parse is
refused where it fails, and nothing is written. A file is rewritten in place
when its layout changes; stdin and `-c` print theirs. `--check` writes
nothing and exits `1`, naming the file, when the layout would change.
`--known` names tables the script reads but does not declare, as for `check`.

`basalt catalog` lists every built-in function — its signature, kind, return
type when the arguments do not decide it, aliases and the reference's one
sentence — then the keywords and the type names. `--format json` prints it for a
program, as the kernel's `catalog` answers ([Kernel protocol](kernel.md)): an
editor that reads it keeps no function list of its own. It is drawn from the
tables the parser, the binder and Tab read, and the docs from these pages, so a
function added to the engine shows up there with its sentence.

## Progress and summaries

While a `LOAD` runs, a terminal gets a live line on stderr — what is moving
where, rows so far, the rate and the clock, with `[3/12]` in front inside a
`FOR EACH`:

```text
⠹ [3/12] erp.dbo.SC5010 → sr.bronze.sc5010  1,204,112 rows  48.3k rows/s  0:24
```

A run that writes closes with one sentence, and one that has several `LOAD`s
(more than one statement, or a `FOR EACH` / `CASE` / `CALL`) reports each as it
finishes — ` +` loaded, ` x` failed, with the reason:

```text
 + sr.bronze.sc5010                      1,204,112 rows    24.1s
 x sr.bronze.sb1010  connection reset by peer
Loaded 11 of 12 targets, 9,482,004 rows in 3m 12s (49.4k rows/s, 12 lanes)
1 failed
```

A single `LOAD` prints only the sentence — `Loaded 20,000,000 rows into
sr.bronze.orders in 8.2s (2.4M rows/s, 12 lanes)`, or `Read 4,000,000 rows,
loaded 7 into agg.csv in 1.9s (2.1M rows/s)` when the query reduces; the rate
is over the rows the sentence names first, read or loaded (the JSON
`rows_per_sec` is over rows read, or written when none were). The text carries no run
id; under `--log-format json` the same facts are `load_complete` /
`load_failed` events (level `info`, one per `LOAD`, a lone one too; like the
text lines, written whatever `--log-level` says and hidden only by `-q`) and a
`run_complete` line, each with `run_id`, and `--format json` prints the summary
object with `loads`, `loads_failed` and a `status` — `ok`, or `partial` once a
load or a `FOR EACH` item failed. Parse those, never the sentence. A run of `SELECT`s writes no
sentence — the printed rows are its feedback — but under `--log-format json` it
too closes with a `run_complete` line on stderr (never on stdout, which holds
the rows). Every `run_complete` carries a `pushdown` object when a source was
spared anything: parquet `row_groups` considered and `row_groups_skipped` on
statistics, `columns_read` of `columns_total` (parquet or Arrow), and
`sql_filtered_reads`, the SQL reads that carried a filter of the query or a
join's keys to the source (a `WHERE 1 = 0` read made only to learn a table's
columns is not one).

The progress line is drawn only when stderr is a TTY, never under `-q` or
`--log-format json`, not for a terminal `SELECT` (whose rows go to the same
screen), and not for the first 400 ms, so short runs stay silent. Under
`--log-format json` the line becomes an event instead, once a second after those
400 ms, terminal or not — what a UI reading the log shows in its place
(`--no-progress` and `-q` still turn it off):

```json
{"ts":…,"level":"info","run_id":…,"event":"progress","target":"erp.dbo.SC5010 → sr.bronze.sc5010","rows":1204112,"rows_per_sec":48300,"elapsed_ms":24930}
```

`loop_done`/`loop_total` join it inside a `FOR EACH`. A log or `PRINT` line
erases it rather than colliding with it, and the run summary replaces it at the
end. Piped or redirected, stderr carries no control characters at all.
`--no-progress` turns it off.

## Printed results

`basalt run` prints a terminal `SELECT` whole — every row and every column, in a
plain left-aligned table — whether stdout is a terminal, a pipe or a file. What
`-c` returns never depends on who is watching.

## Exit codes

| code | meaning |
|------|---------|
| `0`  | success |
| `1`  | permanent failure (bad script, data/schema error) — maps to HTTP 422 |
| `2`  | a malformed command line: an unknown command or option, a bad option value, an argument too many (a second script, a path beside `-c`), or a `-p` name given twice |
| `75` | transient (`EX_TEMPFAIL`) — safe to retry — maps to HTTP 503 |
| `130`| aborted (SIGINT) |

Transient means the network or the peer failed, not the script: a refused,
reset or timed-out connection, one lost before its TLS handshake ended (a
certificate that does not verify is permanent), a failed name lookup, an HTTP
status that every HTTP path (`HTTP()` and REST sources, `s3://` and Azure, stream
load) retries before giving up — 408, 429 and every 5xx except 501, 505 and 511, which name
something a retry cannot fix — and a
database that closed the connection or failed on its socket — during login
(a server turning connections away under a burst of parallel logins) or
mid-query (`ServerClosedConnection`, `ConnectionIoFailed`), or said it is
ending it (an administrator's kill, a shutdown, an idle timeout) — and a
statement the database rolled back under contention and asked to run again
(`LockConflict`: a deadlock victim, a serialization failure, a lock wait that
timed out) — and a file replaced while it was read by range (`FileChanged`: a
Parquet file, an archive or a workbook), which the next run reads whole — and a
file whose connection was lost before all of it came (`HttpBodyTruncated`).

Before that, basalt retries in place, with backoff and jitter (at most 5 tries
and 30 s of waiting): an HTTP source; a database login that failed on the
network; a SQL query before its first row, on a fresh connection when the one
it had was dropped; and every SQL write, as each one is a statement of its own
whose failure left nothing behind — a batch of INSERT or UPSERT rows and a bulk
segment (sent again on a fresh connection), and each step of a REPLACE (its
staging table made again, its cutover clearing the target and copying from
staging again). A range of a remote file (Parquet, a zip archive, a workbook) that
comes short is asked for again. A read cut off after rows came is not retried, as
they were used: a CSV, NDJSON, JSON, XML or Avro file read over HTTP or from an
object store fails the run where its connection is lost, and a `DELETE` or
`UPDATE` of it writes nothing. Past that, the exit code hands the decision to whatever scheduled the
run. A `FOR EACH` whose failed items are all transient exits `75` too. The same
end-of-file or write failure on a local file stays permanent.

A query that waits on a lock the run itself holds cannot happen: the
connections a run keeps open between queries hold no transaction, and a bulk
load into SQL Server takes no table lock when its query reads that connection.
A wait on another session's lock lasts as long as the database lets it; a
connection's `query_timeout` bounds it.
