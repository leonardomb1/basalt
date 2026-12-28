# LOAD INTO

```sql ignore
LOAD INTO sr.silver.pedidos            -- conn[.schema].table, or a quoted path
  UPSERT ON (empresa, num_pedido)      -- disposition (below)
  SPLIT BY (num_pedido) JOBS 4         -- key-range parallel load
  WITH (label_prefix = 'noturno')      -- overrides the connection's label_prefix
AS
<query>;
```

- File target by quoted path — the extension picks the writer:
  `LOAD INTO '/out/x.csv'`, `LOAD INTO '/out/x.parquet'`,
  `LOAD INTO '/out/x.arrow'` (Arrow IPC file; also `.feather`, `.ipc`, and
  `.arrows` for the stream format), or an object-store
  path `LOAD INTO 'az://account/container/bronze/x.parquet'` or
  `LOAD INTO 's3://bucket/bronze/x.parquet'`.
- A StarRocks or Doris table loads by Stream Load. `USING` names how a load's
  rows apply, as `USING changes (...)` below; how they travel is the target's,
  and would be a `WITH` option if a target had a choice.
- `UPSERT ON (k) USING changes (sequence_by = s, position = p[, delete_when =
  <condition>])` applies a change feed to any table that takes an UPSERT:
  the latest change per key, a delete kept as `_deleted`, each run reading on
  from the table's largest `position` ([Change feeds](#change-feeds)).
- A per-row dynamic target uses `IDENTIFIER(<string-expr>)` over loop vars
  ([FOR EACH](for-each.md)): `LOAD INTO sr.IDENTIFIER('crm_' || lower($name)) ...`. A file target
  built this way must end in a literal extension, which picks the writer.
- A local file target's missing folders are made: `LOAD INTO 'out/2026/x.parquet'`
  writes into `out/2026/` whether or not it exists yet.
- `LOAD INTO '/out/x.xlsx'` writes an Excel workbook of one sheet, `WITH (sheet =
  'Name')` naming it ([Writing Excel](formats.md#writing-excel)); `REPLACE` only.
- `LOAD INTO '/out/x.avro'` writes an Avro object container file, each column a
  nullable field ([Avro](formats.md#avro)); `REPLACE` only.
- A folder target (`LOAD INTO 's3://lake/sales/'`, ending in `/`) is a Delta
  table, written as a table target: `APPEND` by default, `REPLACE`, or `UPSERT`
  (copy-on-write, in one commit); `WITH (format = 'delta')` creates it when the
  folder holds no `_delta_log/`, and `partition_by = 'c1, c2'` partitions the
  table it creates ([Writing Delta](formats.md#writing-delta), where `PARTIAL
  COLS` and repeated or NULL keys are spelled out). One holding an Iceberg
  table's `metadata/` is that Iceberg table, and `WITH (format = 'iceberg')`
  creates one; an Iceberg catalog's table, `conn.namespace.table`, is created by
  its first write. Either takes `APPEND`, `REPLACE` and `UPSERT` (merged on read,
  in one snapshot; [Writing Iceberg](formats.md#writing-iceberg)).
- `UPSERT` needs a table to merge into; on a file target it is a plan-time error.
- `WITH (...)` on a `LOAD INTO` takes `delimiter` (or `delim`) and `format`
  (a file), `sheet` (an Excel file), `compression` (a Parquet file or a Delta or
  Iceberg table's data files: `snappy`, `gzip`, `zstd` or `none`; an Avro file's blocks:
  `deflate`, `snappy` or `none`), `encodings` (a Parquet file or a Delta or
  Iceberg table's data files: `auto`, the default, lets a column chunk take a
  DELTA encoding where it is smaller, `plain` keeps PLAIN and dictionary pages,
  [Parquet](formats.md#parquet)), `partition_by` (a Delta or Iceberg table
  a write creates, or an Iceberg table's partitioning changed; for Iceberg a column or `year(c)`, `month(c)`, `day(c)`,
  `hour(c)`, `bucket(N, c)`, `truncate(N, c)`), `merge_schema` and `overwrite_schema` (a Delta or Iceberg table's
  schema changed by the write, [Writing Delta](formats.md#writing-delta),
  [Writing Iceberg](formats.md#writing-iceberg)), `format_version` (2 or 3:
  an Iceberg table a write creates, or a version 2 one it upgrades,
  [Writing Iceberg](formats.md#writing-iceberg)), `table_properties` (a Delta or
  Iceberg table's properties the write sets, `'key=value, …'`, turning on the features they name), `sort_by` (an Iceberg table's sort
  order, `'v DESC, day(ts)'`, set or changed by the write), `equality_deletes` (an UPSERT into
  an Iceberg table deleting by equality, reading nothing), `array` (a JSON file: one top-level array instead of a row
  a line), `root` and `row` (an XML file's element names), `newline` and
  `encoding` (a `format = 'records'` file, [Records](formats.md#records)) and
  `label_prefix` (StarRocks, Doris), `cutover` (a REPLACE into PostgreSQL, MySQL
  or SQL Server), `table_lock` (an APPEND into SQL Server), `primary_key` (a
  REPLACE or APPEND into PostgreSQL or MySQL, below); a key the target does not read, or any
  other key, is a plan-time error rather than ignored. Each value is a constant
  expression, as a read's is ([Sources](sources.md#option-values)):
  `WITH (compression = $codec)`.
- Dispositions on a **table target**: `APPEND` (default, omissible) · `REPLACE`
  (overwrite) · `UPSERT ON (k1, k2)` · `UPSERT ON (id) PARTIAL COLS (a, b)` (or
  `PARTIAL COLUMNS`) ·
  bare `UPSERT` (infer the PK from the source table's metadata at plan time —
  needs a table read on a SQL source that exposes it). An empty/unresolved
  upsert key is an error, never a silent no-op. A table the UPSERT creates gets
  its keys as its primary key. An existing PostgreSQL or MySQL table must have a
  primary key or unique index on exactly those keys, as both match an upsert's
  rows by the table's unique keys rather than by the keys named — and on MySQL
  no other unique key whose columns the load writes, as it would match rows too;
  otherwise the load is refused before a row is written. SQL Server needs no such
  key: its rows are staged and merged in by one `MERGE`, and a key they hold more
  than once is refused ([SQL Server](../connectors/databases.md#sql-server)).
- `WITH (primary_key = 'id, k')` gives a PostgreSQL or MySQL table that a
  `REPLACE` or `APPEND` creates that primary key, its columns `NOT NULL`, as an
  UPSERT's table gets its keys — so a later `UPSERT ON (id, k)` can merge into
  it. A table already there must have a primary key or unique index on exactly
  those columns, else the load is refused before a row is written (the option
  never alters a table); so is a column the load does not write. An `UPSERT`
  takes its keys from `ON` and refuses the option, as do a file and the other
  databases.
- `REPLACE` into PostgreSQL, MySQL or SQL Server loads a staging table
  (`_basalt_stage_<table>_<run tag>`, in the target's schema) from every lane, then in one
  transaction clears the target and copies the staged rows in, and drops the
  staging table. The target stays the same table — grants, views, foreign keys,
  triggers and indexes stay — readers see the old rows until the commit, and a
  failed load leaves the target as it was. `WITH (cutover = 'delete')` clears
  with `DELETE` instead of the default `TRUNCATE`, for a login without the right
  to truncate or a deferrable foreign key; MySQL always deletes, as its
  `TRUNCATE` commits on its own. Each run stages into a table of its own, so two
  REPLACEs into one target at once never mix their rows: the last to commit holds
  the target. A run killed before its cleanup leaves its staging table behind.
  A PostgreSQL or MySQL target that is not there when the run starts has nothing
  to keep, so its staging table is made by the DDL the load gives the table and
  renamed into place once loaded (logged at `info`): the rows are written once,
  not staged and copied, and a failed load leaves no table. Should the rename
  fail — another run created the table meanwhile, or the login may not rename —
  the table is created if need be and the rows copied into it as above.
- A bulk load into SQL Server takes the table lock (`TABLOCK`) where the table is
  a heap with no index and not memory-optimized: every lane then loads at once,
  minimally logged, several times faster than without it. The lock keeps other
  sessions from reading or writing the table until each load's statement ends;
  `WITH (table_lock = false)` on an APPEND loads without it, for a table that must
  stay in use meanwhile. A table with an index never takes it, as there the lock
  is exclusive and the lanes would load one at a time; nor does a load whose query
  reads from the same connection, as that read's own lock on its table would have
  the load and the read wait on each other for good. A REPLACE always loads its
  staging table, its run's own, under the lock, and its cutover after a
  `TRUNCATE` copies under the lock the `TRUNCATE` already holds.
- Dispositions on a **file target** — the omissible default is *not* `APPEND`:
  a bare `LOAD INTO 'x.csv'`, like `REPLACE`, replaces the file, so a rerun
  replaces it. A local file is written whole: the rows go to `x.csv.<8 hex>.part`,
  a name of this write's own, renamed over `x.csv` once the write completes and
  deleted if it fails or is interrupted, so a reader never sees a torn file, a
  failed `LOAD` leaves the previous one in place, and two runs writing one file at
  once each write their own copy, the last to finish holding the file. The `.part` takes an existing file's permission bits
  and, where the user may set them, its owner and group; ACLs and extended
  attributes are not carried over. A target that is a device, a FIFO or a
  symlink, has more than one hard link (so every name sees the new rows), or
  sits in a directory where the `.part` cannot be created is instead truncated
  and written in place, keeping its inode, links and attributes but not the
  guarantee: a reader may see it half written, and a failed `LOAD` leaves it
  truncated. Explicit `APPEND` accumulates for CSV and NDJSON only (an NDJSON
  file gets a newline first when its last line has none, and `WITH (array =
  true)` is refused): a CSV file is
  opened without truncating and the header row is written only when it was
  absent or empty (a `.csv.gz` whose content is empty counts as empty). A file
  that already has a header must have this load's columns — the same names, in
  the same order — or the load fails naming both headers before writing a byte;
  appending `b, a` under `a, b` would file every value under the wrong column. A
  file whose last line has no newline gets one first, so the first new row never
  joins the last old one. An append that fails is cut back to where the file
  ended, so a failed `LOAD` leaves it as it was (a process killed mid-write can
  still leave a partial last row). Explicit `APPEND` is a plan-time error for `.parquet`,
  `.xml` (its root closes on the last line) and Arrow IPC, whether named by extension or by `WITH (format = ...)` (the footer
  indexes every row group or batch and is written last,
  so appending means rewriting the file), for `az://` / `s3://` (an object is
  replaced on write, never extended), and for `sftp://` / `smb://` (the file is
  written beside the target and renamed over it) — use `REPLACE`, or a per-run
  path.
- `SPLIT BY (col)` parallelizes a load from a SQL table (or a `UNION` of
  them) by ranges of `col`; `JOBS n` fixes the lane count (otherwise the CLI
  `-j` applies). A file source fans out on its own, so `SPLIT BY` over one is
  a plan-time error, as is `JOBS 0`. A read with no ranges to cut — the column
  holding one value, of a kind that has no ranges, or its MIN and MAX unreadable
  — runs on one lane with a warning saying which; one with no rows at all does so
  quietly. Without it, a large SQL table read under `-j` is cut on its own: by
  primary-key ranges, or a PostgreSQL table by page ranges
  ([SQL databases](../connectors/databases.md#postgresql-and-mysql)).

**stdout is not syntax**: a terminal `SELECT ...;` statement prints the result
as an aligned table — `basalt run -c "SELECT * FROM 'x.csv';"` works as a
mini-DuckDB.

## Change feeds

`USING changes (...)` makes an UPSERT apply a change feed, a query whose rows are
changes to keyed rows (a SQL Server or PostgreSQL table read `WITH (changes_from = $since)`,
[Sources](sources.md), or any query of a change log):

```sql ignore
LOAD INTO sr.orders UPSERT ON (id)
  USING changes (sequence_by = _change_seq, delete_when = _change_type = 'delete',
                 position = _commit_version)
AS SELECT * FROM erp.dbo.orders WITH (changes_from = $since);
```

- `sequence_by` orders a key's changes, `position` is where a change sits in the
  feed, and `delete_when` says a change deletes its key. Each is an expression
  over the query's columns, except `position`, which names one, as it is kept in
  the table. A NULL `sequence_by` or `position` fails the run; a NULL
  `delete_when` is no delete.
- Of a key's changes the one of the highest `sequence_by` is applied. Two at that
  sequence fail the run, as which applies would otherwise depend on the run. The
  plan picks it before the write, as a window over the keys ranked by
  `sequence_by` (spilling as any window does), so `EXPLAIN` shows it.
- The write is the table's ordinary UPSERT, so any table that takes one takes a
  change feed, a Delta table or a database's. A delete is kept as a row: the key's `_deleted` column is true, and its other
  columns hold what the change carried (a SQL Server delete, the deleted row's
  values). A reader of the table filters `WHERE NOT _deleted`. The
  columns the arguments read are left out (a feed's `op` or `_change_seq`); the
  `position` column is kept, holding the largest position of the key's changes,
  so the table's largest is the largest the query read. `PARTIAL COLS` updates the
  listed columns, `position` and `_deleted`.
- `$since` is the table's largest `position`, NULL when the table or the column is
  not there yet, read before the query runs as any query of the table reads it (a
  database computes `SELECT MAX`; a Delta table keeps a whole-number position in
  its commit and reads it from there, [Delta Lake](formats.md#delta-lake)). `WHERE lsn > $since`, or `changes_from = $since`,
  reads only what is new, and a run with nothing new writes nothing. A position
  compares as its type does: a text one (a SQL Server LSN) must keep a fixed width
  to order as the source does. `$since` is reserved under `USING changes`.
- Into StarRocks and Doris, whose loads commit as they fill, the lanes load a
  staging table of the run's own and one `INSERT ... SELECT` moves the rows into
  the table at the end, so a run that stops midway leaves the table and `$since`
  as they were and the next run applies its changes again (not under `PARTIAL
  COLS`, which loads the table directly). A Delta table takes a run's changes in
  one commit.
- A source whose change feed no longer reaches back to `$since` (SQL Server's
  cleanup job removed the changes since, as on a table quiet for longer than its
  retention) is read whole instead, with a warning. A read with `$since` NULL into
  a table that exists (that one, or a table written without its `position`
  column) is such a snapshot: the table's live rows join the changes ranked below
  any, so a key the snapshot holds takes its row, and a key it lacks, deleted
  meanwhile, is kept as deleted. The table is taken to hold what the statement's
  query yields: a query that filters its source, or a second statement feeding
  the same table, has the rows it does not yield marked deleted by a snapshot. A Delta table written without the `position` and
  `_deleted` columns takes them under `WITH (merge_schema = true)`.
- A file is no target for a change feed. The keys are named with `UPSERT ON (k)`:
  a bare `UPSERT` infers them only as the run starts, after the plan that ranks
  changes by them is made. A database table written before has to gain the
  `position` and `_deleted` columns before its first change feed.
