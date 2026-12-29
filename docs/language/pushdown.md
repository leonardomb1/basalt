# Pushdown

A read from a SQL source asks the source to do as much of the query as it can
answer exactly — the filter, the columns, a join between its tables, a whole
aggregate, a top-N — so less crosses the wire. The answer never changes, only where the work happens;
`EXPLAIN` shows what descended on the scan's `pushdown:` line.

- **Projection pushdown** — a table read asks the source only for the columns
  the pipeline provably needs (`SELECT a, b FROM erp.t` is sent as
  `SELECT [a], [b] FROM t`), so a narrow read of a 300-column table moves only
  the columns it reads. `SELECT * EXCEPT (...)` — after a table read or a union of
  table reads — first asks the source for the table's shape and no rows, then
  names every column but the excepted ones, so a column nobody wants never
  leaves the server. A plain
  `SELECT *` still fetches everything; a split-parallel read adds its key column
  to the list.
- **Implicit pushdown** — the contiguous `WHERE` (filter) prefix directly after
  a SQL table/query read is translated into that source query's `WHERE`
  automatically, across a join too: a filter naming only columns the probe
  side already had is moved below the join first — one written with the FROM
  table's alias (`FROM erp.pedidos p JOIN erp.itens i ON … WHERE p.criado_em >=
  '2025-11-01'`) is the probe side's even where no table's columns are known
  before the run, as between two database tables, while a bare name stays above
  unless the other side's known columns lack it — and a filter on a join *key* also
  gains a twin on the other side's key — so `FROM fact JOIN dim ON fact.k = dim.k
  WHERE dim.k = '…'` prunes the fact table at the source. Both moves are refused
  where they would change the answer: never below a `RIGHT`/`FULL` join (there the
  probe side is the one that gets null-extended), never when a referenced column
  could have come from the right side, and the key twin only under an inner join.
  `EXPLAIN` shows where the filter ended up. Translatable: comparisons,
  `AND`/`OR`/`NOT`, `IS [NOT] NULL`/`EMPTY`, `IN`, `LIKE`, `CASE`/`IF`, `CAST` (but
  not one converting text to a number — the sources disagree about what
  `CAST('abc' AS INT)` means, NULL in StarRocks and MySQL against an error in
  Postgres and here, so descending it would make the answer depend on whether it
  descended; put the expression in a raw `QUERY(...)` to ask for the source's own
  coercion), and the portable string
  functions (`lower upper trim substr replace concat coalesce starts_with
  ends_with contains`; `trim` with its one argument, the set of characters
  `trim(s, chars)` strips, and `ltrim` and `rtrim`, staying in the engine). `trim`
  strips spaces, tabs, carriage returns and line feeds, where a database's own
  `TRIM` strips spaces alone, so `trim(code) = 'a'` sent as `TRIM(code) = 'a'` lost
  the `'a<TAB>'` and `'<LF>a'` rows basalt keeps. It descends in a form that strips
  exactly that set: `BTRIM(code, E' \t\r\n')` on PostgreSQL; on MySQL 8.0.17 and
  later a `REGEXP_REPLACE` of a run of them at either end (not on MariaDB or an
  older MySQL, which keep it in the engine), and on StarRocks and Doris the same
  in their regex dialect; on SQL Server 2017 and later (and Azure SQL)
  `TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM code)`, the column under
  `Latin1_General_BIN2` unless its collation is binary — a folding collation also
  strips an `nvarchar`'s ideographic space — and an older SQL Server keeps it in
  the engine. The server's version comes from the same catalog question as the
  column's collation. A `DELETE` or `UPDATE` sends the database's own `TRIM`, as
  it sends every condition as written. A `$param`, LET or loop variable descends
  as its value — `WHERE D2_EMISSAO >= $since` sends `>= '20240105'`, with a
  query LET's value decided first. A part of the predicate that reads no column
  is computed first and descends as its value, and an `AND` / `OR` it makes
  TRUE or FALSE reduces, so `WHERE $since IS NULL OR at >= date_add('minute',
  -10, $since)` descends as `at >= '<since less 10 minutes>'` once `$since` is
  bound (and as no filter while it is NULL); `now()` and `today()`, and
  `current_timestamp`, `current_date` and `current_time`, are computed at the
  statement's instant, `random()` and the like never. Untranslatable
  pieces that read a column (arithmetic on one, user funcs) stay in the engine —
  the filter is always kept, so results never change, only how much crosses the
  wire. `EXPLAIN`
  prints the descended predicate on a `pushdown:` line. A CTE, derived table or
  table function the query *starts from* counts as that read, and so does a chain
  of them, each reading the one before: every `WHERE` along it descends as if
  written inline (`(via binding b, a)` in `EXPLAIN`), except in a binding
  holding a window function, which stays apart so a `WHERE rn = 1` over it can run
  as a top-N. A filter written after a `SELECT` list — the query's own `WHERE`
  over a CTE, derived table or table function — moves in front of it when every
  column it names is one that list passes through or renames, rewritten in the
  source's names: `SELECT num FROM paid_orders($d) WHERE num > 5`, with the body
  selecting `C5_NUM AS num`, sends `"C5_NUM" > 5`. A conjunct naming a computed
  column (`x * 2 AS y`) stays above the list, the others still move. Rows a
  moved filter removes are no longer evaluated by the list, so a computed column
  that would have failed on one of them no longer fails the query. A CTE,
  derived table or table function read as a `JOIN`'s right side is readied the
  same way — its own WHERE descends into its read and only the columns it uses
  are asked for — so `JOIN itens($filial) i` reads that branch's rows, not the
  table. A filter written *after* an inner join that names only the right side's
  columns, each by its alias (`WHERE i.valor > 0`), joins that read too — and
  descends with it. So does one of bare names (`WHERE n_name = 'BRAZIL'`) that
  only that side has, where every other table of the query has known columns
  (a local file's header or footer, a select list; for a comma or `CROSS JOIN`, any
  file's, lake table's or database table's) and none of them. After a
  `LEFT`, `RIGHT` or `FULL` join it stays above the join, since there it also
  decides the unmatched rows; so does a condition naming both sides, or a bare
  column name whose side cannot be told. An `OR` whose every branch holds a
  condition on the same joined side (`(n1.n_name = 'FRANCE' AND n2.n_name =
  'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')`) stays where
  it is, and each such side also joins only the rows its own branches allow
  (`n1` and `n2` each FRANCE or GERMANY), so the joins and their runtime filters
  narrow the rows before the `OR` is tested.
- **Text comparisons follow the column's collation**, so the source never keeps
  fewer rows than basalt would. basalt compares text byte by byte; a source
  compares by collation — case-insensitive by default on SQL Server and MySQL,
  and SQL Server ignores trailing spaces (`'ab   ' = 'ab'`) under every
  collation, binary ones too. Sent as written, `code >= 'B'` lost `'a…'` rows on
  a case-insensitive server, and `D2_DOC > '000123'` lost the padded
  `'000123   '` on a Protheus `char(n)`. So, asking the source's catalog once
  per run and table, and only when a text comparison is in play:
  - `=`, `IN`, `LIKE` and the prefix/suffix/contains tests descend under any
    collation — folding and padding only let the source match more, and the
    engine re-applies the filter.
  - `<`, `<=`, `>`, `>=` on text descend only where the column compares bytes (a
    `_BIN2` collation on SQL Server, or `_BIN` on a `char`/`varchar`; `_bin`
    on MySQL; on Postgres `C`, `POSIX`, the builtin provider, or any libc
    collation on a musl build — as the server reports it, never an ICU one;
    StarRocks always) and the literal is printable ASCII; where the collation
    also pads, `>` is sent as `>= 'x' OR col LIKE 'x%'` and `<` as `<=`,
    which keeps every row basalt keeps. Elsewhere they stay in the engine.
  - `<>`, `NOT (… = …)` and `IS NOT EMPTY` on text negate an equality the
    collation widens, so they descend only where it compares bytes — on
    SQL Server with an exact form, `NOT (col = 'x' AND DATALENGTH(col) = 1)`,
    which also tells a literal's trailing spaces apart, so Protheus'
    `D_E_L_E_T_ = ' '` descends exactly too.
  - A SQL Server `text` or `ntext` column, which SQL Server compares by no `=`,
    goes as its `VARCHAR(MAX)` or `NVARCHAR(MAX)` (same text, same collation),
    in a `WHERE` and in a join's key list alike.
  - `ILIKE` folds case as `lower()` does, one character to one, so it descends
    only where the catalog shows the source's own case-insensitive match folds
    every letter of the pattern so, and only as a filter the engine applies again;
    `NOT ILIKE`, and an `ILIKE` whose value is used, stay in the engine, as a
    source folds more (PostgreSQL's `İ` to `i`, MySQL's `_ai_ci` accents). On
    PostgreSQL it goes as `ILIKE` under a libc locale other than C or POSIX on a
    UTF-8 database, which lowers a character at a time as `lower()` does; under C,
    POSIX, ICU (which lowers a final `Σ` to `ς`) or any other deterministic
    collation only for a pattern of ASCII letters; never under a nondeterministic
    collation or a `citext` column. On MySQL a utf8mb4 or utf8mb3 column takes any
    pattern, as `LIKE` under a `_ci` collation and as `LOWER(col) LIKE LOWER('…')`
    under a `_bin` or `_cs` one, and a latin1 column, whose `_ci` collations leave
    `Œ`, `Š`, `Ž` and `Ÿ` unfolded, a pattern of ASCII letters; not on MariaDB.
    SQL Server takes a pattern of printable ASCII, as `LIKE` under a `_CI`
    collation and `LOWER(col) LIKE LOWER('…')` under any other. A Turkish or Azeri
    locale or collation, whose `I` lowers to a dotless `ı`, keeps it in the engine,
    as do StarRocks and Doris; so does a pattern holding `_` or `\`, as for `LIKE`.
  - `length()` and `strpos()` never descend (MySQL's `LENGTH` counts bytes, SQL
    Server's `LEN` drops trailing spaces), nor a `LIKE` pattern holding `_` (a
    byte in a SQL Server `varchar` under a UTF-8 collation); SQL Server's `[` is
    escaped, and on SQL Server a literal outside printable ASCII stays in the
    engine.

  `EXPLAIN` does not connect, so it says `text comparisons decided by the
  collation at run time` where the catalog will decide.
- **SQL Server date-times follow the column's declared type.** basalt reads
  every date-time to the microsecond, but SQL Server compares what it stores:
  a `datetime` in 1/300 s ticks, read here cut to the microsecond (`.003` as
  `.003333`), and a `datetime2`, `datetimeoffset` or `time` of 7 places a
  digit past it. Sent as a `DATETIME2`, `dt <= '2024-01-01 00:00:00.003333'`
  dropped the `.003` row basalt keeps (and as text failed to convert), and
  `d2 = TIMESTAMP '…00'` dropped the `.0000001` ones basalt reads as equal.
  So, asking the catalog once per run and table, a comparison with such a
  column and a value descends as its type keeps exactly basalt's rows:
  - a `datetime` against the DATETIME of the tick basalt reads on the value's
    side (`dt <= '…00.003333'` as `dt <= CAST(CAST('…00.003' AS DATETIME2) AS
    DATETIME)`, `=` of a value no tick reads as matching nothing), so no
    compatibility level's conversion bears on it;
  - one of 7 places reaching the next microsecond (`d2 <= v` as `d2 < v +
    1 µs`, `=` as the range of that microsecond);
  - a `smalldatetime`, or one of at most 6 places, against a `DATETIME2` (or
    `TIME`) literal, never text, which SQL Server would round to the column's
    type first — a `smalldatetime` to its minute.

  A join's keys handed to such a column go alike: a `datetime`'s as its ticks,
  a 7-place one's as their range. Where the catalog does not answer (a
  `QUERY(...)` read), a comparison with a column the probe types as a date-time
  goes a millisecond wider each way, for basalt to filter again, and stays here
  where it must be exact (an aggregate's `WHERE`); `IS [NOT] DISTINCT FROM`
  and a comparison of two such columns of different types stay here too. A
  `GROUP BY` or `COUNT(DISTINCT …)` over a 7-place column stays in the engine,
  as SQL Server would part values basalt reads as one.
- **Through a union** — a `WHERE` right after `EACH TABLE OF` or a
  `UNION [ALL] BY NAME` descends into every branch that is a SQL table read:
  each `AND`ed part naming only columns that branch's table has (by its
  catalog, so never the tag column, a computed one or one the table lacks) is
  translated into that branch's own query, as for a single read, each company's
  table getting its share. The filter stays above the union too, so a part that
  did not descend still holds. A union by position is not narrowed, as a
  branch's column there may go by another name.
- **Columns through a union** — when what follows `EACH TABLE OF` or a
  `UNION ALL BY NAME` names its columns, each branch asks only for those it holds,
  a table's learnt from its catalog (or a zero-row read where the catalog does not
  answer), a file's from its header or footer. A column a branch lacks is NULL as
  ever. A `SELECT *` after the union, a union by position and a `UNION DISTINCT`
  read every column.
- **Join pushdown** — joins between tables of one PostgreSQL, MySQL, SQL
  Server or ClickHouse connection run in that database, as one query whose rows are the ones
  the engine's joins would make. Each side is a derived table carrying its own
  `WHERE` and the columns it reads (`FROM (SELECT … FROM a WHERE …) _j0 [LEFT]
  JOIN (SELECT … FROM b WHERE …) _j1 ON _j0.k = _j1.k`), joined in the order
  written; each column comes back under the name the engine gives it, a clashing
  right-side name's `_r` included, typed as the engine types it, so `i.preco`
  and `p.id` after the join read the same columns, and only the columns the rest
  of the query reads are asked for. The joined rows being one SQL read, the
  whole-aggregate and top-N pushdowns below then apply over it:

  ```sql
  SELECT c.cidade, count(*) AS n, sum(i.qtd) AS q
  FROM pg.erp.pedido_itens i
  JOIN pg.erp.pedidos p ON p.id = i.pedido_id
  JOIN pg.erp.clientes c ON c.id = p.cliente_id
  GROUP BY c.cidade;
  -- one grouped query over the three-way join: 5 rows cross the wire, not 8 million
  ```

  A join descends only where its answer cannot change:
  - it is an `INNER` or `LEFT` join on `=` between plain columns of each side; a
    `RIGHT` or `FULL` join, `IN`/`EXISTS` and their negations, a key computed
    from an expression, a `USING`, `LATERAL` or lookup join stay in the engine
    for now, and the rest of an `ON` descends only where it translates exactly;
  - each side is a table of the same connection read with its own `WHERE`, or a
    CTE or derived table that is just that and a select of its columns. A
    left-joined side's `WHERE` must translate exactly, as it decides which rows
    come back extended with NULLs; an inner-joined side's that does not stays in
    the engine over the joined rows. The FROM table's filters, and those between
    the joins, stay in the engine as ever (and descend as an advisory superset);
  - each key pair is of one kind the database compares as the engine does:
    numbers (but a float beside a decimal, or two floats of different widths,
    which the database compares as stored and the engine as read back; SQL
    Server sends a float's stored bits, so there any two `float`s or `real`s
    meet, Protheus' float numbers included, but a `money` beside an integer
    wider than it holds stays, as SQL Server converts the integer to money and
    fails on one past its range), dates, timestamps (every session runs in UTC;
    on SQL Server two of one declared type to the microsecond, so a `datetime`
    beside a `datetime2`, which SQL Server compares at the `datetime`'s 1/300 s,
    a `datetimeoffset` beside a naive type and a `datetime2(7)`, whose seventh
    place the engine does not read, stay), times of one declared type,
    PostgreSQL bools and uuids, SQL Server `bit`s and `uniqueidentifier`s, and
    text with text of one collation — never text with a number, which MySQL
    matches (`'1x' = 1`). Under a collation that folds case, accents or
    trailing spaces (MySQL's default ones, a PostgreSQL `char(n)`, every SQL
    Server one, which ignores trailing spaces even when binary), the database
    matches more pairs than the engine: an inner join then descends and the
    engine checks each pair again byte for byte, which keeps an aggregate or a
    top-N over it in the engine, while a left join stays, as a pair matched
    only by the collation would stand where the engine puts the left row
    extended with NULLs. On SQL Server under a binary collation (`_BIN2`, or
    `_BIN` on a `char`/`varchar`), with both keys `nchar`/`nvarchar` or
    neither, the key goes as `a = b AND DATALENGTH(a) = DATALENGTH(b)`, which
    is the engine's byte equality, trailing spaces included (a `char(5)` never
    meets a `char(3)`, a `char(3)` `'ab '` meets a `varchar` `'ab '` but not
    `'ab'`), so the join descends as is, left joins and an aggregate or top-N
    over it included: Protheus' `char(n)` keys under `Latin1_General_BIN`.

  A chain descends join by join while each passes, the first refused and the
  rest running in the engine over the joined read. The joined query runs as one
  statement, so `SPLIT BY` does not cut it into key ranges. StarRocks and
  Doris keep their joins in the engine for now. `WITH
  (join_pushdown = false)` after a join keeps that join in the engine, and
  `join_pushdown = false` in a connection's `OPTIONS` every join between its
  tables. `EXPLAIN`, which does not connect, shows the joins on the scan's
  `pushdown:` line — `join pedido_itens i on i.pedido_id = id (key types and text
  collations decided at run time)` — and names the path `serial; the join runs
  in the source, unless …`; `EXPLAIN ANALYZE` shows the query sent. A join
  between one connection's tables that stays in the engine says why in an
  `info` line of the run log (``join with `i` runs in the engine, not in mysql:
  …``).
- **Key pushdown** — a join that runs in the engine hands one side's key values to
  the other side's SQL read, as `IN (…)` or a range ([Key
  pushdown](joins.md#key-pushdown)). A key computed from that side's columns goes
  as its expression, translated as a value the database computes exactly as the
  engine does (the rules above), so `FROM erp.sd1 d JOIN erp.sb1 b ON
  trim(b.b1_cod) = trim(d.d1_cod)` reads `sb1` as
  `… WHERE BTRIM("b1_cod", E' \t\r\n') IN ('A1', 'C3')` on PostgreSQL,
  `TRIM(CHAR(32) + … FROM …) IN (…)` on SQL Server 2017 and later; a key whose
  expression does not translate exactly
  (a number cast to text, `trim` on an older SQL Server) narrows nothing, and the
  side is read whole as before. The catalog is asked for the column facts the
  expression needs (the server's version for `trim`) as for a `WHERE`.
- **Whole-aggregate pushdown** — `read <sql> | filters | GROUP BY` descends as
  one grouped query when every filter translates, the group keys are bare
  columns, and the aggregates are `COUNT SUM AVG MIN MAX` of bare columns,
  `DISTINCT` or not, or `SUM` and `AVG` of `+`, `-` and `*` over numeric columns
  and integer or decimal literals (`sum(qtd * preco)`): `INT` columns are cast to
  the source's 64-bit integer first, `DECIMAL` arithmetic descends on PostgreSQL
  and on MySQL up to its 30 places, and a division never does (an `INT` divided
  by an `INT` truncates here, not on MySQL); over a join that descended, a column
  may be named by its side (`GROUP BY c.cidade`, `SUM(i.qtd * i.preco)`). The source computes the arithmetic: `AVG` averages the
  column cast to a float, sums and extremes of decimals, floats, dates and
  timestamps are the source's, and each result is cast to the type the engine
  planned. `HAVING`/sort/limit still run in the engine on the tiny grouped
  result. The grouped query runs as one statement, so `SPLIT BY` does not cut
  it into key ranges; where it does not descend, `SPLIT BY` reads the rows in
  ranges to be grouped here.
  The answer is the one the engine would give: every filter must translate
  exactly (the rules above), so a text comparison or `LIKE` the column's
  collation could decide otherwise (`'a' = 'A'` under a case-insensitive one,
  `'01 ' = '01'` under padding) keeps the aggregate in the engine, as does text
  `MIN`/`MAX`, which a collation orders. A text group key or
  `COUNT(DISTINCT text)` groups by the column's bytes where its collation would
  fold values the engine keeps apart: `GROUP BY CAST(k AS BINARY)` on MySQL,
  `GROUP BY CONVERT(VARBINARY(MAX), k), DATALENGTH(k)` on SQL Server (which pads
  binary values with zeros to compare them), the key itself sent back as
  `MIN(k)`. That takes the declared type from the catalog: `char`, `varchar`,
  `binary`, `varbinary` (and `nchar`/`nvarchar` on SQL Server, `enum`/`set` on
  MySQL); MySQL `TEXT`/`BLOB`, which group by a prefix, SQL Server's legacy
  `text`/`ntext`/`image`, and a query read without a catalog stay in the engine,
  as does a PostgreSQL column under a nondeterministic collation. Where the
  collation already compares bytes, the key goes as is.
  Then every matching row is streamed to be grouped, and the run log says so in
  a `warn` line naming the rule (`the WHERE predicate does not translate exactly
  to mysql SQL …`, ``group key `x` is renamed by the aggregate``, …).
- **`LIMIT` and top-N pushdown** — `read <sql> | filters | [SELECT] | [ORDER BY]
  | LIMIT n [OFFSET m]` asks the source for `n + m` rows: `LIMIT` on
  postgres/mysql/StarRocks, `TOP` on sqlserver. Without `ORDER BY` any `n + m`
  rows are an answer, so it always descends. With one, the source orders them
  first — each key's nulls first or last exactly as the engine places them
  (`NULLS FIRST` / `NULLS LAST` on postgres; a leading `k IS NULL` key,
  descending for nulls first, on mysql/StarRocks; a `CASE` key on sqlserver) —
  and the engine still sorts, offsets and cuts what arrives, so the final order
  is its own. It descends only when the answer cannot change:
  - every `WHERE` before the limit translates (the rules above) — the source counts
    rows after its own filter, so one left here would thin the capped set;
  - each `ORDER BY` key is a source column, as-is or renamed by the `SELECT`
    (`SELECT id AS k … ORDER BY k`), not a computed one;
  - each key is a number, date, time or timestamp. A string key stays
    engine-side: its order is the source's collation — case-folded by default
    on mysql and sqlserver, space-padded for `char(n)` — where the engine
    compares bytes, the same reason string `MIN`/`MAX` do not descend.

  Rows tied on every key at the cut are interchangeable either way: which of
  them the engine keeps already depends on the order rows arrive in, which a
  SQL source never promises. A `DISTINCT`, a join or an aggregate before the
  limit is not this shape (the aggregate has its own descent above), but a join
  that descended is part of the read, so `ORDER BY i.preco DESC LIMIT 10` over it
  goes as well. The
  capped read runs as one statement, so it is not split into key ranges under
  `-j`. A top-N that does not descend streams every matching row here to be
  sorted, and the run log says so in a `warn` line naming the rule. `EXPLAIN`
  shows it on the scan's `pushdown:` line — `order by id desc limit 1000 (if
  the keys are numeric or temporal)`, since analysis does not connect to learn
  the key's type — and `Path: serial; ORDER BY ... LIMIT runs in the source
  (sorts at most 1000 rows), unless a sort key is text, …`, the words
  `EXPLAIN ANALYZE` uses when it does.

## Asking the catalog

These rules are decided on what the source's catalog says of each table: its
columns' types and collations (the text rules above), its row count (which side
of a [join](joins.md) to hold), and the columns a zero-row read of it returns
(`SELECT … WHERE 1 = 0`, which types what the read hands on); a read cut into
key ranges across lanes also asks for the key to cut by and the table's size. A
statement that
reads two or more tables of SQL Server, PostgreSQL or MySQL asks all of it before
it is planned, side by side: one catalog query per server answers every table's
column facts and row count, and one zero-row read of all of each table's columns
answers every narrower read of it, each on its own pooled connection, at most four
at a time per server. A join of three Protheus tables over SQL Server used to ask
nine questions one after another, now four at once. A question that fails is asked
again as the plan needs it, one table at a time, so it fails, or reads, as it did.
StarRocks and Doris are asked one question at a time, as the plan needs each.

Each answer is asked once per run. The [kernel](../tools/kernel.md) and the
[REPL](../tools/repl.md) keep them for the session, so a query run again asks the
catalog nothing; `EXPLAIN ANALYZE` names what it took from there in a `catalog
cache` node. A session's answer is used for five minutes (`basalt kernel
--catalog-ttl`), and dropped sooner: by `reset`, and, as a statement ends, for the
whole database a `LOAD INTO`, `INSERT`, `UPDATE`, `DELETE`, `execute_on` or a
`conn.query('…')` read of that statement may have changed. A table changed behind the
session is caught as its read opens: a column of another type than the one kept, or
one more or fewer under `SELECT *`, fails the statement saying the table changed,
and the next run asks again; any statement that fails after using what an earlier
run kept drops its database's answers too. What is kept of a column's collation is
not checked against the read, so a collation someone else changes takes effect once
the five minutes are up.
