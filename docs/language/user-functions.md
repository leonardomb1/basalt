# User functions

`CREATE FUNCTION` names an expression, a block of statements or a query, so a
script can reuse it, and `CREATE VIEW` names a query read like a table
([Views](#views)). A function is its file's own: a file that `@include`s it
sees it only when it is declared `EXPORT FUNCTION` (or `EXPORT VIEW`) — by its
plain name, or as `st.name` through a library included `AS st`
([Scripts](scripts.md)). A table
function's body may call scalar functions, declared before or after it.

## Scalar and statement functions

`CREATE [OR REPLACE] FUNCTION nome(a [TYPE] [DEFAULT <expr>], ...)` — two body
forms. `AS <expr>;` is a scalar function, inlined at plan time; recursion and
arity mismatches are compile errors, declared types are checked against
literal arguments at the call site, defaults fill omitted trailing arguments.
`AS BEGIN <statements> END;` is a **statement function**, invoked with `CALL
nome(args);`; a body of statements without its `BEGIN` is an error naming it.
Its
params bind like loop variables (`$name`, `IDENTIFIER($name)`,
`${name}` in strings), rendered per call through the same machinery as a `FOR
EACH ROW OF` body. CALL nesting is depth-guarded (16); a statement function is
not atomic — a mid-body failure leaves earlier loads committed, exactly as if
the statements were inline. Plain re-declaration of a name is an error; `OR
REPLACE` is the sanctioned overwrite.

## Table functions

`CREATE [OR REPLACE] FUNCTION nome(a [TYPE] [DEFAULT <expr>], ...) RETURNS
TABLE AS <query>;` is a **table function**: a query with parameters, read
wherever a CTE could be — `FROM nome(args) [alias]`, or the right side of a
`JOIN`. Each call is the body with every `$a` replaced by its argument,
lowered to a derived table at plan time, so it behaves exactly as if the query
were written inline; two calls in one query (even of one function) are
independent, `WITH` clauses inside the body included. Without an alias, the
function's name qualifies its columns (`paid.id`). Arguments are plan-time
constants — literals, `$params`, loop variables, and expressions over them —
except under `JOIN LATERAL` (below). Arity, defaults and literal-argument
types are checked as for a scalar function, the body is checked where it is
declared, and an exported table function of an `@include`d file is called like a
local one, its body seeing its own file's names. A
built-in table source's name (`range`, `lines`, `fixed`, `split`, `chunks`) cannot be taken, `OR REPLACE` or not. A body
may call table functions declared before it; a call that reaches its own
function (possible only through `OR REPLACE`) stops at 16 levels. A discovery
query — `FOR EACH ROW OF (...)`, `EACH TABLE OF (SELECT ...)` — may call one
too, as it may read a derived table or open with `WITH`: their bindings run
ahead of the loop.

```sql
CREATE FUNCTION paid_orders(since DATE, branch STRING DEFAULT '01') RETURNS TABLE AS
  SELECT C5_NUM AS num, C5_CLIENTE AS cliente, C5_EMISSAO AS emissao
  FROM erp.dbo.SC5010
  WHERE D_E_L_E_T_ <> '*' AND C5_FILIAL = $branch AND C5_EMISSAO >= $since;

SELECT num, cliente FROM paid_orders($desde) WHERE cliente <> '000001';
```

## JOIN LATERAL

`CROSS JOIN LATERAL f(o.col) x` (or `JOIN LATERAL`, or `LEFT JOIN LATERAL …
ON TRUE` to keep rows with no match) passes each row's column. It is not a
query per row: where the body says `column = $param`, that conjunct leaves the
body and the call becomes an ordinary hash join `ON o.col = x.column` — the
table is read once, its other conditions still reach the source, and lanes
apply as to any join. So the body has to be one the join can stand for: a
read, joins, filters and a SELECT list, with the parameter only in `column =
$param` conjuncts of its WHERE (or on its own as a SELECT item, which is then
that column). A `LIMIT`, `DISTINCT`, `GROUP BY`, window or set operation, a
parameter compared any other way, or one never compared at all is refused at
plan time, naming it: a join could not apply them per row. A body that does
not select the column joins on it under the parameter's name, which `x.*`
then shows. Constant arguments in the same call stay constants.

```sql cont
CREATE FUNCTION itens(pedido) RETURNS TABLE AS
  SELECT C6_ITEM AS item, C6_PRODUTO AS produto, C6_QTDVEN AS qtd
  FROM erp.dbo.SC6010
  WHERE D_E_L_E_T_ <> '*' AND C6_NUM = $pedido;

-- one read of SC6010, joined on C6_NUM = p.num
SELECT p.num, p.cliente, i.produto, i.qtd
FROM paid_orders($desde) p CROSS JOIN LATERAL itens(p.num) i;
```

The one exception is a body that reads an http connection: an API cannot be
joined, so `JOIN LATERAL f(x.col)` calls it per row, in batches, and any
expression of the row may be passed — see [HTTP APIs](../connectors/http.md#calling-a-function-per-row).

## Views

`CREATE [OR REPLACE] VIEW name AS <query>;` is a table function without
parameters that is read by its bare name: `FROM name [alias]`, a `JOIN`'s
right side, or `FROM name()`. Like a CTE, it is inlined where it is read, so a
filter on it and the columns a query takes still reach the source: a view over
a Parquet file skips the row groups and leaves out the columns that a plain
read of the file would. Nothing is read where the view is declared. A query's
own CTE of the same name takes the view's place for that query.

A view's columns are named in its query (`SELECT x AS a`); a column list after
its name is refused, as are parameters, which make it a table function. Declaring
a name twice needs `OR REPLACE`, whether it was a view or a function before. A
view may read other views and table functions declared before it. `EXPORT VIEW`
shares it with the files that include this one, read as `alias.name` or, when
they include it without `AS`, by its own name. A session (the REPL, the
[kernel](../tools/kernel.md)) keeps it as it keeps a function.

```sql
CREATE VIEW orders_open AS
  SELECT o_orderkey AS id, o_custkey AS customer, o_totalprice AS total
  FROM 'data/orders.parquet'
  WHERE o_orderstatus = 'O';

SELECT customer, sum(total) AS open_total
FROM orders_open
WHERE total > 1000
GROUP BY customer;
```

### Materialized views

A plain view reads its source each time. A materialized one keeps a local copy of
the file or folder it reads, for a [kernel](../tools/kernel.md#store) to serve
queries from:

```sql
CREATE MATERIALIZED VIEW jobs_city REFRESH EVERY 1 MINUTE AS
  SELECT * FROM 's3://vent-data/serve/jobs_city.parquet';
```

Its query is `SELECT * FROM` one path of an object store (`s3://`, `az://`), a file
or a folder ending in `/`, with the read's `WITH (...)` options if it needs any. The
copy is of the objects as they are, byte for byte, so a query over the view skips row
groups and columns as it does over the source. What picks columns, filters or joins
goes in a view that reads this one. The interval is a whole number of `SECOND`,
`MINUTE`, `HOUR` or `DAY` (or their plurals): how often the copy is meant to be
refreshed, and so how old it may be.

`REFRESH MATERIALIZED VIEW a, b, c;` brings the copies up to date and answers a row a
view. basalt starts no refresh by itself: whoever runs the kernel sends the statement
as often as the views say. It needs a kernel with a store that it may write; anywhere
else, `basalt run` included, a materialized view is read as a plain view is, from its
source.
