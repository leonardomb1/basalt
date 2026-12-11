# Loading results

So far every query printed its rows. `LOAD INTO` writes them instead, and that is
most of what a pipeline does: read from somewhere, shape the rows, write them
somewhere else. The target's extension picks the writer, as the source's picks the
reader.

```sql,basalt
LOAD INTO 'sales.parquet' AS
SELECT o.order_id,
       o.ordered_at,
       c.region,
       p.category,
       o.qty * p.price AS amount
FROM 'orders.csv'     o
JOIN 'customers.json' c ON c.id  = o.customer_id
JOIN 'products.csv'   p ON p.sku = o.sku
WHERE o.status <> 'refunded';
```

The file now exists, a Parquet file, typed and compressed. Read it back like any
other:

```sql,basalt
SELECT region, category, round(sum(amount), 2) AS revenue
FROM 'sales.parquet'
GROUP BY ALL
ORDER BY revenue DESC
LIMIT 5;
```

## One script, several steps

A script is a list of statements run in order, so one step can read what the step
before it wrote. Here a daily summary is written as CSV and as JSON lines from the
Parquet file:

```sql,basalt
LOAD INTO 'daily.csv' AS
SELECT ordered_at AS day, count(*) AS orders, round(sum(amount), 2) AS revenue
FROM 'sales.parquet'
GROUP BY ordered_at
ORDER BY day;

LOAD INTO 'daily.ndjson' AS
SELECT * FROM 'daily.csv' WHERE revenue > 300;

SELECT * FROM 'daily.ndjson';
```

## Replace or append

A plain `LOAD INTO` a file replaces it, so running a script twice gives the same
file, never doubled rows. `APPEND` adds to a CSV or NDJSON file instead:

```sql,basalt
LOAD INTO 'log.csv' AS SELECT 'first run' AS note, 1 AS n;
LOAD INTO 'log.csv' APPEND AS SELECT 'second run' AS note, 2 AS n;
SELECT * FROM 'log.csv';
```

Parquet files are not appended to: each is written whole. A dataset that grows by
many writes, and that takes updates and deletes, is a folder: a lake table, the next
lesson.

Next: [Lake tables](lake-tables.md).
