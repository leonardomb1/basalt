# First queries

A file is a table. Name it in quotes where SQL expects a table, and basalt picks the
reader from its extension:

```sql,basalt
SELECT * FROM 'orders.csv' LIMIT 5;
```

Nobody declared the columns. basalt read the file's header and a sample of its rows,
and typed each column from what it found: `order_id` and `qty` are integers,
`ordered_at` is a date. `DESCRIBE` shows what it decided:

```sql,basalt
DESCRIBE SELECT * FROM 'orders.csv';
```

## Filter and sort

`WHERE` keeps the rows that match, `ORDER BY` sorts, and since `ordered_at` is a
date, comparing it with a date literal compares dates, not text:

```sql,basalt
SELECT order_id, sku, qty, ordered_at
FROM 'orders.csv'
WHERE status = 'refunded'
  AND ordered_at >= DATE '2026-03-15'
ORDER BY ordered_at;
```

## Computed columns

A `SELECT` list holds any expression. Name what you compute with `AS`:

```sql,basalt
SELECT order_id,
       qty,
       qty * 2                         AS doubled,
       upper(status)                   AS status,
       ordered_at + INTERVAL 7 DAY     AS follow_up
FROM 'orders.csv'
ORDER BY order_id
LIMIT 5;
```

## A first summary

`count`, `sum`, `min`, `max` and `avg` summarise the whole file when there is no
`GROUP BY`:

```sql,basalt
SELECT count(*)         AS orders,
       sum(qty)         AS units,
       min(ordered_at)  AS first_day,
       max(ordered_at)  AS last_day
FROM 'orders.csv';
```

A mistake is caught before anything runs, with where it is. Try this one, then
fix the column name:

```sql,basalt,error
SELECT order_id, stauts FROM 'orders.csv';
```

Next: [Joins and aggregates](joins-aggregates.md).
