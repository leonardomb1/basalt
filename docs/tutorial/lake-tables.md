# Lake tables

A Parquet file is written once. A **lake table** is a folder of Parquet files plus a
log that says which files make up the table at each version, so the table can grow,
take updates and deletes, and still be read as it was yesterday. basalt reads and
writes the two common formats, **Delta Lake** and **Apache Iceberg**, the same way,
as Spark writes them, so other engines read what it writes.

![A Delta table created from a CSV, merged into and deleted from, its history listed and two earlier versions counted, then copied into an Iceberg table partitioned by month and queried](https://raw.githubusercontent.com/leonardomb1/basalt/main/.github/assets/lake.gif)

## Create a table

A target folder with a `format` is a table. The first load creates it:

```sql,basalt
LOAD INTO 'lake/orders/' WITH (format = 'delta') AS
SELECT * FROM 'orders.csv' WHERE ordered_at < DATE '2026-04-01';

SELECT count(*) AS orders, max(ordered_at) AS latest FROM 'lake/orders/';
```

The folder now holds Parquet files and a `_delta_log/` with the table's first
version. A read finds the log by itself: the `format` is only needed to create.

## Add, merge, change and delete

A load into an existing table appends to it. `UPSERT ON (key)` merges instead:
rows whose key is already there replace the old ones, the others are added. Here
April's orders arrive along with a correction to a March order:

```sql,basalt
LOAD INTO 'lake/orders/' UPSERT ON (order_id) AS
SELECT * FROM 'orders.csv' WHERE ordered_at >= DATE '2026-04-01'
UNION ALL
SELECT order_id, customer_id, sku, qty + 1 AS qty, ordered_at, 'shipped' AS status
FROM 'orders.csv' WHERE order_id = 1003;

SELECT count(*) AS orders, max(ordered_at) AS latest FROM 'lake/orders/';
```

`UPDATE` and `DELETE` work on the table directly, as they would in a database:

```sql,basalt
UPDATE 'lake/orders/' SET status = 'shipped' WHERE status = 'paid' AND ordered_at < DATE '2026-03-10';
DELETE FROM 'lake/orders/' WHERE status = 'refunded';

SELECT status, count(*) AS orders FROM 'lake/orders/' GROUP BY status ORDER BY status;
```

## History and time travel

Every write was a new version, and `table_history` lists them, newest first:

```sql,basalt
SELECT version, timestamp, operation, parameters FROM table_history('lake/orders/');
```

The older versions are still there. `WITH (version = n)` reads the table as that
version left it, here before the delete:

```sql,basalt
SELECT 'now' AS at, count(*) AS orders FROM 'lake/orders/'
UNION ALL
SELECT 'version 2', count(*) FROM 'lake/orders/' WITH (version = 2)
UNION ALL
SELECT 'version 0', count(*) FROM 'lake/orders/' WITH (version = 0);
```

A mistake is undone by restoring an earlier version, which is itself a new version,
so nothing is lost:

```sql,basalt
CALL delta_restore('lake/orders/', 2);

SELECT count(*) AS orders FROM 'lake/orders/';
SELECT version, operation FROM table_history('lake/orders/') LIMIT 2;
```

## The same with Iceberg

Iceberg tables work the same way; only the `format` changes. Partitioning by month
keeps each month's files apart, so a read of one month skips the others:

```sql,basalt
LOAD INTO 'lake/orders_ice/' WITH (format = 'iceberg', partition_by = 'month(ordered_at)') AS
SELECT * FROM 'orders.csv';

DELETE FROM 'lake/orders_ice/' WHERE status = 'refunded';

SELECT date_trunc('month', ordered_at) AS month, count(*) AS orders
FROM 'lake/orders_ice/'
GROUP BY ALL
ORDER BY month;

SELECT version, snapshot_id, operation FROM table_history('lake/orders_ice/');
```

On a real system the table lives in object storage (`s3://`, `az://`) or
behind a catalog (an Iceberg REST catalog, Unity Catalog), and the statements stay
the same: see [Connections](../language/connections.md) and
[File formats](../language/formats.md#delta-lake).

Next: [Scripts](scripts.md).
