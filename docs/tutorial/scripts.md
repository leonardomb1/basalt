# Scripts

A pipeline that runs every night is a script: a file of statements with the
values that change between runs pulled out as parameters, checked before it runs.

## Parameters

`PARAM` declares a value the run supplies, with a type and a default. `$name` reads
it. On the command line, `basalt run daily.sql -p since=2026-04-01` binds it; here
the default is used. Change it and run again:

```sql,basalt
PARAM since  DATE   DEFAULT '2026-04-01';
PARAM status STRING DEFAULT 'paid';

SELECT count(*) AS orders, min(ordered_at) AS first, max(ordered_at) AS last
FROM 'orders.csv'
WHERE ordered_at >= $since AND status = $status;
```

A parameter is typed: `since` is a date, so `$since` compares as one, and a value
that is not a date fails before any data is read.

## LET holds a value

`LET` computes a value once, when the script reaches it, and `$name` reads it from
then on. A query in parentheses gives one cell:

```sql,basalt
LET best_region = (
  SELECT region FROM (
    SELECT c.region, count(*) AS orders
    FROM 'orders.csv' o JOIN 'customers.json' c ON c.id = o.customer_id
    GROUP BY c.region
  )
  ORDER BY orders DESC
  LIMIT 1
);

SELECT $best_region AS region, c.name, count(*) AS orders
FROM 'orders.csv' o JOIN 'customers.json' c ON c.id = o.customer_id
WHERE c.region = $best_region
GROUP BY c.name
ORDER BY orders DESC;
```

`LET name = TABLE (...)` holds a whole result in memory, read like a table by the
statements after it, without reading the files again:

```sql,basalt
LET sales = TABLE (
  SELECT o.order_id, o.ordered_at, c.region, o.qty * p.price AS amount
  FROM 'orders.csv'     o
  JOIN 'customers.json' c ON c.id  = o.customer_id
  JOIN 'products.csv'   p ON p.sku = o.sku
  WHERE o.status <> 'refunded'
);

SELECT region, round(sum(amount), 2) AS revenue FROM sales GROUP BY region ORDER BY region;
SELECT count(*) AS orders, round(avg(amount), 2) AS average FROM sales;
```

## Functions

`CREATE FUNCTION` names an expression, so a rule is written once:

```sql,basalt
CREATE FUNCTION with_tax(amount, rate DEFAULT 0.1) AS round(amount * (1 + rate), 2);

SELECT name, price, with_tax(price) AS taxed, with_tax(price, 0.2) AS taxed_more
FROM 'products.csv'
ORDER BY price DESC
LIMIT 4;
```

A function can return a table too, a query with parameters:

```sql,basalt
CREATE FUNCTION orders_of(cat) RETURNS TABLE AS
  SELECT o.* FROM 'orders.csv' o JOIN 'products.csv' p ON p.sku = o.sku
  WHERE p.category = $cat;

SELECT 'coffee' AS category, count(*) AS orders FROM orders_of('coffee')
UNION ALL
SELECT 'gear', count(*) FROM orders_of('gear');
```

## Loops

`FOR EACH ROW OF` runs its body once per row of a query. Here each region gets
its own file: `${region}` puts the row's value into the file's name.

```sql,basalt
FOR EACH ROW OF (SELECT DISTINCT region FROM 'customers.json') AS (region)
  LOAD INTO 'region_${region}.csv' AS
  SELECT o.*
  FROM 'orders.csv' o JOIN 'customers.json' c ON c.id = o.customer_id
  WHERE c.region = $region;
END FOR;

SELECT 'north' AS file, count(*) AS rows FROM 'region_north.csv'
UNION ALL SELECT 'south', count(*) FROM 'region_south.csv'
UNION ALL SELECT 'east',  count(*) FROM 'region_east.csv'
UNION ALL SELECT 'west',  count(*) FROM 'region_west.csv';
```

## Guarding a run

`THROW ... WHEN` stops a script when something is wrong, before it writes a bad
result. Raise the threshold and see it fail:

```sql,basalt
LET refunds = (SELECT count(*) FROM 'orders.csv' WHERE status = 'refunded');
THROW 'too many refunds: ' || $refunds WHEN $refunds > 20;

SELECT $refunds AS refunds, 'within limits' AS verdict;
```

Next: [Beyond the browser](beyond-the-browser.md).
