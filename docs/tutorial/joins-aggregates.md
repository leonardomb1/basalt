# Joins and aggregates

Files of different formats join like tables in a database. Here a CSV file, a JSON
file and another CSV file become one row per order:

```sql,basalt
SELECT o.order_id,
       c.name     AS customer,
       p.name     AS product,
       o.qty,
       o.qty * p.price AS amount
FROM 'orders.csv'     o
JOIN 'customers.json' c ON c.id  = o.customer_id
JOIN 'products.csv'   p ON p.sku = o.sku
ORDER BY o.order_id
LIMIT 8;
```

## Group and filter groups

`GROUP BY` makes one row per group; `HAVING` filters the groups after they are
summed, where `WHERE` filters rows before:

```sql,basalt
SELECT c.region,
       count(*)                          AS orders,
       round(sum(o.qty * p.price), 2)    AS revenue
FROM 'orders.csv'     o
JOIN 'customers.json' c ON c.id  = o.customer_id
JOIN 'products.csv'   p ON p.sku = o.sku
WHERE o.status <> 'refunded'
GROUP BY c.region
HAVING count(*) >= 10
ORDER BY revenue DESC;
```

## A WITH clause names a step

A long query reads better as steps. `WITH` names one, and the query after it reads
it like a table:

```sql,basalt
WITH sales AS (
  SELECT c.region, p.name AS product, o.qty * p.price AS amount
  FROM 'orders.csv'     o
  JOIN 'customers.json' c ON c.id  = o.customer_id
  JOIN 'products.csv'   p ON p.sku = o.sku
  WHERE o.status <> 'refunded'
)
SELECT region, product, round(sum(amount), 2) AS revenue
FROM sales
GROUP BY region, product
ORDER BY region, revenue DESC;
```

## Window functions rank within a group

A window function computes over the rows around each row without collapsing them.
`rank() OVER (PARTITION BY region ORDER BY revenue DESC)` numbers each region's
products from its best seller, and `QUALIFY` keeps the top one of each:

```sql,basalt
WITH revenue AS (
  SELECT c.region, p.name AS product, sum(o.qty * p.price) AS revenue
  FROM 'orders.csv'     o
  JOIN 'customers.json' c ON c.id  = o.customer_id
  JOIN 'products.csv'   p ON p.sku = o.sku
  GROUP BY c.region, p.name
)
SELECT region, product, round(revenue, 2) AS revenue
FROM revenue
QUALIFY rank() OVER (PARTITION BY region ORDER BY revenue DESC) = 1
ORDER BY region;
```

A running total is a window too, ordered by day:

```sql,basalt
SELECT ordered_at,
       sum(qty)                                     AS units,
       sum(sum(qty)) OVER (ORDER BY ordered_at)     AS running_units
FROM 'orders.csv'
GROUP BY ordered_at
ORDER BY ordered_at
LIMIT 10;
```

## Customers with nothing shipped

`NOT EXISTS` keeps the customers for whom the subquery finds no row: here, no
shipped order:

```sql,basalt
SELECT c.name, c.region
FROM 'customers.json' c
WHERE NOT EXISTS (
  SELECT 1 FROM 'orders.csv' o
  WHERE o.customer_id = c.id AND o.status = 'shipped'
)
ORDER BY c.name;
```

Next: [Shaping data](shaping-data.md).
