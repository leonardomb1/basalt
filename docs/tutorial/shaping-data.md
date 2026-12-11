# Shaping data

Real files rarely arrive in the shape a report needs. This lesson is the toolbox:
types, dates, text, nested JSON and missing values.

## Types and casts

JSON has no date type, so `since` in `customers.json` is text. `CAST` makes it a
date, and then date arithmetic works on it. `try_cast` gives NULL instead of failing
when a value does not fit:

```sql,basalt
SELECT name,
       since,
       CAST(since AS DATE)                                  AS since_date,
       date_diff('day', CAST(since AS DATE), DATE '2026-04-15') AS days_as_customer,
       try_cast('not a date' AS DATE)                       AS nothing
FROM 'customers.json'
ORDER BY since_date
LIMIT 5;
```

## Dates

`date_trunc` cuts a date to the start of its week, month or year, the usual way to
bucket events. `strftime` formats one as text, and `extract` takes a part out:

```sql,basalt
SELECT date_trunc('week', ordered_at)       AS week,
       strftime(min(ordered_at), '%d %b')   AS first_order,
       count(*)                             AS orders
FROM 'orders.csv'
GROUP BY date_trunc('week', ordered_at)
ORDER BY week;
```

## Text

String functions clean and reshape text. `split_part` takes a piece out of a
delimited value:

```sql,basalt
SELECT name,
       split_part(name, ' ', 1)                                AS first_name,
       split_part(name, ' ', 2)                                AS last_name,
       left(name, 1) || left(split_part(name, ' ', 2), 1)      AS initials,
       lower(replace(name, ' ', '.')) || '@example.com'        AS email
FROM 'customers.json'
ORDER BY last_name
LIMIT 5;
```

`regexp_extract` takes a match out of free text, here the pack size at the end of
a product's name, when it has one:

```sql,basalt
SELECT name,
       regexp_extract(name, '([0-9]+)(g|kg)$', 1) AS amount,
       regexp_extract(name, '([0-9]+)(g|kg)$', 2) AS unit
FROM 'products.csv'
ORDER BY name;
```

## CASE turns rules into columns

`CASE` picks a value by the first rule that matches, the way a spreadsheet's
nested IF would:

```sql,basalt
SELECT order_id,
       qty,
       CASE
         WHEN status = 'refunded' THEN 'lost'
         WHEN qty >= 5            THEN 'bulk'
         WHEN qty >= 2            THEN 'regular'
         ELSE 'single'
       END AS kind
FROM 'orders.csv'
ORDER BY order_id
LIMIT 8;
```

## Nested JSON

Each customer's `tags` is a JSON array. `JSON_EACH` turns its elements into rows,
so the tags can be counted like any column:

```sql,basalt
SELECT tag, count(*) AS customers
FROM 'customers.json'
CROSS JOIN UNNEST(JSON_EACH(tags)) AS t(tag)
GROUP BY tag
ORDER BY customers DESC, tag;
```

And the other way: `string_agg` folds rows back into one text per group:

```sql,basalt
SELECT region, string_agg(name, ', ' ORDER BY name) AS customers
FROM 'customers.json'
GROUP BY region
ORDER BY region;
```

## Missing values

A product that nobody ordered joins to nothing, and a `LEFT JOIN` keeps it with
NULLs. `coalesce` replaces a NULL with a default, and `nullif` makes a value NULL,
here to avoid dividing by zero. Integers divide as integers (`9 / 4` is `2`), so the
`1.0 *` makes the division a decimal one:

```sql,basalt
SELECT p.sku,
       coalesce(sum(o.qty), 0)                                AS units,
       count(o.order_id)                                      AS orders,
       round(1.0 * sum(o.qty) / nullif(count(o.order_id), 0), 2) AS units_per_order
FROM 'products.csv' p
LEFT JOIN 'orders.csv' o ON o.sku = p.sku AND o.status = 'shipped'
GROUP BY p.sku
ORDER BY units DESC;
```

Next: [Loading results](loading.md).
