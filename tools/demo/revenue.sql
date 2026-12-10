-- Orders in PostgreSQL, the catalog as Parquet in S3, today's rate from a web API.
CREATE CONNECTION shop TYPE postgres OPTIONS (host = 'localhost', port = 15432, database = 'shop');

LET usd = (SELECT CAST(json_get(rates, 'USD') AS DECIMAL(12, 6))
           FROM 'https://api.frankfurter.dev/v1/latest?from=EUR&to=USD' WITH (format = 'json'));

LOAD INTO 'revenue.parquet' AS
SELECT p.category, o.country,
       count(*)                                     AS orders,
       round(sum(o.qty * p.price_eur) * $usd, 2)    AS revenue_usd
FROM shop.public.orders o
JOIN 's3://catalog/products.parquet' p ON p.sku = o.sku
WHERE o.ordered_at >= TIMESTAMP '2026-11-01 00:00:00'
GROUP BY ALL;
