-- Seeds the README demo: a product catalog as Parquet in S3 and a month of
-- orders in PostgreSQL. Not shown in the recording.
CREATE CONNECTION shop TYPE postgres OPTIONS (host = 'localhost', port = 15432, database = 'shop');

LOAD INTO 's3://catalog/products.parquet' AS
WITH c AS (SELECT range AS i FROM range(48))
SELECT 'SKU-' || lpad(CAST(i AS STRING), 4, '0') AS sku,
       CASE i % 6 WHEN 0 THEN 'Coffee' WHEN 1 THEN 'Tea' WHEN 2 THEN 'Kitchen'
                  WHEN 3 THEN 'Books' WHEN 4 THEN 'Garden' ELSE 'Toys' END AS category,
       CAST(round(4.5 + (i * 37 % 90) * 0.85, 2) AS DECIMAL(10, 2)) AS price_eur
FROM c;

LOAD INTO shop.public.orders REPLACE AS
WITH r AS (SELECT range AS i, abs(xxhash64(CAST(range AS STRING))) AS h,
                  abs(xxhash64(CAST(range AS STRING) || 'x')) AS g
           FROM range(1200000))
SELECT i + 1 AS order_id,
       1000 + h % 25000 AS customer_id,
       CASE WHEN g % 100 < 34 THEN 'US' WHEN g % 100 < 55 THEN 'DE' WHEN g % 100 < 72 THEN 'GB'
            WHEN g % 100 < 90 THEN 'BR' ELSE 'PT' END AS country,
       'SKU-' || lpad(CAST(CASE WHEN h % 7 < 3 THEN h % 12 ELSE h % 48 END AS STRING), 4, '0') AS sku,
       1 + (g / 100) % 4 AS qty,
       date_add(TIMESTAMP '2026-10-15 00:00:00', INTERVAL (h % 4147200) SECOND) AS ordered_at
FROM r;
