# Learn basalt

This tutorial teaches basalt by doing. Each lesson is a handful of short scripts
over the same small dataset, and every script with a **▶ Run** button runs right
in this page: the book loads basalt, built for WebAssembly, the first time you
press it. Change a script and run it again. Nothing you do leaves your browser.

The dataset is a small coffee shop's sales, three files in three formats:

| File | What it holds |
|---|---|
| `orders.csv` | 60 orders: `order_id`, `customer_id`, `sku`, `qty`, `ordered_at`, `status` |
| `customers.json` | 12 customers: `id`, `name`, `region`, `since`, `tags` |
| `products.csv` | 7 products: `sku`, `name`, `category`, `price` |

A page keeps one session: a table one block writes is there for the blocks after
it, so run a lesson's blocks in order. **↺ Reset** puts the files back as they were.

```sql,basalt
SELECT * FROM 'products.csv';
```

## The lessons

1. [First queries](first-queries.md): read a file, filter, sort, see its types.
2. [Joins and aggregates](joins-aggregates.md): combine the three files, group, rank.
3. [Shaping data](shaping-data.md): types, dates, text, JSON and missing values.
4. [Loading results](loading.md): write Parquet, CSV and JSON, and read them back.
5. [Lake tables](lake-tables.md): Delta and Iceberg tables you update, merge into and travel back in.
6. [Scripts](scripts.md): parameters, variables, functions and loops.
7. [Beyond the browser](beyond-the-browser.md): the command line, databases and object storage.

The lessons run the same on the command line: save a block as `lesson.sql` next to
copies of the three files and run `basalt run lesson.sql`. The files are in
[`docs/playground/data/`](https://github.com/leonardomb1/basalt/tree/main/docs/playground/data).
