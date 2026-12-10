# The README's REPL demo, recorded by tools/demo/record.sh after demo.tape:
# completion, a result, an export loop's progress, and \view's sort, filter and find.
Output out/repl.gif

Set Shell "bash"
Set FontSize 15
Set Width 1380
Set Height 880
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 24ms
Set WindowBar Colorful

Hide
Type "export PATH=/work:$PATH HOME=/work SHOP_USER=demo SHOP_PASS=demo AWS_ENDPOINT_URL=http://127.0.0.1:19000 AWS_ACCESS_KEY_ID=demo AWS_SECRET_ACCESS_KEY=demo AWS_REGION=us-east-1 PS1='$ ' && clear"
Enter
Show

Sleep 500ms
Type "basalt repl"
Enter
Sleep 2s

Type "SELECT country, count(*) AS orders FROM shop.public.or"
Sleep 400ms
Tab
Sleep 800ms
Type " GROUP BY ALL;"
Sleep 400ms
Enter
Sleep 3s

Type "FOR EACH ROW OF (SELECT DISTINCT country FROM shop.public.orders) AS (c)"
Enter
Type "  LOAD INTO IDENTIFIER('s3://lake/orders_' || lower($c) || '.parquet') AS"
Enter
Type "  SELECT * FROM shop.public.orders WHERE country = $c;"
Enter
Type "END FOR;"
Sleep 400ms
Enter
Sleep 4s

Ctrl+L
Sleep 300ms
Type "SELECT o.order_id, o.country, p.category, o.qty, p.price_eur, o.ordered_at"
Enter
Type "FROM 's3://lake/orders_br.parquet' o JOIN 's3://catalog/products.parquet' p ON p.sku = o.sku;"
Sleep 400ms
Enter
Sleep 3s

Type "\view"
Enter
Sleep 1.5s
Right
Sleep 300ms
Right
Sleep 500ms
Type "s"
Sleep 1.2s
Type "/"
Sleep 300ms
Type "Tea"
Sleep 500ms
Enter
Sleep 1.5s
Right
Sleep 300ms
Right
Sleep 500ms
Type "s"
Sleep 400ms
Type "s"
Sleep 1.2s
Type "f"
Sleep 300ms
Type "2026-11-2"
Sleep 500ms
Enter
Sleep 3s
Type "q"
Sleep 800ms
Type "\q"
Enter
Sleep 1s
