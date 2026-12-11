# The README's lake demo, recorded by tools/demo/record.sh in VHS's image: a Delta
# table created from the tutorial's orders.csv, merged into, deleted from, its
# history and an earlier version read, then copied into an Iceberg table
# partitioned by month and queried.
Output out/lake.gif

Set Shell "bash"
Set FontSize 15
Set Width 1380
Set Height 600
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 24ms
Set WindowBar Colorful

Hide
Type "export PATH=/work:$PATH PS1='$ ' && clear"
Enter
Show

Sleep 500ms
Type `basalt run -c "LOAD INTO 'lake/orders/' WITH (format = 'delta') AS SELECT * FROM 'orders.csv' WHERE ordered_at < DATE '2026-04-01';"`
Sleep 300ms
Enter
Sleep 1.5s
Type `basalt run -c "LOAD INTO 'lake/orders/' UPSERT ON (order_id) AS SELECT * FROM 'orders.csv';"`
Sleep 300ms
Enter
Sleep 1.5s
Type `basalt run -c "DELETE FROM 'lake/orders/' WHERE status = 'refunded';"`
Sleep 300ms
Enter
Sleep 2s

Type `basalt run -c "SELECT version, operation, parameters FROM table_history('lake/orders/');"`
Sleep 300ms
Enter
Sleep 4s
Type `basalt run -c "SELECT (SELECT count(*) FROM 'lake/orders/' WITH (version = 0)) AS v0, (SELECT count(*) FROM 'lake/orders/' WITH (version = 1)) AS v1, count(*) AS now FROM 'lake/orders/';"`
Sleep 300ms
Enter
Sleep 4s

Ctrl+L
Type `basalt run -c "LOAD INTO 'lake/orders_ice/' WITH (format = 'iceberg', partition_by = 'month(ordered_at)') AS SELECT * FROM 'lake/orders/';"`
Sleep 300ms
Enter
Sleep 1.5s
Type "find lake/orders_ice -type d"
Sleep 300ms
Enter
Sleep 2.5s
Type `basalt run -c "SELECT status, count(*) AS orders, sum(qty) AS units FROM 'lake/orders_ice/' WHERE ordered_at >= DATE '2026-04-01' GROUP BY status;"`
Sleep 300ms
Enter
Sleep 6s
