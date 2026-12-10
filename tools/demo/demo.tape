# The README's demo, recorded by tools/demo/record.sh (which starts the services
# it reads and runs this in VHS's image): https://github.com/charmbracelet/vhs
Output out/demo.gif

Set Shell "bash"
Set FontSize 15
Set Width 1380
Set Height 880
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 28ms
Set WindowBar Colorful

Hide
Type "export PATH=/work:$PATH SHOP_USER=demo SHOP_PASS=demo AWS_ENDPOINT_URL=http://127.0.0.1:19000 AWS_ACCESS_KEY_ID=demo AWS_SECRET_ACCESS_KEY=demo AWS_REGION=us-east-1 PS1='$ ' && clear"
Enter
Show

Sleep 500ms
Type "cat revenue.sql"
Sleep 300ms
Enter
Sleep 6s

Type "basalt run -q revenue.sql"
Sleep 300ms
Enter
Sleep 2.5s

Type `basalt run -c "SELECT country, sum(revenue_usd) AS revenue_usd FROM 'revenue.parquet' GROUP BY ALL ORDER BY 2 DESC;"`
Sleep 300ms
Enter
Sleep 4s

Ctrl+L
Type "basalt run -q --explain revenue.sql 2>&1 | sed -n '/^plan/,$p'"
Sleep 300ms
Enter
Sleep 9s
