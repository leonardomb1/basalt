# Shell scripts and schedules

A `.sql` file says what to do. A shell script says how to run it: with which
values, in which pipe, at what hour. basalt writes results to stdout and
everything else to stderr, and its exit code says whether trying again could
help, so it fits in a shell script as `sort` or `curl` does.

## A script and its wrapper

`cities.sql` holds the query, and declares what the caller may set:

<!-- file: cities.sql -->
```sql
PARAM min INT DEFAULT 1;

SELECT id, city FROM 'cities.csv' WHERE id >= $min;
```

`cities.sh`, beside it, runs it:

<!-- file: cities.sh -->
```sh
#!/bin/sh
set -eu
cd "$(dirname "$0")"
exec basalt run cities.sql -p min="${1:-1}" --quiet --format csv
```

```console
$ ./cities.sh 2
id,city
2,Santos
3,Jundiai
$ ./cities.sh two
cities.sql: error: PARAM `min`: `two` is not an integer
```

`cd` makes the paths in the SQL start from the script's folder, wherever it is
called from. `-p` gives the value to the `PARAM`, which checks its type: nothing
the caller sends becomes SQL. `exec` hands the exit code over as it is.

## In a pipe

`FROM STDIN` reads what a pipe brings, and `--format csv` prints rows and nothing
else:

```console
$ cat orders.csv | basalt run --quiet --format csv -c "
    SELECT region, sum(amount) AS total
    FROM STDIN GROUP BY region ORDER BY total DESC" | column -t -s,
region  total
east    310
north   162.75
south   80
```

stdin brings CSV, or JSON, NDJSON or XML with `WITH (format = …)`
([Standard input](../language/sources.md#standard-input)). A Parquet or Excel file
is read from a path. `--format` takes `json` for a reader of JSON lines, `tsv`,
and `arrow` or `parquet` for a program that reads those
([Output formats](cli.md#output-formats)).

A short query can live in the shell script. Quote the `'SQL'` word, so that the
shell leaves `$min` to basalt:

<!-- file: names.sh -->
```sh
#!/bin/sh
set -eu
basalt run - -p min="$1" --quiet --format csv <<'SQL' | tail -n +2 | cut -d, -f2 | sort
PARAM min INT;
SELECT id, city FROM 'cities.csv' WHERE id >= $min;
SQL
```

The script comes in on stdin there, so the query cannot read `STDIN` too.

A pipe's exit code is that of its last command, so `sort` would hide a failed
query. Where that matters, use `#!/bin/bash` with `set -euo pipefail`, or write to
a file first.

## Passwords

A connection named `erp` takes its user and password from `ERP_USER` and
`ERP_PASS`, and any option can be read with `env('NAME')`
([Connections](../language/connections.md)). Keep them in a file that only the
job's user can read (`chmod 600`), and load it in the shell script:

```sh
set -a
. /etc/basalt/erp.env
set +a
```

Leave passwords out of the SQL, which goes into Git, and out of `-p`, which anyone
on the machine can read in `ps`.

## When it fails

| code | meaning | what to do |
|------|---------|------------|
| `0`  | done | |
| `1`  | the script or the data is wrong | fix it: another try fails the same way |
| `2`  | the command line is wrong | fix it |
| `75` | the network or a server failed | try again later |
| `130`| interrupted | |

basalt already tries a lost connection again for up to 30 seconds
([Exit codes](cli.md#exit-codes)). For a server that stays away longer, wait and
run the script again, on code `75` alone:

<!-- file: retry.sh -->
```sh
#!/bin/sh
set -eu
cd "$(dirname "$0")"
tries=1
until basalt run load.sql --quiet; do
  code=$?
  [ "$code" -eq 75 ] && [ "$tries" -lt 4 ] || exit "$code"
  tries=$((tries + 1))
  sleep 60
done
```

A load that replaces a file or a table, or merges by key (`UPSERT ON`), can run any
number of times with the same outcome. Be careful with `APPEND`: when the second of
two loads fails, the script's next run appends the first one's rows again
([LOAD INTO](../language/load-into.md)).

## On a schedule

### cron

```text
PATH=/usr/local/bin:/usr/bin:/bin
0 6 * * *  flock -n /tmp/daily.lock /opt/jobs/daily.sh >> /var/log/daily.log 2>&1
```

- cron starts a job with a `PATH` of `/usr/bin:/bin`, so a basalt in
  `/usr/local/bin` is not found without the first line.
- `flock -n` skips a run while the one before it is still going.
- With `--quiet` the log holds errors alone. Without it, each run adds a line
  such as `Loaded 12 rows into daily.parquet in 41ms (293 rows/s)`, and with `--log-format json`
  one a program can read.

### systemd

A timer also makes up for a run missed while the machine was off, keeps the output
in the journal, and can do the retries, so `daily.sh` needs no loop. In
`/etc/systemd/system/daily.service`:

```ini
[Unit]
Description=Daily load
StartLimitIntervalSec=1h
StartLimitBurst=4

[Service]
Type=oneshot
User=etl
EnvironmentFile=/etc/basalt/erp.env
ExecStart=/opt/jobs/daily.sh
RestartForceExitStatus=75
RestartSec=60
```

and in `/etc/systemd/system/daily.timer`:

```ini
[Unit]
Description=Daily load at 06:00

[Timer]
OnCalendar=*-*-* 06:00
Persistent=true

[Install]
WantedBy=timers.target
```

```console
# systemctl daemon-reload
# systemctl enable --now daily.timer
# systemctl start daily.service      # once now, to see it work
# journalctl -u daily.service        # what it said
```

`RestartForceExitStatus=75` starts the job again a minute after a failure worth
another try, and `StartLimitBurst` stops at the fourth try in an hour. Any other
failure is left failed, for `systemctl --failed` to show. systemd never runs two of
one service at once, so there is no need for `flock`.

`EnvironmentFile` takes `NAME=value` lines, without `export`, which the shell's `.`
above reads too.
