#!/usr/bin/env bash
# Integration suite: seed CSV -> write to each backend (auto-created table or
# blob) -> read back -> compare against tests/integration/expected.csv. Needs docker compose.
#
#   ./tests/integration/run.sh                 all suites
#   ./tests/integration/run.sh azure           only that suite (boots only the containers it needs)
#   ./tests/integration/run.sh mysql postgres  several
#   KEEP=1 ./tests/integration/run.sh azure    leave the stack up afterwards
#
# Suite names: mysql postgres sqlserver starrocks doris sftp smb azure parquet s3 iceberg unity
# arrow stdout kernel
# (arrow needs `uv`: it reads the stream back with pyarrow; stdout needs nothing;
# kernel needs python3 and boots PostgreSQL; azure and s3 need python3, to put the
# Delta table; iceberg reads its catalog's tables back with PyIceberg in a python
# container)
# Scripts are Basalt SQL (the BSL parser was removed in v0.2.0); connection
# attrs are passed as `OPTIONS(...)` bodies.
set -euo pipefail
cd "$(dirname "$0")/../.."

ALL_SUITES="mysql postgres sqlserver starrocks doris clickhouse sftp smb azure parquet s3 iceberg unity arrow stdout kernel"
DEFAULT_SUITES="$ALL_SUITES"
SUITES="${*:-$DEFAULT_SUITES}"

for s in $SUITES; do
  case " $ALL_SUITES " in
    *" $s "*) ;;
    *) echo "unknown suite '$s'; known: $ALL_SUITES" >&2; exit 2 ;;
  esac
done

# Only start what the selected suites actually need — StarRocks alone takes
# minutes, so booting it to test one CSV path makes the suite unusable to iterate on.
services=""
for s in $SUITES; do
  case $s in
    mysql)     services="$services mysql" ;;
    postgres)  services="$services postgres" ;;
    sqlserver) services="$services mssql" ;;
    starrocks) services="$services starrocks flighttls" ;;
    doris)     services="$services doris" ;;
    clickhouse) services="$services clickhouse" ;;
    sftp)      services="$services sftp" ;;
    smb)       services="$services smb" ;;
    azure)     services="$services azurite" ;;
    s3)        services="$services s3" ;;
    iceberg)   services="$services s3 iceberg-rest" ;;
    unity)     mkdir -p /tmp/basalt-it-unity && chmod 777 /tmp/basalt-it-unity; services="$services unity" ;;
    parquet)   services="$services static static-norange pqtls" ;;  # local fixtures, plus HTTP(S)
    kernel)    services="$services postgres" ;;  # the session catalog cache
  esac
done

zig build
B=${B:-./zig-out/bin/basalt}
COMPOSE="docker compose -f tests/integration/compose.yaml"

# The sftp suite logs in with a key made here, for this run only.
keydir=$(mktemp -d)
ssh-keygen -q -t ed25519 -N '' -C basalt-it -f "$keydir/id_ed25519"
ssh-keygen -q -t ed25519 -N 'it-pp' -C basalt-it-pp -f "$keydir/id_pp"
SFTP_PUBKEY=$(cat "$keydir/id_ed25519.pub")
export SFTP_PUBKEY

echo "==> suites: $SUITES"
# A suite with no service (arrow) must not start the whole stack: a bare
# `compose up` brings every container up, StarRocks included.
if [ -n "$services" ]; then
  echo "==> starting:$services"
  # shellcheck disable=SC2086
  $COMPOSE up -d --wait $services
  trap '[ "${KEEP:-}" ] || '"$COMPOSE"' down -v' EXIT
fi

out=$(mktemp -d)
pass=0
fail=0

# Runs basalt with its output captured. The run summary prints even under -q, so
# letting it through would bury the PASS/FAIL lines; on failure the captured
# output is shown, which is when it is actually wanted.
brun() {
  if $B "$@" -q >"$out/last.log" 2>&1; then return 0; fi
  echo "--- basalt output ---"
  tail -20 "$out/last.log"
  return 1
}

runs() { # is suite $1 selected?
  case " $SUITES " in *" $1 "*) return 0 ;; *) return 1 ;; esac
}

report() { # $1 name, $2 ok|bad
  if [ "$2" = ok ]; then
    echo "PASS $1"; pass=$((pass + 1))
  else
    echo "FAIL $1"; fail=$((fail + 1))
  fi
}

kernel_part() { # one part of kernel.py, named by its flag, with the part's arguments
  python3 tests/integration/kernel.py "$B" "$@" >"$out/kernel-part.log" 2>&1 || true
  grep -E '^(PASS|FAIL) ' "$out/kernel-part.log" || tail -20 "$out/kernel-part.log"
  pass=$((pass + $(grep -c '^PASS ' "$out/kernel-part.log" || true)))
  fail=$((fail + $(grep -c '^FAIL ' "$out/kernel-part.log" || true)))
}

check() { # $1 name, $2 actual csv, $3 expected csv
  if diff -u "$3" "$2" >"$out/$1.diff" 2>&1; then
    report "$1" ok
  else
    report "$1" bad
    head -20 "$out/$1.diff"
  fi
}

sqlrt() { # $1 connector, $2 OPTIONS(...) body -- round trip via replace + table read
  local decl="CREATE CONNECTION db TYPE $1 OPTIONS ($2);"
  if brun run -c "$decl
LOAD INTO db.basalt_it REPLACE AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$decl
LOAD INTO '$out/$1.csv' AS SELECT * FROM db.basalt_it ORDER BY id;"; then
    check "$1" "$out/$1.csv" tests/integration/expected.csv
  else
    report "$1 (run error)" bad
  fi
}

volrt() { # $1 connector, $2 OPTIONS(...) body
  local decl="CREATE CONNECTION db TYPE $1 OPTIONS ($2);"
  if brun run -c "$decl
LOAD INTO db.basalt_vol REPLACE AS SELECT * FROM '$volcsv';" &&
     brun run -c "$decl
LOAD INTO '$out/vol_$1.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM db.basalt_vol;"; then
    check "$1-volume" "$out/vol_$1.csv" "$out/vol_expected.csv"
  else
    report "$1-volume (run error)" bad
  fi
}

# ORDER BY ... LIMIT and LIMIT descend into the source (pushdown.planTopN). Each
# pushed query must answer exactly what the engine alone does — the reference
# adds `to_hex(id) IS NOT NULL`, always true and never pushed, which keeps the
# whole sort here — and the debug log must show whether it descended. The keys
# carry nulls, so a source placing them otherwise than the engine (mysql and
# sqlserver put them first ascending) shows up as a diff.
topnrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 LOAD target
  local decl=$2
  if ! brun run -c "$decl
LOAD INTO $3 REPLACE AS SELECT CAST(id AS INT) AS id, CAST(v AS INT) AS v, CAST(ts AS TIMESTAMP) AS ts, CAST(amt AS DECIMAL(10,2)) AS amt, name FROM 'tests/integration/topn.csv';"; then
    report "$1-topn (load error)" bad
    return
  fi
  tq() { # label, cols, where, order/limit, pushed|refused, test name
    local w=$3 ref
    if [ -n "$w" ]; then ref="WHERE ($w) AND to_hex(id) IS NOT NULL"; w="WHERE $w"; else ref="WHERE to_hex(id) IS NOT NULL"; fi
    local g="$out/topn_$1_$2"
    $B run --format csv --log-level debug -c "$decl SELECT $2 FROM db.it_topn $w $4;" >"$g.csv" 2>"$g.log" &&
      $B run --format csv -q -c "$decl SELECT $2 FROM db.it_topn $ref $4;" >"$g.ref" 2>&1
    local how=refused
    grep -q "top-N pushdown" "$g.log" && how=pushed
    if cmp -s "$g.ref" "$g.csv" && [ -s "$g.csv" ] && [ "$how" = "$5" ]; then
      report "$1-topn-$6" ok
    else
      report "$1-topn-$6 (got $how, want $5)" bad
      diff "$g.ref" "$g.csv" | head -8 || true
    fi
  }
  tq "$1" "id, v"      ""      "ORDER BY v DESC, id LIMIT 4"            pushed int-desc-nulls-first
  tq "$1" "id, v"      ""      "ORDER BY v DESC NULLS LAST, id LIMIT 4" pushed int-desc-nulls-last
  tq "$1" "id, ts"     ""      "ORDER BY ts NULLS FIRST, id LIMIT 4"    pushed timestamp-asc-nulls-first
  tq "$1" "id, v"      ""      "ORDER BY v DESC, id LIMIT 8"            pushed int-desc-every-row
  tq "$1" "id, ts"     ""      "ORDER BY ts, id LIMIT 8"                pushed timestamp-asc-nulls-last
  tq "$1" "id, amt"    ""      "ORDER BY amt DESC, id LIMIT 3 OFFSET 2" pushed decimal-with-offset
  tq "$1" "id, v"      "id > 2" "ORDER BY v, id LIMIT 3"                pushed filter-and-topn
  tq "$1" "id AS k, v" ""      "ORDER BY k DESC LIMIT 2"                pushed renamed-key
  tq "$1" "id, name"   ""      "ORDER BY name, id LIMIT 3"              refused string-key
  tq "$1" "id, v"      "to_hex(v) = '5'" "ORDER BY v, id LIMIT 3"       refused untranslatable-filter
  # a plain LIMIT's rows are the source's pick: count them, and see it descended
  if $B run --format csv --log-level debug -c "$decl SELECT id FROM db.it_topn LIMIT 3 OFFSET 1;" >"$out/topn_plain.csv" 2>"$out/topn_plain.log" &&
     [ "$(tail -n +2 "$out/topn_plain.csv" | wc -l)" = 3 ] && grep -q "top-N pushdown: limit 4" "$out/topn_plain.log"; then
    report "$1-topn-plain-limit-offset" ok
  else
    report "$1-topn-plain-limit-offset" bad
  fi
}

# The source's catalog, as basalt asks it: SHOW TABLES lists a table, and Tab
# offers the columns of a table named at the very end of the script, with their
# type. Runs after topnrt, whose it_topn table it looks for.
catalogrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 schema holding it_topn
  if $B run --format csv -c "$2 SHOW TABLES FROM db.$3 LIKE 'it_topn';" >"$out/cat_$1.csv" 2>&1 &&
     grep -q "^$3,it_topn," "$out/cat_$1.csv"; then
    report "$1-show-tables" ok
  else
    report "$1-show-tables" bad; head -5 "$out/cat_$1.csv"
  fi
  local s="$2 SELECT amt FROM db.$3.it_topn"
  local at=$(( ${#2} + 11 ))
  if $B complete --connect --pos "$at" -c "$s" >"$out/cmp_$1.json" 2>/dev/null &&
     python3 -c 'import json,sys; o=json.load(open(sys.argv[1])); sys.exit(0 if any(i["text"]=="amt" and i["kind"]=="column" and i.get("detail") for i in o["items"]) else 1)' "$out/cmp_$1.json"; then
    report "$1-complete-columns" ok
  else
    report "$1-complete-columns" bad; cat "$out/cmp_$1.json"
  fi
}

MYSQL_OPTS="host = '127.0.0.1', port = 33306, user = 'root', password = 'it', database = 'it'"
PG_OPTS="host = '127.0.0.1', port = 35432, user = 'postgres', password = 'it', database = 'it'"
MSSQL_OPTS="host = '127.0.0.1', port = 31433, user = 'sa', password = 'It_Passw0rd1', database = 'master', tls = 'insecure'"

runs mysql     && sqlrt mysql     "$MYSQL_OPTS"
runs postgres  && sqlrt postgres  "$PG_OPTS"
runs sqlserver && sqlrt sqlserver "$MSSQL_OPTS"

# CALL execute_on: a batch of several statements runs as sent (MySQL's needs the
# session's multi-statement option), EXPLAIN ANALYZE only names it, and a failing
# statement fails the run with the server's words.
execrt() { # $1 label, $2 CREATE CONNECTION db ...
  local decl=$2 n why
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_exec; CREATE TABLE it_exec (a INT); INSERT INTO it_exec VALUES (1), (2)\$\$);
EXPLAIN ANALYZE CALL execute_on('db', \$\$DROP TABLE it_exec\$\$);"; then
    report "$1-execute_on (setup error)" bad
    return
  fi
  n=$($B run --format csv -q -c "$decl SELECT count(*) AS n FROM db.it_exec;" 2>&1 | tail -1 || true)
  why=$($B run -q -c "$decl CALL execute_on('db', \$\$SELECT * FROM it_exec_none\$\$);" 2>&1 || true)
  if [ "$n" = 2 ] && echo "$why" | grep -q "execute_on db failed"; then
    report "$1-execute_on" ok
  else
    report "$1-execute_on (rows $n; $why)" bad
  fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE it_exec\$\$);" >/dev/null 2>&1
}

# INSERT INTO: columns by name with the table's defaults for the rest, a column
# list, and a batch with a NULL for a NOT NULL column landing none of its rows.
insrt() { # $1 label, $2 CREATE CONNECTION db ...
  local decl=$2 got
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_ins; CREATE TABLE it_ins (id INT NOT NULL, name VARCHAR(20), tag VARCHAR(10) DEFAULT 'd')\$\$);
INSERT INTO db.it_ins SELECT 'x' AS name, 1 AS id;
INSERT INTO db.it_ins (id, name) SELECT range + 10, 'r' FROM range(3);"; then
    report "$1-insert (setup error)" bad
    return
  fi
  if $B run -q -c "$decl INSERT INTO db.it_ins (id, name) SELECT CASE WHEN range = 1 THEN NULL ELSE range + 20 END, 'n' FROM range(3);" >/dev/null 2>&1; then
    report "$1-insert (a NULL id was taken)" bad
    return
  fi
  got=$($B run --format csv -q -c "$decl SELECT count(*) AS n, count(tag) AS t, max(id) AS hi FROM db.it_ins;" 2>&1 | tail -1 || true)
  if [ "$got" = "4,4,12" ]; then
    report "$1-insert" ok
  else
    report "$1-insert (got $got)" bad
  fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE it_ins\$\$);" >/dev/null 2>&1 || true
}

# DELETE FROM: conditions sent as SQL, an IN, NOT IN and correlated NOT EXISTS
# over a file staged into the database, the NOT IN rule for a NULL (nothing
# deleted, a warning), and no staging table left behind.
delrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 the table as the connection names it
  local decl=$2 t=$3 got bad=0 w
  printf 'id\n1\n2\n3\n' >"$out/del_keep.csv"
  printf 'id\n1\n\n' >"$out/del_null.csv"
  dset() {
    brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_del; CREATE TABLE it_del (id INT, region VARCHAR(5), amount DECIMAL(10,2))\$\$);
INSERT INTO db.$t SELECT range + 1 AS id, CASE WHEN (range + 1) % 3 = 0 THEN 'eu' ELSE 'us' END AS region, CAST((range + 1) * 1.5 AS DECIMAL(10,2)) AS amount FROM range(30);"
  }
  dcount() { $B run --format csv -q -c "$decl SELECT count(*) AS n FROM db.$t;" 2>&1 | tail -1 || true; }
  if ! dset; then report "$1-delete (setup error)" bad; return; fi
  $B run -q -c "$decl LET reg = 'eu'; DELETE FROM db.$t WHERE region = \$reg AND amount > 20;" >/dev/null 2>&1 || bad=1
  got=$(dcount); [ "$got" = 24 ] || { echo "  simple: $got"; bad=1; }
  $B run -q -c "$decl DELETE FROM db.$t d WHERE d.id IN (SELECT id FROM '$out/del_keep.csv');" >/dev/null 2>&1 || bad=1
  got=$(dcount); [ "$got" = 21 ] || { echo "  in: $got"; bad=1; }
  dset >/dev/null || bad=1
  $B run -q -c "$decl DELETE FROM db.$t WHERE id NOT IN (SELECT id FROM '$out/del_keep.csv');" >/dev/null 2>&1 || bad=1
  got=$(dcount); [ "$got" = 3 ] || { echo "  not in: $got"; bad=1; }
  dset >/dev/null || bad=1
  $B run -q -c "$decl DELETE FROM db.$t x WHERE region = 'us' AND NOT EXISTS (SELECT 1 FROM '$out/del_keep.csv' k WHERE k.id = x.id);" >/dev/null 2>&1 || bad=1
  got=$(dcount); [ "$got" = 12 ] || { echo "  not exists: $got"; bad=1; }
  w=$($B run -c "$decl DELETE FROM db.$t WHERE id NOT IN (SELECT id FROM '$out/del_null.csv');" 2>&1 || true)
  got=$(dcount); [ "$got" = 12 ] && echo "$w" | grep -q "returned 1 NULL" || { echo "  not in null: $got $w"; bad=1; }
  got=$($B run --format csv -q -c "$decl SELECT count(*) AS n FROM db.QUERY(\$\$SELECT table_name FROM information_schema.tables WHERE table_name LIKE '_basalt_stage_it_del%'\$\$);" 2>&1 | tail -1 || true)
  [ "$got" = 0 ] || { echo "  staging left: $got"; bad=1; }
  if [ $bad = 0 ]; then report "$1-delete" ok; else report "$1-delete" bad; fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE it_del\$\$);" >/dev/null 2>&1 || true
}

# UPDATE: SET sent as SQL with a LET bound, a FROM file staged and joined on its
# key with a condition on the table, an IN subquery, a FROM key on two rows
# refused with nothing changed, and no staging table left behind.
updrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 the table as the connection names it
  local decl=$2 t=$3 got bad=0 w
  printf 'id,v\n1,x\n2,y\n9,z\n' >"$out/upd_src.csv"
  printf 'id,v\n1,x\n1,y\n' >"$out/upd_dup.csv"
  printf 'id\n5\n6\n' >"$out/upd_in.csv"
  urows() { $B run --format csv -q -c "$decl SELECT id, grp, amt FROM db.$t ORDER BY id;" 2>&1 | tr '\n' ' ' || true; }
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_upd; CREATE TABLE it_upd (id INT, grp VARCHAR(5), amt INT)\$\$);
INSERT INTO db.$t SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp, range * 10 AS amt FROM range(6);"; then report "$1-update (setup error)" bad; return; fi
  $B run -q -c "$decl LET inc = 5; UPDATE db.$t SET amt = amt + \$inc WHERE grp = 'a';" >/dev/null 2>&1 || bad=1
  $B run -q -c "$decl UPDATE db.$t x SET amt = s.id * 100, grp = s.v FROM '$out/upd_src.csv' s WHERE x.id = s.id AND x.amt < 1000;" >/dev/null 2>&1 || bad=1
  $B run -q -c "$decl UPDATE db.$t SET amt = amt - 1 WHERE id IN (SELECT id FROM '$out/upd_in.csv');" >/dev/null 2>&1 || bad=1
  got=$(urows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,200 3,a,25 4,b,30 5,a,44 6,b,49 " ] || { echo "  rows: $got"; bad=1; }
  $B run -q -c "$decl UPDATE db.$t x SET amt = x.amt + s.id FROM '$out/upd_src.csv' s WHERE x.id = s.id AND CASE WHEN x.amt > 150 THEN 1 ELSE 0 END = 1 AND x.id NOT IN (SELECT id FROM '$out/upd_in.csv');" >/dev/null 2>&1 || bad=1
  got=$(urows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,202 3,a,25 4,b,30 5,a,44 6,b,49 " ] || { echo "  from+in: $got"; bad=1; }
  w=$($B run -c "$decl UPDATE db.$t x SET amt = 0 FROM '$out/upd_dup.csv' s WHERE x.id = s.id;" 2>&1 || true)
  echo "$w" | grep -q "holds 1 key on more than one row" || { echo "  dup: $w"; bad=1; }
  got=$(urows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,202 3,a,25 4,b,30 5,a,44 6,b,49 " ] || { echo "  after dup: $got"; bad=1; }
  got=$($B run --format csv -q -c "$decl SELECT count(*) AS n FROM db.QUERY(\$\$SELECT table_name FROM information_schema.tables WHERE table_name LIKE '_basalt_stage_it_upd%'\$\$);" 2>&1 | tail -1 || true)
  [ "$got" = 0 ] || { echo "  staging left: $got"; bad=1; }
  if [ $bad = 0 ]; then report "$1-update" ok; else report "$1-update" bad; fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE it_upd\$\$);" >/dev/null 2>&1 || true
}

# INSERT, UPDATE and DELETE on StarRocks or Doris, into a table keyed by its
# primary (StarRocks) or unique (Doris) key, the model their UPDATE and their
# DELETE with a subquery need: an INSERT by name with a default applied, a NULL
# into a NOT NULL column refused with nothing landed, SET with a LET, a FROM file
# and an IN subquery, NOT IN and NOT EXISTS deletes, a FROM key on two rows
# refused, and no staging table left behind.
embrt() { # $1 label, $2 CREATE CONNECTION db ... (starrocks or doris), $3 its array length function
  # A list longer than the Stream Load body reserved for it (an embedding) used to
  # fail with WriteFailed; every row must land with all its elements.
  local decl=$2
  awk 'BEGIN { print "id,k,v"; for (r = 1; r <= 50; r++) for (k = 0; k < 1536; k++) printf "%d,%d,%g\n", r, k, ((k * r) % 97) / 8 - 6 }' >"$out/emb_$1.csv"
  awk 'BEGIN { print "id,n,s"; for (r = 1; r <= 50; r++) { s = 0; for (k = 0; k < 1536; k++) s += ((k * r) % 97) / 8 - 6; printf "%d,1536,%d\n", r, s * 1000 } }' >"$out/emb_$1_expected.csv"
  $B run -q -c "$decl SELECT * FROM db.QUERY(\$\$DROP TABLE IF EXISTS it_emb\$\$);" >/dev/null 2>&1 || true
  $B run -q -c "$decl SELECT * FROM db.QUERY(\$\$CREATE TABLE it_emb (id INT, emb ARRAY<FLOAT>) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num' = '1')\$\$);" >/dev/null 2>&1 || true
  if brun run -c "$decl
LOAD INTO db.it_emb APPEND AS SELECT id, array_agg(CAST(v AS FLOAT) ORDER BY k) AS emb FROM '$out/emb_$1.csv' GROUP BY id;" &&
     brun run -c "$decl
LOAD INTO '$out/emb_$1_out.csv' AS SELECT * FROM db.QUERY(\$\$SELECT id, $3(emb) AS n, CAST(array_sum(emb) * 1000 AS BIGINT) AS s FROM it_emb ORDER BY id\$\$);"; then
    check "$1-embedding" "$out/emb_$1_out.csv" "$out/emb_$1_expected.csv"
  else
    report "$1-embedding (run error)" bad
  fi
}

olapdmlrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 the table's key and distribution clause
  local decl=$2 keyed=$3 got bad=0 w
  printf 'id,v\n1,x\n2,y\n9,z\n' >"$out/od_src.csv"
  printf 'id,v\n1,x\n1,y\n' >"$out/od_dup.csv"
  printf 'id\n1\n2\n3\n5\n6\n' >"$out/od_keep.csv"
  orows() { $B run --format csv -q -c "$decl SELECT id, grp, amt FROM db.it_odml ORDER BY id;" 2>&1 | tr '\n' ' ' || true; }
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_odml\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_odml (id INT NOT NULL, grp VARCHAR(5) NOT NULL, amt INT DEFAULT '7') $keyed\$\$);
INSERT INTO db.it_odml SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp, range * 10 AS amt FROM range(5);
INSERT INTO db.it_odml (grp, id) SELECT 'b', 6;"; then report "$1-dml (setup error)" bad; return; fi
  got=$(orows)
  [ "$got" = "id,grp,amt 1,a,0 2,b,10 3,a,20 4,b,30 5,a,40 6,b,7 " ] || { echo "  insert: $got"; bad=1; }
  w=$($B run -c "$decl INSERT INTO db.it_odml SELECT 99 AS id, NULL AS grp, 1 AS amt;" 2>&1 || true)
  echo "$w" | grep -q "error" || { echo "  null insert accepted: $w"; bad=1; }
  $B run -q -c "$decl LET inc = 5; UPDATE db.it_odml SET amt = amt + \$inc WHERE grp = 'a';" >/dev/null 2>&1 || bad=1
  $B run -q -c "$decl UPDATE db.it_odml x SET amt = s.id * 100, grp = s.v FROM '$out/od_src.csv' s WHERE x.id = s.id AND x.amt < 1000;" >/dev/null 2>&1 || bad=1
  $B run -q -c "$decl UPDATE db.it_odml SET amt = amt - 1 WHERE id IN (SELECT id FROM '$out/od_keep.csv' WHERE id > 4);" >/dev/null 2>&1 || bad=1
  got=$(orows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,200 3,a,25 4,b,30 5,a,44 6,b,6 " ] || { echo "  update: $got"; bad=1; }
  $B run -q -c "$decl UPDATE db.it_odml x SET amt = x.amt + s.id FROM '$out/od_src.csv' s WHERE x.id = s.id AND x.amt > 150 AND x.id NOT IN (SELECT id FROM '$out/od_keep.csv' WHERE id > 4);" >/dev/null 2>&1 || bad=1
  got=$(orows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,202 3,a,25 4,b,30 5,a,44 6,b,6 " ] || { echo "  from+in: $got"; bad=1; }
  w=$($B run -c "$decl UPDATE db.it_odml x SET amt = 0 FROM '$out/od_dup.csv' s WHERE x.id = s.id;" 2>&1 || true)
  echo "$w" | grep -q "holds 1 key on more than one row" || { echo "  dup: $w"; bad=1; }
  $B run -q -c "$decl DELETE FROM db.it_odml WHERE id NOT IN (SELECT id FROM '$out/od_keep.csv');" >/dev/null 2>&1 || bad=1
  $B run -q -c "$decl DELETE FROM db.it_odml x WHERE x.amt < 30 AND NOT EXISTS (SELECT 1 FROM '$out/od_src.csv' k WHERE k.id = x.id);" >/dev/null 2>&1 || bad=1
  got=$(orows)
  [ "$got" = "id,grp,amt 1,x,100 2,y,202 5,a,44 " ] || { echo "  delete: $got"; bad=1; }
  got=$($B run --format csv -q -c "$decl SELECT count(*) AS n FROM db.QUERY(\$\$SELECT table_name FROM information_schema.tables WHERE table_name LIKE '_basalt_stage%'\$\$);" 2>&1 | tail -1 || true)
  [ "$got" = 0 ] || { echo "  staging left: $got"; bad=1; }
  if [ $bad = 0 ]; then report "$1-dml" ok; else report "$1-dml" bad; fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_odml\$\$);" >/dev/null 2>&1 || true
}

runs mysql     && updrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"     it.it_upd
runs postgres  && updrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"     public.it_upd
runs sqlserver && updrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" dbo.it_upd

runs mysql     && delrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"     it.it_del
runs postgres  && delrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"     public.it_del
runs sqlserver && delrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" dbo.it_del

runs mysql     && insrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
runs postgres  && insrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"
runs sqlserver && insrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);"

runs mysql     && execrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
runs postgres  && execrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"
runs sqlserver && execrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);"

runs mysql     && topnrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"         db.it_topn
runs postgres  && topnrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"         db.it_topn
runs sqlserver && topnrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);"    db.it_topn

# A `$param` / LET in a WHERE descends as its value. It used to reach the source
# as a column of that name — `[since]` — and fail there (serial) or silently not
# descend (split). The SQL sent must carry the values and no such column.
paramrt() { # $1 label, $2 CREATE CONNECTION db ...
  if $B run --format csv --log-level debug -c "$2 PARAM lo INT DEFAULT 5; LET hi = 7;
SELECT id FROM db.it_topn WHERE id >= \$lo AND id <= \$hi ORDER BY id;" >"$out/param_$1.csv" 2>"$out/param_$1.log" &&
     [ "$(tr '\n' ' ' <"$out/param_$1.csv")" = "id 5 6 7 " ] &&
     grep "sql read" "$out/param_$1.log" | grep -q ">= 5" &&
     ! grep "sql read" "$out/param_$1.log" | grep -qE '[]"`](lo|hi)[]"`]'; then
    report "$1-param-pushdown" ok
  else
    report "$1-param-pushdown" bad; cat "$out/param_$1.csv"; grep "sql read" "$out/param_$1.log" | head -3
  fi
}

# Text comparisons against collations that disagree with basalt's byte order:
# case-insensitive, space-padding, `[` as a LIKE class, character-counting
# length(). Every query must answer what the engine alone answers from a parquet
# copy of the same rows — pushed down as far as that stays true, and no further.
collrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 LOAD target
  local decl=$2 pq="$out/coll_$1.parquet"
  printf 'n,code\n1,a\n2,B\n3,b\n4,000123\n5,000123   \n6,Z\n7,x[1]\n8,\n9,a\303\251\n10,  \n' >"$out/coll.csv"
  if ! brun run -c "$decl
LOAD INTO $3 REPLACE AS SELECT CAST(n AS INT) AS n, CAST(code AS STRING) AS code FROM '$out/coll.csv';" ||
     ! brun run -c "$decl
LOAD INTO '$pq' AS SELECT n, code FROM db.it_coll;"; then
    report "$1-collation (setup error)" bad
    return
  fi
  local bad=0 q
  for q in "code >= 'B'" "code > '000123'" "code < 'b'" "code <> 'b'" "NOT (code = 'b')" "code = 'b'" \
           "contains(code, '[1]')" "code IS NOT EMPTY" "length(code) = 2" "code >= 'B' AND n > 1"; do
    $B run --format csv -q -c "$decl SELECT n FROM db.it_coll WHERE $q ORDER BY n;" >"$out/coll_got.csv" 2>&1
    $B run --format csv -q -c "SELECT n FROM '$pq' WHERE $q ORDER BY n;" >"$out/coll_want.csv" 2>&1
    if ! cmp -s "$out/coll_got.csv" "$out/coll_want.csv"; then
      bad=1; echo "  $1: WHERE $q"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true
    fi
  done
  # descended whole: an aggregate and a top-N take the source's rows as they are
  $B run --format csv -q -c "$decl SELECT count(*) AS c FROM db.it_coll WHERE code = 'b';" >"$out/coll_got.csv" 2>&1
  $B run --format csv -q -c "SELECT count(*) AS c FROM '$pq' WHERE code = 'b';" >"$out/coll_want.csv" 2>&1
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: count where code = 'b'"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  $B run --format csv -q -c "$decl SELECT n FROM db.it_coll WHERE code >= 'B' ORDER BY n DESC LIMIT 2;" >"$out/coll_got.csv" 2>&1
  $B run --format csv -q -c "SELECT n FROM '$pq' WHERE code >= 'B' ORDER BY n DESC LIMIT 2;" >"$out/coll_want.csv" 2>&1
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: top-N over code >= 'B'"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  $B run --format csv -q -c "$decl SELECT code, count(*) AS c FROM db.it_coll GROUP BY code ORDER BY code;" >"$out/coll_got.csv" 2>&1
  $B run --format csv -q -c "SELECT code, count(*) AS c FROM '$pq' GROUP BY code ORDER BY code;" >"$out/coll_want.csv" 2>&1
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: group by code"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  $B run --format csv -q -c "$decl SELECT count(DISTINCT code) AS d FROM db.it_coll;" >"$out/coll_got.csv" 2>&1
  $B run --format csv -q -c "SELECT count(DISTINCT code) AS d FROM '$pq';" >"$out/coll_want.csv" 2>&1
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: count(DISTINCT code)"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  # a text group key and COUNT(DISTINCT text) descend everywhere: as they are where
  # the collation compares bytes, else grouped by the bytes
  $B run --format csv --log-level debug -c "$decl SELECT code, count(*) AS c FROM db.it_coll GROUP BY code;" >"$out/coll_log.txt" 2>&1 || true
  grep "sql read" "$out/coll_log.txt" | grep -q "GROUP BY" || { bad=1; echo "  $1: the text group key did not descend"; }
  $B run --format csv --log-level debug -c "$decl SELECT count(DISTINCT code) AS d FROM db.it_coll;" >"$out/coll_log.txt" 2>&1 || true
  grep "sql read" "$out/coll_log.txt" | grep -qi "COUNT[_A-Z]*(DISTINCT" || { bad=1; echo "  $1: COUNT(DISTINCT code) did not descend"; }
  # SELECT * EXCEPT behind a WHERE that stays in the engine (arithmetic) still
  # leaves the excepted column on the server
  $B run --format csv --log-level debug -c "$decl SELECT * EXCEPT (code) FROM db.it_coll WHERE n * 2 > 10 ORDER BY n;" >"$out/coll_got.csv" 2>"$out/coll_log.txt" || true
  $B run --format csv -q -c "SELECT * EXCEPT (code) FROM '$pq' WHERE n * 2 > 10 ORDER BY n;" >"$out/coll_want.csv" 2>&1 || true
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: SELECT * EXCEPT (code) ... WHERE n * 2 > 10"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  grep "sql read" "$out/coll_log.txt" | grep -v "1 = 0" >"$out/coll_reads.txt" || true
  if ! grep -q "it_coll" "$out/coll_reads.txt" || grep -qiE 'SELECT \*|code' "$out/coll_reads.txt"; then
    bad=1; echo "  $1: SELECT * EXCEPT (code) behind a WHERE still asked for code"; head -1 "$out/coll_reads.txt"
  fi
  # an exact condition on the excepted column is the source's alone, so the column
  # itself is not asked for to evaluate it again
  $B run --format csv --log-level debug -c "$decl SELECT * EXCEPT (code) FROM db.it_coll WHERE n > 1 AND code IS NOT NULL ORDER BY n;" >"$out/coll_got.csv" 2>"$out/coll_log.txt" || true
  $B run --format csv -q -c "SELECT * EXCEPT (code) FROM '$pq' WHERE n > 1 AND code IS NOT NULL ORDER BY n;" >"$out/coll_want.csv" 2>&1 || true
  cmp -s "$out/coll_got.csv" "$out/coll_want.csv" || { bad=1; echo "  $1: SELECT * EXCEPT (code) ... WHERE code IS NOT NULL"; diff "$out/coll_want.csv" "$out/coll_got.csv" | head -4 || true; }
  grep "sql read" "$out/coll_log.txt" | grep -v "1 = 0" >"$out/coll_reads.txt" || true
  if ! sed 's/ FROM .*//' "$out/coll_reads.txt" | grep -q "SELECT" || sed 's/ FROM .*//' "$out/coll_reads.txt" | grep -qiE '\*|code' || ! grep -qi "code.* IS NOT NULL" "$out/coll_reads.txt"; then
    bad=1; echo "  $1: an exact condition on the excepted code still fetched it"; head -1 "$out/coll_reads.txt"
  fi
  # where the catalog proves byte order, the text range reaches the source
  if [ -n "${4:-}" ]; then
    $B run --format csv --log-level debug -c "$decl SELECT n FROM db.it_coll WHERE code >= 'B';" >"$out/coll_log.txt" 2>&1 || true
    grep "sql read" "$out/coll_log.txt" | grep -q ">= 'B'" || { bad=1; echo "  $1: the text range did not descend"; }
  fi
  if [ $bad = 0 ]; then report "$1-collation" ok; else report "$1-collation" bad; fi
}

# trim() strips space, tab, CR and LF from both ends; a database's own TRIM strips
# spaces alone (SQL Server's, under a folding collation, an ideographic space too),
# so sent as TRIM(x) `trim(x) = 'a'` lost 'a<TAB>' and '<LF>a'. Every query must
# answer what the engine alone answers from a parquet copy, its trim sent in the
# dialect's exact form ($4), as must a join on a trimmed key. On SQL Server a
# varchar and a binary char(n) column are asked too.
trimrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 LOAD target, $4 the form the WHERE holds
  local decl=$2 pq="$out/trim_$1.parquet" keys="$out/trim_keys.csv" bad=0 q c got want cols=code
  printf 'k\na\nb\na b\n' >"$keys"
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_trim\$\$);
LOAD INTO $3 REPLACE AS SELECT CAST(n AS INT) AS n, CAST(code AS STRING) AS code FROM (VALUES (1, concat('a', chr(9))), (2, 'a  '), (3, '  a'), (4, concat(chr(10), 'a')), (5, 'b'), (6, concat('a ', chr(11))), (7, concat(chr(13), chr(10), ' a ', chr(9), chr(13), chr(10))), (8, NULL), (9, concat('a', chr(12))), (10, ''), (11, concat('a ', chr(10), 'b')), (12, concat('a', chr(12288))), (13, concat(chr(12288), 'a')), (14, 'a b'), (15, concat(' ', chr(9), ' '))) AS v(n, code);"; then
    report "$1-trim (setup error)" bad
    return
  fi
  if [ "$1" = sqlserver ]; then
    cols="code v b"
    brun run -c "$decl CALL execute_on('db', \$\$ALTER TABLE it_trim ADD v VARCHAR(30), b CHAR(12) COLLATE Latin1_General_BIN\$\$);
CALL execute_on('db', \$\$UPDATE it_trim SET v = code, b = code\$\$);" || { report "$1-trim (setup error)" bad; return; }
  fi
  brun run -c "$decl LOAD INTO '$pq' AS SELECT * FROM db.it_trim;" || { report "$1-trim (setup error)" bad; return; }
  for c in $cols; do
    for q in "trim($c) = 'a'" "trim($c) IN ('a', 'b')" "trim($c) IS EMPTY" "upper(trim($c)) = 'A'" "trim($c) = $c" "NOT (trim($c) <> 'a b')"; do
      $B run --format csv --log-level debug -c "$decl SELECT n FROM db.it_trim WHERE $q ORDER BY n;" >"$out/trim_got.csv" 2>"$out/trim_log.txt" || true
      $B run --format csv -q -c "SELECT n FROM '$pq' WHERE $q ORDER BY n;" >"$out/trim_want.csv" 2>&1 || true
      if ! cmp -s "$out/trim_got.csv" "$out/trim_want.csv"; then
        bad=1; echo "  $1: WHERE $q"; diff "$out/trim_want.csv" "$out/trim_got.csv" | head -4 || true
      elif ! grep "sql read" "$out/trim_log.txt" | grep -v "1 = 0" | grep -qF "$4"; then
        bad=1; echo "  $1: WHERE $q did not reach the source as $4"; grep "sql read" "$out/trim_log.txt" | grep -v "1 = 0" | head -1 | cut -c1-240 || true
      fi
    done
    q="SELECT k.k, t.n FROM '$keys' k JOIN @T t ON trim(t.$c) = k.k ORDER BY t.n"
    got=${q//@T/db.it_trim}; want=${q//@T/\'$pq\'}
    $B run --format csv -q -c "$decl $got;" >"$out/trim_got.csv" 2>&1 || true
    $B run --format csv -q -c "$want;" >"$out/trim_want.csv" 2>&1 || true
    cmp -s "$out/trim_got.csv" "$out/trim_want.csv" || { bad=1; echo "  $1: JOIN ON trim(t.$c) = k.k"; diff "$out/trim_want.csv" "$out/trim_got.csv" | head -4 || true; }
  done
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_trim\$\$);" >/dev/null 2>&1 || true
  if [ $bad = 0 ]; then report "$1-trim" ok; else report "$1-trim" bad; fi
}

# ILIKE folds case as lower() does, one character to one; it descends only where the
# column's collation folds every letter of its pattern so, as a filter the engine
# applies again. Every query must answer what the engine alone answers from a
# parquet copy; each `col|pattern|form` line of $5 must reach the source holding
# `form`, or with `-` not reach it at all; NOT ILIKE and random() never reach it.
ilikert() { # $1 label, $2 CREATE CONNECTION db ..., $3 statement adding column b ('' for none), $4 its UPDATE, $5 col|pattern|form lines
  local decl=$2 pq="$out/ilike_$1.parquet" bad=0 q c cols=code col pat form reads
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_ilike\$\$);
LOAD INTO db.it_ilike REPLACE AS SELECT CAST(n AS INT) AS n, CAST(code AS STRING) AS code FROM (VALUES (1, 'ÁRVORE'), (2, 'árvore'), (3, 'Arvore'), (4, 'arvore'), (5, 'ΟΔΟΣ'), (6, 'οδοσ'), (7, 'ЖУК'), (8, 'İstanbul'), (9, 'istanbul'), (10, 'Straße'), (11, 'ABC'), (12, 'abc'), (13, 'xAbCx'), (14, NULL), (15, 'Œuvre'), (16, 'œuvre'), (17, 'ISTANBUL')) AS v(n, code);"; then
    report "$1-ilike (setup error)" bad
    return
  fi
  if [ -n "$3" ]; then
    cols="code b"
    brun run -c "$decl CALL execute_on('db', \$\$$3\$\$);
CALL execute_on('db', \$\$$4\$\$);" || { report "$1-ilike (setup error)" bad; return; }
  fi
  brun run -c "$decl LOAD INTO '$pq' AS SELECT * FROM db.it_ilike;" || { report "$1-ilike (setup error)" bad; return; }
  for c in $cols; do
    for q in "$c ILIKE 'ab%'" "$c ILIKE '%B%'" "$c ILIKE 'á%'" "$c ILIKE '%δοσ'" "$c ILIKE 'ж%'" "$c ILIKE 'œ%'" "$c ILIKE 'i%'" "$c ILIKE 'a_c'" "$c NOT ILIKE 'a%'" "$c ILIKE 'ab%' AND random() < 2"; do
      $B run --format csv -q -c "$decl SELECT n FROM db.it_ilike WHERE $q ORDER BY n;" >"$out/ilike_got.csv" 2>&1 || true
      $B run --format csv -q -c "SELECT n FROM '$pq' WHERE $q ORDER BY n;" >"$out/ilike_want.csv" 2>&1 || true
      if ! cmp -s "$out/ilike_got.csv" "$out/ilike_want.csv"; then
        bad=1; echo "  $1: WHERE $q"; diff "$out/ilike_want.csv" "$out/ilike_got.csv" | head -4 || true
      fi
    done
  done
  while IFS='|' read -r col pat form; do
    [ -n "$col" ] || continue
    $B run --format csv --log-level debug -c "$decl SELECT n FROM db.it_ilike WHERE $col ILIKE '$pat';" >/dev/null 2>"$out/ilike_log.txt" || true
    reads=$(grep "sql read" "$out/ilike_log.txt" | grep -v "1 = 0" || true)
    if [ "$form" = - ]; then
      if printf '%s\n' "$reads" | grep -qF "'$pat'"; then bad=1; echo "  $1: $col ILIKE '$pat' reached the source"; printf '%s\n' "$reads" | head -1 | cut -c1-240; fi
    elif ! printf '%s\n' "$reads" | grep -qF "$form"; then
      bad=1; echo "  $1: $col ILIKE '$pat' did not reach the source as $form"; printf '%s\n' "$reads" | head -1 | cut -c1-240
    fi
  done <<<"$5"
  $B run --format csv --log-level debug -c "$decl SELECT n FROM db.it_ilike WHERE code NOT ILIKE 'ab%' AND random() < 2 AND n > 0;" >/dev/null 2>"$out/ilike_log.txt" || true
  reads=$(grep "sql read" "$out/ilike_log.txt" | grep -v "1 = 0" || true)
  if printf '%s\n' "$reads" | grep -qiE "'ab%'|random"; then
    bad=1; echo "  $1: NOT ILIKE or random() reached the source"; printf '%s\n' "$reads" | head -1 | cut -c1-240
  elif ! printf '%s\n' "$reads" | grep -qE '> 0'; then
    bad=1; echo "  $1: n > 0 beside NOT ILIKE and random() did not reach the source"; printf '%s\n' "$reads" | head -1 | cut -c1-240
  fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_ilike\$\$);" >/dev/null 2>&1 || true
  if [ $bad = 0 ]; then report "$1-ilike" ok; else report "$1-ilike" bad; fi
}

# The pushdown contract: each query asks the source for no more rows than its
# pushdown allows (`max`, against 3000 in the table), answers what the engine alone
# answers from a parquet copy, never sends the columns `never` matches, and opens no
# source it then leaves unread (EXPLAIN ANALYZE). The rows read are what regressed
# unseen before: a text GROUP BY read every row from 0.14.0 on (one row a group
# up to 0.13), COUNT(1) was never pushed, and a split load opened the whole table
# serially before reading it in key ranges.
pushrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 LOAD target
  local decl=$2 pq="$out/push_$1.parquet" keys="$out/push_keys.csv" bad=0
  awk 'BEGIN { print "id,grp,qty,d,note"; split("a|A|b|b ", g, "|");
    for (i = 1; i <= 3000; i++) printf "%d,\"%s\",%d.%02d,2024-%02d-%02d,note %d\n", i, g[i % 4 + 1], i % 50, i % 100, i % 12 + 1, i % 28 + 1, i }' >"$out/push.csv"
  printf 'k\n1\n5\n7\n' >"$keys"
  if ! brun run -c "$decl
LOAD INTO $3 REPLACE AS SELECT CAST(id AS INT) AS id, CAST(grp AS STRING) AS grp, CAST(qty AS DECIMAL(10,2)) AS qty, CAST(d AS DATE) AS d, CAST(note AS STRING) AS note FROM '$out/push.csv';" ||
     ! brun run -c "$decl
LOAD INTO '$pq' AS SELECT id, grp, qty, d, note FROM $3;"; then
    report "$1-pushdown-contract (setup error)" bad
    return
  fi
  local name max mode cmp never q got want read
  while IFS='|' read -r name max mode cmp never q; do
    got=${q//@T/$3}; got=${got//@K/$keys}
    want=${q//@T/\'$pq\'}; want=${want//@K/$keys}
    if ! $B run --log-level debug -c "$decl LOAD INTO '$out/push_got.csv' $mode AS $got;" >"$out/push_log.txt" 2>&1 ||
       ! $B run -q -c "LOAD INTO '$out/push_want.csv' AS $want;" >/dev/null 2>&1; then
      bad=1; echo "  $1 $name: failed"; tail -2 "$out/push_log.txt"; continue
    fi
    read=$(grep -oE '(Read|Loaded) [0-9,]+ row' "$out/push_log.txt" | head -1 | grep -oE '[0-9,]+' | tr -d ,)
    if [ -z "$read" ] || [ "$read" -gt "$max" ]; then
      bad=1; echo "  $1 $name: read ${read:-?} rows, at most $max"; grep "sql read" "$out/push_log.txt" | grep -v "1 = 0" | head -2 | cut -c1-240
    fi
    if [ "$cmp" = count ]; then
      [ "$(wc -l <"$out/push_got.csv")" = "$(wc -l <"$out/push_want.csv")" ] || { bad=1; echo "  $1 $name: row count differs"; }
    elif ! cmp -s <(head -1 "$out/push_got.csv"; tail -n +2 "$out/push_got.csv" | sort) <(head -1 "$out/push_want.csv"; tail -n +2 "$out/push_want.csv" | sort); then
      bad=1; echo "  $1 $name: answer differs"; diff "$out/push_want.csv" "$out/push_got.csv" | head -4 || true
    fi
    if [ -n "$never" ] && grep "sql read" "$out/push_log.txt" | grep -v "1 = 0" | grep -qiE "$never"; then
      bad=1; echo "  $1 $name: the source was asked for $never"
    fi
    $B run -c "$decl EXPLAIN ANALYZE LOAD INTO '$out/push_x.csv' $mode AS $got;" >"$out/push_x.txt" 2>&1 || true
    if grep -q "opened and not read" "$out/push_x.txt"; then
      bad=1; echo "  $1 $name: a source was opened and not read"
    fi
  done <<'CONTRACT'
count_star|1||||SELECT count(*) AS n FROM @T
count_one|1||||SELECT count(1) AS n FROM @T
count_where|1||||SELECT count(*) AS n FROM @T WHERE id <= 100
sum_max|1||||SELECT sum(qty) AS s, max(d) AS m FROM @T
group_text|4||||SELECT grp, count(*) AS n FROM @T GROUP BY grp
group_text_where|4||||SELECT grp, sum(qty) AS s FROM @T WHERE d >= '2024-06-01' GROUP BY grp
count_distinct_text|1||||SELECT count(DISTINCT grp) AS n FROM @T
filter_int|9||||SELECT * FROM @T WHERE id < 10
filter_text|500||||SELECT id FROM @T WHERE d >= '2024-11-01' AND grp = 'b'
limit|5||count||SELECT * FROM @T LIMIT 5
topn|3||||SELECT id, qty FROM @T ORDER BY qty DESC, id LIMIT 3
except|9|||note|SELECT * EXCEPT (note) FROM @T WHERE id < 10
cte|1||||WITH x AS (SELECT * FROM @T WHERE id < 100) SELECT count(*) AS n FROM x
split_map|99|SPLIT BY (id)|||SELECT id, qty FROM @T WHERE id < 100
split_count|1|SPLIT BY (id)|||SELECT count(1) AS n FROM @T
split_group_text|4|SPLIT BY (id)|||SELECT grp, count(*) AS n FROM @T GROUP BY grp
split_agg_engine|3000|SPLIT BY (id)|||SELECT id % 7 AS k, count(*) AS n FROM @T GROUP BY id % 7
split_join|6|SPLIT BY (id)|||SELECT t.id, t.qty FROM @T t JOIN '@K' k ON t.id = k.k
CONTRACT
  if [ $bad = 0 ]; then report "$1-pushdown-contract" ok; else report "$1-pushdown-contract" bad; fi
}

# An UPSERT matches rows by the target's own keys, not by the keys it names: into a
# table without one on exactly them MySQL, StarRocks and Doris added every row
# again (503 rows for 375 keys) and PostgreSQL failed in its own words. It must be
# refused before a row is written, saying so, and merge by the key once the table
# has it (StarRocks and Doris: a PRIMARY or UNIQUE KEY table, as an UPSERT creates
# it); on MySQL another unique key the load writes is refused too, as it would
# match rows as well.
changesrt() { # $1 starrocks|doris, $2 CREATE CONNECTION db ... (load_size tiny)
  # A change load lands whole or not at all: loaded straight into the target, each
  # transaction committed as it filled, so a load failing midway left rows past the
  # ones that never landed, and the next run's $since skipped those.
  local decl=$2 bad=0 got
  local apply="LOAD INTO db.it_chg UPSERT ON (id) USING changes (sequence_by = lsn, delete_when = op = 'd', position = lsn) AS SELECT * FROM '$out/chg.csv' WHERE lsn > coalesce(\$since, 0);"
  docker compose -f tests/integration/compose.yaml exec -T "$1" mysql -h127.0.0.1 -P9030 -uroot it -e "DROP TABLE IF EXISTS it_chg" >/dev/null 2>&1
  printf 'id,v,lsn,op\n1,a,1,i\n2,b,2,i\n3,c,3,i\n' >"$out/chg.csv"
  brun run -c "$decl $apply" || bad=1
  printf 'id,v,lsn,op\n1,a,1,i\n2,b,2,i\n3,c,3,i\n2,b2,4,u\n3,c,5,d\n9,z,6,i\n' >"$out/chg.csv"
  brun run -j 4 -c "$decl $apply" || bad=1
  got=$($B run -q --format csv -c "$decl SELECT id, v, lsn, _deleted FROM db.it_chg ORDER BY id;" | tr '\n' ' ')
  [ "$got" = "id,v,lsn,_deleted 1,a,1,0 2,b2,4,0 3,c,5,1 9,z,6,0 " ] || { bad=1; echo "  $1: after two change loads got $got"; }
  python3 -c "
import sys
with open(sys.argv[1], 'w') as f:
    f.write('id,v,lsn,op\n')
    for i in range(200000): f.write(f'{100 + i},v{i},{7 + i},i\n')
    f.write('300000,\\\\N,300000,i\n')
" "$out/chg.csv"
  if $B run -q -j 4 -c "$decl $apply" >"$out/chg.log" 2>&1; then
    bad=1; echo "  $1: a change load with a refused value did not fail"
  fi
  got=$($B run -q --format csv -c "$decl SELECT count(*) AS n FROM db.it_chg;" | tail -1)
  [ "$got" = 4 ] || { bad=1; echo "  $1: the failed change load left $got rows, want the 4 before it"; head -2 "$out/chg.log"; }
  got=$($B run -q --format csv -c "$decl SELECT count(*) AS n FROM db.QUERY(\$\$SELECT table_name FROM information_schema.tables WHERE table_schema = 'it' AND table_name LIKE '_basalt_stage%'\$\$);" | tail -1)
  [ "$got" = 0 ] || { bad=1; echo "  $1: $got staging tables left"; }
  if [ $bad = 0 ]; then report "$1-changes-atomic" ok; else report "$1-changes-atomic" bad; fi
}

upsertkeyrt() { # $1 mysql|postgres|starrocks|doris, $2 CREATE CONNECTION db ...
  local decl=$2 bad=0 got
  ddl() {
    case $1 in
      mysql) docker compose -f tests/integration/compose.yaml exec -T mysql mysql -uroot -pit it -e "$2" >/dev/null 2>&1 ;;
      postgres) docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -c "$2" >/dev/null 2>&1 ;;
      *) docker compose -f tests/integration/compose.yaml exec -T "$1" mysql -h127.0.0.1 -P9030 -uroot it -e "$2" >/dev/null 2>&1 ;;
    esac
  }
  ddl "$1" "DROP TABLE IF EXISTS it_upkey"
  brun run -c "$decl LOAD INTO db.it_upkey REPLACE AS SELECT CAST(range AS INT) AS k, CAST(range AS INT) AS id, 'a' AS v FROM RANGE(10);" || bad=1
  if $B run -q -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT CAST(5 + range AS INT) AS k, CAST(100 + range AS INT) AS id, 'b' AS v FROM RANGE(10);" >"$out/upkey.log" 2>&1 ||
     ! grep -q "on exactly (k)" "$out/upkey.log"; then
    bad=1; echo "  $1: an upsert into a table not keyed on (k) was not refused"; head -2 "$out/upkey.log"
  fi
  brun run -c "LOAD INTO '$out/upkey.csv' AS SELECT CAST(5 + range AS INT) AS k, CAST(100 + range AS INT) AS id, 'b' AS v FROM RANGE(200000);" || bad=1
  if $B run -q -j 4 -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT * FROM '$out/upkey.csv';" >"$out/upkey.log" 2>&1 ||
     ! grep -q "on exactly (k)" "$out/upkey.log"; then
    bad=1; echo "  $1: an upsert on lanes into a table not keyed on (k) was not refused"; head -2 "$out/upkey.log"
  fi
  got=$($B run -q --format csv -c "$decl SELECT count(*) AS n FROM db.it_upkey;" | tail -1)
  [ "$got" = 10 ] || { bad=1; echo "  $1: the refused upsert left $got rows, want 10"; }
  case $1 in
    mysql|postgres) ddl "$1" "ALTER TABLE it_upkey ADD PRIMARY KEY (k)" ;;
    *) ddl "$1" "DROP TABLE it_upkey"
       brun run -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT CAST(range AS INT) AS k, CAST(range AS INT) AS id, 'a' AS v FROM RANGE(10);" || bad=1 ;;
  esac
  brun run -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT CAST(5 + range AS INT) AS k, CAST(100 + range AS INT) AS id, 'b' AS v FROM RANGE(10);" || bad=1
  got=$($B run -q --format csv -c "$decl SELECT count(*) AS n, count(DISTINCT k) AS d, sum(CASE WHEN v = 'b' THEN 1 ELSE 0 END) AS b FROM db.it_upkey;" | tail -1)
  [ "$got" = "15,15,10" ] || { bad=1; echo "  $1: after the upsert got $got, want 15,15,10"; }
  if [ "$1" = mysql ]; then
    ddl "$1" "ALTER TABLE it_upkey ADD UNIQUE KEY uq_id (id)"
    if $B run -q -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT CAST(1 AS INT) AS k, CAST(101 AS INT) AS id, 'c' AS v;" >"$out/upkey.log" 2>&1 ||
       ! grep -q "unique key (id), which this load writes" "$out/upkey.log"; then
      bad=1; echo "  $1: another unique key the load writes was not refused"; head -2 "$out/upkey.log"
    fi
    brun run -c "$decl LOAD INTO db.it_upkey UPSERT ON (k) AS SELECT CAST(1 AS INT) AS k, 'd' AS v;" || { bad=1; echo "  $1: an upsert leaving the other key's column out was refused"; }
  fi
  if [ $bad = 0 ]; then report "$1-upsert-key" ok; else report "$1-upsert-key" bad; fi
}

# A boolean column used as a condition on its own (`WHERE b`, `NOT b`, inside AND
# and OR): every dialect must take it as its SQL spells a condition — T-SQL has no
# boolean values, so a bare `[b]` there is refused ("an expression of non-boolean
# type") and the query failed. Each answer must match the engine's alone over a
# parquet copy, and each condition must reach the source rather than stay above.
# Where a boolean reads back as an integer (`lossy`: the MySQL family's TINYINT),
# the column is made one with CAST, and only the answer is held.
boolrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 LOAD target, $4 "lossy" or empty
  local decl=$2 pq="$out/bool_$1.parquet"
  printf 'n,b\n1,true\n2,false\n3,\n4,true\n5,false\n' >"$out/bool.csv"
  if ! brun run -c "$decl
LOAD INTO $3 REPLACE AS SELECT CAST(n AS INT) AS n, CAST(b AS BOOL) AS b FROM '$out/bool.csv';" ||
     ! brun run -c "$decl
LOAD INTO '$pq' AS SELECT n, b FROM db.it_bool;"; then
    report "$1-bool-predicate (setup error)" bad
    return
  fi
  local bad=0 q col=b
  [ "${4:-}" = lossy ] && col="CAST(b AS BOOL)"
  for q in "b" "NOT b" "b AND n > 1" "NOT b OR n = 3" "b = true" "b <> false" "b IS NULL" "NOT (b AND n > 2)"; do
    q=${q//b/$col}
    $B run --format csv --log-level debug -c "$decl SELECT n FROM db.it_bool WHERE $q ORDER BY n;" >"$out/bool_got.csv" 2>"$out/bool_log.txt" || true
    $B run --format csv -q -c "SELECT n FROM '$pq' WHERE $q ORDER BY n;" >"$out/bool_want.csv" 2>&1 || true
    if ! cmp -s "$out/bool_got.csv" "$out/bool_want.csv"; then
      bad=1; echo "  $1: WHERE $q"; diff "$out/bool_want.csv" "$out/bool_got.csv" | head -4 || true; grep -i error "$out/bool_log.txt" | head -2 || true
    elif [ "${4:-}" != lossy ] && ! grep "sql read" "$out/bool_log.txt" | grep -qE 'WHERE.*(\[b\]|"b"|`b`)'; then
      bad=1; echo "  $1: WHERE $q did not reach the source"; grep "sql read" "$out/bool_log.txt" | head -1 || true
    fi
  done
  [ $bad = 0 ] && report "$1-bool-predicate" ok || report "$1-bool-predicate" bad
}

runs mysql     && collrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"      db.it_coll
runs mysql     && trimrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"      db.it_trim "REGEXP_REPLACE("
runs mysql     && ilikert mysql    "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);" \
  'ALTER TABLE it_ilike ADD b VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin' 'UPDATE it_ilike SET b = code' \
  "code|ab%|LIKE 'ab%'
code|á%|LIKE 'á%'
b|ab%|LOWER(\`b\`) LIKE LOWER('ab%')
b|ж%|LOWER(\`b\`) LIKE LOWER('ж%')"
runs mysql     && pushrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"      db.it_push
runs mysql     && upsertkeyrt mysql "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
runs mysql     && boolrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"      db.it_bool lossy

# Four-byte UTF-8 (an emoji) survives a write and a read: the session speaks
# utf8mb4, which a utf8mb3 connection would turn into '?'.
if runs mysql; then
  decl="CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
  printf 'n,s\n1,caf\303\251 \360\237\230\200\n' >"$out/utf8mb4.csv"
  if brun run -c "$decl
LOAD INTO db.it_utf8mb4 REPLACE AS SELECT CAST(n AS INT) AS n, CAST(s AS STRING) AS s FROM '$out/utf8mb4.csv';" &&
     $B run --format csv -q -c "$decl SELECT n, s FROM db.it_utf8mb4 ORDER BY n;" >"$out/utf8mb4_got.csv" 2>&1 &&
     cmp -s "$out/utf8mb4.csv" "$out/utf8mb4_got.csv"; then
    report mysql-utf8mb4 ok
  else
    report mysql-utf8mb4 bad; cat "$out/utf8mb4_got.csv"
  fi
fi
# A server whose sql_mode has NO_BACKSLASH_ESCAPES reads `\\` as two characters; the
# session clears the mode, so a backslash is written once and a filter on it matches.
if runs mysql; then
  decl="CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
  myq() { docker compose -f tests/integration/compose.yaml exec -T mysql mysql -uroot -pit -N -e "$1" 2>/dev/null; }
  myq "SET GLOBAL sql_mode = CONCAT(@@GLOBAL.sql_mode, ',NO_BACKSLASH_ESCAPES')"
  printf 'id,p\n1,C:\\temp\\x\n' >"$out/bs.csv"
  if brun run -c "$decl
LOAD INTO db.it_bs REPLACE AS SELECT CAST(id AS INT) AS id, p FROM '$out/bs.csv';" &&
     $B run --format csv -q -c "$decl SELECT p FROM db.it_bs; SELECT count(*) AS hit FROM db.it_bs WHERE p = 'C:\\temp\\x';" >"$out/bs_got.csv" 2>&1 &&
     printf 'p\nC:\\temp\\x\nhit\n1\n' | cmp -s - "$out/bs_got.csv"; then
    report mysql-no-backslash-escapes ok
  else
    report mysql-no-backslash-escapes bad; cat "$out/bs_got.csv"
  fi
  myq "SET GLOBAL sql_mode = REPLACE(@@GLOBAL.sql_mode, 'NO_BACKSLASH_ESCAPES', '')"
fi
# A table the load creates keeps every microsecond of a timestamp and a time: a
# DATETIME or TIME without fsp rounds them away, with no warning.
if runs mysql; then
  decl="CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
  printf 'ts,t\n2024-01-05 10:20:30.123456,10:20:30.654321\n' >"$out/fsp.csv"
  if brun run -c "$decl
LOAD INTO db.it_fsp REPLACE AS SELECT CAST(ts AS TIMESTAMP) AS ts, CAST(t AS TIME) AS t FROM '$out/fsp.csv';" &&
     $B run --format csv -q -c "$decl SELECT ts, t FROM db.it_fsp;" >"$out/fsp_got.csv" 2>&1 &&
     grep -q '2024-01-05 10:20:30.123456' "$out/fsp_got.csv" && grep -q '10:20:30.654321' "$out/fsp_got.csv"; then
    report mysql-fractional-seconds ok
  else
    report mysql-fractional-seconds bad; cat "$out/fsp_got.csv"
  fi
fi
runs postgres  && collrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      db.it_coll descends  # 16-alpine: musl, byte order
runs postgres  && trimrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      db.it_trim "BTRIM("
runs postgres  && ilikert postgres "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);" \
  'ALTER TABLE it_ilike ADD b TEXT COLLATE "C"' 'UPDATE it_ilike SET b = code' \
  "code|ab%|ILIKE 'ab%'
code|á%|ILIKE 'á%'
code|%δοσ|ILIKE '%δοσ'
b|ab%|ILIKE 'ab%'
b|á%|-"
runs sqlserver && collrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" db.it_coll
runs sqlserver && trimrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" db.it_trim "TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM"
runs sqlserver && ilikert sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" \
  'ALTER TABLE it_ilike ADD b NVARCHAR(40) COLLATE Latin1_General_BIN2' 'UPDATE it_ilike SET b = code' \
  "code|ab%|[code] LIKE 'ab%'
code|á%|-
b|ab%|LOWER([b]) LIKE LOWER('ab%')"
runs postgres  && pushrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      db.it_push
runs postgres  && upsertkeyrt postgres "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"
runs sqlserver && pushrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" db.it_push
runs postgres  && boolrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      db.it_bool
runs sqlserver && boolrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" db.it_bool

# Join pushdown: a join between tables of one connection runs there as one query and
# must answer what the engine's join does. Each case runs as is and under the
# connection's join_pushdown = false, the rows compared; `fewer` asks the first run to
# read fewer rows (run_complete's rows_read), `=N` exactly N, `>N` more than N (an
# aggregate the source cannot group as the engine, kept here), `same` as many (the
# join stays), and the last field words the first run's log must hold; the second
# field names the dialects a case runs on (`all`, or a comma list). The tables hold
# NULL keys, clashing names, 'a'/'A' text keys under the default case-insensitive
# collation of MySQL and SQL Server, PostgreSQL and SQL Server char(n) keys, and on
# SQL Server Protheus-shaped tables (char(n) under Latin1_General_BIN, float numbers,
# D_E_L_E_T_), float, real, money and decimal keys and each temporal type.
joinrt() { # $1 mysql|postgres|sqlserver, $2 OPTIONS(...) body
  local d=$1 bad=0 name only expect q words on off ron roff
  local decl="CREATE CONNECTION db TYPE $1 OPTIONS ($2);" offdecl="CREATE CONNECTION db TYPE $1 OPTIONS ($2, join_pushdown = false);"
  local ch="CHAR(3)" ch5="CHAR(5)" bin="COLLATE Latin1_General_BIN NOT NULL"
  [ "$d" = mysql ] && { ch="VARCHAR(3)"; ch5="VARCHAR(5)"; }
  if ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_jp_a; DROP TABLE IF EXISTS it_jp_b; DROP TABLE IF EXISTS it_jp_c; DROP TABLE IF EXISTS it_jp_ch3; DROP TABLE IF EXISTS it_jp_ch5\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_a (id INT, k VARCHAR(10), v INT, nome VARCHAR(20))\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_b (id INT, a_id INT, k VARCHAR(10), w INT, nome VARCHAR(20))\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_c (id INT, b_id INT, label VARCHAR(20))\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_ch3 (id INT, k $ch)\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_ch5 (id INT, k $ch5)\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_a VALUES (1, 'a', 10, 'um'), (2, 'A', 20, 'dois'), (3, 'b', 30, 'tres'), (4, NULL, 40, 'quatro'), (5, 'c ', 50, 'cinco'), (6, 'd', 60, NULL), (NULL, 'e', 70, 'nulo')\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_b VALUES (1, 1, 'a', 5, 'b-um'), (2, 1, 'A', 15, 'b-dois'), (3, 2, 'B', 25, NULL), (4, NULL, 'b', 35, 'b-quatro'), (5, 3, NULL, 45, 'b-cinco'), (6, 9, 'c', 55, 'b-seis'), (7, 5, 'd', 65, 'b-sete'), (8, 5, 'c ', 75, 'b-oito')\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_c VALUES (1, 1, 'c-um'), (2, 2, 'c-dois'), (3, 2, 'c-tres'), (4, 7, 'c-quatro'), (5, NULL, 'c-cinco'), (6, 99, 'c-seis')\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_ch3 VALUES (1, 'ab'), (2, 'ab '), (3, 'x'), (4, NULL)\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_ch5 VALUES (1, 'ab'), (2, 'ab  '), (3, 'y'), (4, 'x')\$\$);
LOAD INTO db.it_jp_cli REPLACE AS SELECT range AS id, CASE range % 5 WHEN 0 THEN 'Recife' WHEN 1 THEN 'Natal' WHEN 2 THEN 'Belém' WHEN 3 THEN 'Manaus' ELSE 'Macapá' END AS cidade FROM range(50);
LOAD INTO db.it_jp_ped REPLACE AS SELECT range AS id, range % 50 AS cli, range % 3 AS st FROM range(2000);
LOAD INTO db.it_jp_item REPLACE AS SELECT range AS id, range % 2000 AS ped, range % 7 AS qtd FROM range(6000);"; then
    report "$d-join-pushdown (setup error)" bad
    return
  fi
  if [ "$d" = sqlserver ] && ! brun run -c "$decl
CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_jp_sra; DROP TABLE IF EXISTS it_jp_srj; DROP TABLE IF EXISTS it_jp_ctt; DROP TABLE IF EXISTS it_jp_num; DROP TABLE IF EXISTS it_jp_num2; DROP TABLE IF EXISTS it_jp_tm; DROP TABLE IF EXISTS it_jp_nch\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_sra (RA_FILIAL char(2) $bin, RA_MAT char(6) $bin, RA_NOME char(30) $bin, RA_CODFUNC char(5) $bin, RA_CC char(9) $bin, RA_SALARIO float NOT NULL, D_E_L_E_T_ char(1) $bin, R_E_C_N_O_ int NOT NULL)\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_srj (RJ_FILIAL char(2) $bin, RJ_FUNCAO char(5) $bin, RJ_DESC char(20) $bin, D_E_L_E_T_ char(1) $bin, R_E_C_N_O_ int NOT NULL)\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_ctt (CTT_FILIAL char(2) $bin, CTT_CUSTO char(9) $bin, CTT_DESC01 char(40) $bin, D_E_L_E_T_ char(1) $bin, R_E_C_N_O_ int NOT NULL)\$\$);
CALL execute_on('db', \$\$WITH n AS (SELECT TOP (300) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects) INSERT INTO it_jp_sra SELECT CASE WHEN i % 10 = 0 THEN '02' ELSE '01' END, RIGHT('000000' + CAST(i AS varchar(6)), 6), 'FUNCIONARIO ' + CAST(i AS varchar(6)), RIGHT('00000' + CAST(i % 45 AS varchar(5)), 5), '999250' + RIGHT('00' + CAST(i % 35 AS varchar(2)), 2), 1500.1 + (i % 97) * 10.3, CASE WHEN i % 17 = 0 THEN '*' ELSE ' ' END, i FROM n\$\$);
CALL execute_on('db', \$\$WITH n AS (SELECT TOP (40) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i FROM sys.all_objects) INSERT INTO it_jp_srj SELECT '01', RIGHT('00000' + CAST(i AS varchar(5)), 5), 'FUNCAO ' + CAST(i AS varchar(5)), CASE WHEN i = 7 THEN '*' ELSE ' ' END, i + 1 FROM n UNION ALL SELECT '02', RIGHT('00000' + CAST(i AS varchar(5)), 5), 'FUNCAO F2 ' + CAST(i AS varchar(5)), ' ', i + 101 FROM n WHERE i < 10\$\$);
CALL execute_on('db', \$\$WITH n AS (SELECT TOP (30) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i FROM sys.all_objects) INSERT INTO it_jp_ctt SELECT '  ', '999250' + RIGHT('00' + CAST(i AS varchar(2)), 2), 'CENTRO DE CUSTO ' + CAST(i AS varchar(2)), CASE WHEN i = 3 THEN '*' ELSE ' ' END, i + 1 FROM n\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_num (id int, f float, r real, i int, b bigint, m money, sm smallmoney, dd decimal(10,4))\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_num2 (id int, f float, r real, i int, b bigint, m money, sm smallmoney, dd decimal(10,4))\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_num VALUES (1, 0.1, 0.1, 1, 1, 1, 1, 0.1), (2, CAST(CAST(0.1 AS real) AS float), 0.5, 2, 2, 2.5, 2.5, 2.5), (3, 2, 2, 3, 3, 3, 3, 3), (4, 1e300, 1e30, NULL, NULL, NULL, NULL, NULL), (5, -0e0, 0, 0, 0, 0, 0, 0), (6, 9007199254740993, 3, 2147483647, 9007199254740993, 922337203685477.5807, 214748.3647, 999999.9999)\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_num2 VALUES (1, 0.1, 0.5, 0, 9007199254740993, 2.5, 3, 2.5), (2, 0.5, 2, 2, 3, 1, 0, 1), (3, 2, 0.1, 1, 0, 0, 1, 0.1), (4, 1e300, 1e30, 2147483647, 1, 922337203685477.5807, 2.5, 999999.9999), (5, 0, 0, 3, 2, 3, NULL, 3), (6, 9007199254740992, NULL, NULL, NULL, NULL, NULL, NULL)\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_tm (id int, dt datetime, d2 datetime2(7), d6 datetime2(6), d3 datetime2(3), sdt smalldatetime, dto datetimeoffset(6), dd date, tt time(3))\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_tm VALUES (1, '2024-01-01 00:00:00.003', '2024-01-01 00:00:00.0033333', '2024-01-01 00:00:00.003333', '2024-01-01 00:00:00.003', '2024-01-01 00:00', '2024-01-01 00:00:00.003333 +00:00', '2024-01-01', '00:00:00.003'), (2, '2024-01-01 00:00:00.007', '2024-01-01 00:00:00.0066667', '2024-01-01 00:00:00.006667', '2024-01-01 00:00:00.007', '2024-01-01 00:01', '2024-01-01 02:00:00.006667 +02:00', '2024-01-01', '00:00:00.007'), (3, '2024-01-01 00:01:00', '2024-01-01 00:01:00.0000001', '2024-01-01 00:01:00', '2024-01-01 00:01:00', '2024-01-01 00:01', '2024-01-01 00:01:00 +00:00', '2024-01-02', '00:01:00'), (4, '2024-01-01 00:01:00', '2024-01-01 00:01:00', '2024-01-01 00:01:00.000001', '2024-01-01 00:01:00', '2024-01-01 00:02', '2024-01-01 01:01:00 +01:00', NULL, NULL), (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)\$\$);
CALL execute_on('db', \$\$CREATE TABLE it_jp_nch (id int, c char(4) COLLATE Latin1_General_BIN, n nchar(4) COLLATE Latin1_General_BIN, v varchar(4), u uniqueidentifier, bt bit, c5 char(5) COLLATE Latin1_General_BIN, vb varchar(5) COLLATE Latin1_General_BIN, n2 nvarchar(5) COLLATE Latin1_General_BIN2)\$\$);
CALL execute_on('db', \$\$INSERT INTO it_jp_nch VALUES (1, 'ab', N'ab', 'ab', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 1, 'ab', 'ab', N'ab'), (2, 'AB', N'ab', 'AB', '6F9619FF-8B86-D011-B42D-00C04FC964FE', 0, 'ab  ', 'ab  ', N'ab  '), (3, 'é', N'é', 'é', NULL, NULL, 'é', 'é', N'é'), (4, 'x ', N'x', 'x ', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 1, 'x', 'x   ', N'x')\$\$);"; then
    report "$d-join-pushdown (SQL Server setup error)" bad
    return
  fi
  while IFS='|' read -r name only expect words q; do
    case ",$only," in ,all,|*",$d,"*) ;; *) continue ;; esac
    $B run --log-format json --log-level info --format csv -c "$decl $q" >"$out/jp_on.csv" 2>"$out/jp_on.log" || { bad=1; echo "  $d $name: failed"; tail -2 "$out/jp_on.log"; continue; }
    $B run --log-format json --log-level info --format csv -c "$offdecl $q" >"$out/jp_off.csv" 2>"$out/jp_off.log" || { bad=1; echo "  $d $name: failed off"; tail -2 "$out/jp_off.log"; continue; }
    if ! cmp -s <(head -1 "$out/jp_on.csv"; tail -n +2 "$out/jp_on.csv" | LC_ALL=C sort) <(head -1 "$out/jp_off.csv"; tail -n +2 "$out/jp_off.csv" | LC_ALL=C sort); then
      bad=1; echo "  $d $name: answer differs"; diff "$out/jp_off.csv" "$out/jp_on.csv" | head -6 || true
    fi
    ron=$(grep -o '"rows_read":[0-9]*' "$out/jp_on.log" | tail -1 | cut -d: -f2)
    roff=$(grep -o '"rows_read":[0-9]*' "$out/jp_off.log" | tail -1 | cut -d: -f2)
    case $expect in
      fewer) [ "${ron:-0}" -lt "${roff:-0}" ] || { bad=1; echo "  $d $name: read $ron rows, not fewer than $roff"; } ;;
      same) [ "${ron:-0}" = "${roff:-0}" ] || { bad=1; echo "  $d $name: read $ron rows, not $roff"; } ;;
      =*) [ "${ron:-0}" = "${expect#=}" ] || { bad=1; echo "  $d $name: read $ron rows, not ${expect#=}"; } ;;
      \>*) [ "${ron:-0}" -gt "${expect#>}" ] || { bad=1; echo "  $d $name: read $ron rows, not over ${expect#>}"; } ;;
    esac
    if [ -n "$words" ] && ! grep -qF "$words" "$out/jp_on.log"; then
      bad=1; echo "  $d $name: the log does not say \"$words\""; grep -o '"msg":"[^"]*' "$out/jp_on.log" | head -3
    fi
    grep -qF "turned off by the connection's join_pushdown = false" "$out/jp_off.log" || { bad=1; echo "  $d $name: join_pushdown = false did not keep the join in the engine"; }
  done <<'CASES'
inner_numeric|all|fewer||SELECT a.id, a.v, b.id AS bid, b.w FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id AND b.w > 5 WHERE a.v >= 20;
left_unmatched|all|fewer||SELECT a.id, a.nome, b.id AS bid, b.w FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.a_id = a.id AND b.w > 15;
left_where_right|all|fewer||SELECT a.id, b.w FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.a_id = a.id WHERE b.w IS NULL OR b.w > 30;
null_keys|all|fewer||SELECT b.id, b.a_id, a.v FROM db.it_jp_b b LEFT JOIN db.it_jp_a a ON a.id = b.a_id;
clash_star|all|fewer||SELECT * FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id;
clash_named|all|fewer||SELECT a.id, b.id, a.nome, b.nome, b.k FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id;
chain|all|fewer||SELECT a.id, b.id AS bid, c.label FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id LEFT JOIN db.it_jp_c c ON c.b_id = b.id WHERE a.v + b.w > 30;
chain_cte|all|fewer||WITH bb AS (SELECT id, a_id, w AS ww FROM db.it_jp_b WHERE w < 70) SELECT a.id, bb.ww, c.label FROM db.it_jp_a a JOIN bb ON bb.a_id = a.id JOIN db.it_jp_c c ON c.b_id = bb.id;
then_clash_key|all|fewer||SELECT a.id, b.id AS bid, c.label FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id RIGHT JOIN db.it_jp_c c ON c.b_id = b.id;
then_selected_key|all|fewer||SELECT q.id, x.k FROM (SELECT b.id FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id) q JOIN (VALUES (2), (8)) x(k) ON q.id = x.k;
star_position|all|||SELECT v, w FROM (SELECT * FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id ORDER BY 3 DESC, 5 LIMIT 3) q;
folded_column|all|||SELECT c.id, q.k FROM db.it_jp_c c LEFT JOIN (SELECT * FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id WHERE 1 = 1 OR a.v > 0) q ON q.id = c.b_id;
residual|all|fewer||SELECT a.id, b.id AS bid FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.a_id = a.id AND b.w > a.v;
group_by|all|=5||SELECT c.cidade, count(*) AS n, sum(i.qtd) AS q FROM db.it_jp_item i JOIN db.it_jp_ped p ON p.id = i.ped JOIN db.it_jp_cli c ON c.id = p.cli GROUP BY c.cidade;
group_by_left|all|=7||SELECT a.id, count(b.id) AS n, max(b.w) AS m FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.a_id = a.id GROUP BY a.id;
top_n|all|=10||SELECT p.id, i.qtd FROM db.it_jp_ped p JOIN db.it_jp_item i ON i.ped = p.id WHERE p.st = 1 ORDER BY i.qtd DESC, p.id LIMIT 10;
text_inner|all|fewer||SELECT a.id, b.id AS bid, a.k, b.k FROM db.it_jp_a a JOIN db.it_jp_b b ON b.k = a.k;
text_inner_count|mysql,sqlserver|>1||SELECT count(*) AS n FROM db.it_jp_a a JOIN db.it_jp_b b ON b.k = a.k;
text_inner_count|postgres|=1||SELECT count(*) AS n FROM db.it_jp_a a JOIN db.it_jp_b b ON b.k = a.k;
text_left|mysql,sqlserver|same|which would match a left row the engine extends with NULLs|SELECT a.id, b.id AS bid FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.k = a.k;
text_left|postgres|fewer||SELECT a.id, b.id AS bid FROM db.it_jp_a a LEFT JOIN db.it_jp_b b ON b.k = a.k;
text_right_filter|all|fewer||SELECT a.id, b.id AS bid FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id WHERE b.nome < 'b-p' AND b.k = 'A';
char_inner|postgres,sqlserver|fewer||SELECT x.id, y.id AS yid, x.k, y.k FROM db.it_jp_ch3 x JOIN db.it_jp_ch5 y ON y.k = x.k;
char_left|postgres,sqlserver|same|which would match a left row the engine extends with NULLs|SELECT x.id, y.id AS yid FROM db.it_jp_ch3 x LEFT JOIN db.it_jp_ch5 y ON y.k = x.k;
hint_off|all|same|turned off by WITH (join_pushdown = false)|SELECT a.id, b.id AS bid FROM db.it_jp_a a JOIN db.it_jp_b b ON b.a_id = a.id WITH (join_pushdown = false);
computed_key|all|same|a key computed from an expression|SELECT a.id, b.id AS bid FROM db.it_jp_a a JOIN db.it_jp_b b ON b.k = CAST(a.id AS VARCHAR);
right_join|all|same|a RIGHT or FULL join stays in the engine|SELECT a.id, b.id AS bid FROM db.it_jp_a a RIGHT JOIN db.it_jp_b b ON b.a_id = a.id;
prot_chain|sqlserver|fewer||SELECT r.RA_MAT, r.RA_NOME, j.RJ_DESC, c.CTT_CUSTO, c.CTT_DESC01, r.RA_SALARIO FROM db.it_jp_sra r JOIN db.it_jp_srj j ON j.RJ_FILIAL = r.RA_FILIAL AND j.RJ_FUNCAO = r.RA_CODFUNC JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC WHERE r.D_E_L_E_T_ <> '*' AND j.D_E_L_E_T_ <> '*' AND c.D_E_L_E_T_ <> '*' ORDER BY r.RA_MAT;
prot_cc_padded|sqlserver|fewer||SELECT r.RA_MAT, r.RA_SALARIO, c.CTT_DESC01 FROM db.it_jp_sra r JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC WHERE c.CTT_CUSTO = '99925007 ' AND c.D_E_L_E_T_ <> '*' ORDER BY r.RA_MAT;
prot_cc_unpadded|sqlserver|fewer||SELECT r.RA_MAT, c.CTT_DESC01 FROM db.it_jp_sra r JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC WHERE c.CTT_CUSTO = '99925007' ORDER BY r.RA_MAT;
prot_left|sqlserver|fewer||SELECT r.RA_MAT, c.CTT_DESC01 FROM db.it_jp_sra r LEFT JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC WHERE r.D_E_L_E_T_ <> '*';
prot_left_deleted|sqlserver|fewer||SELECT r.RA_MAT, c.CTT_CUSTO, c.CTT_DESC01 FROM db.it_jp_sra r LEFT JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC AND c.D_E_L_E_T_ = ' ' WHERE r.D_E_L_E_T_ = ' ' ORDER BY r.RA_MAT;
prot_group|sqlserver|=41||SELECT j.RJ_DESC, count(*) AS n, sum(r.R_E_C_N_O_) AS s, max(r.RA_SALARIO) AS m FROM db.it_jp_sra r JOIN db.it_jp_srj j ON j.RJ_FILIAL = r.RA_FILIAL AND j.RJ_FUNCAO = r.RA_CODFUNC WHERE r.D_E_L_E_T_ = ' ' AND j.D_E_L_E_T_ = ' ' GROUP BY j.RJ_DESC;
prot_group_chain|sqlserver|=30||SELECT c.CTT_CUSTO, count(*) AS n, max(r.RA_SALARIO) AS m FROM db.it_jp_sra r JOIN db.it_jp_srj j ON j.RJ_FILIAL = r.RA_FILIAL AND j.RJ_FUNCAO = r.RA_CODFUNC LEFT JOIN db.it_jp_ctt c ON c.CTT_CUSTO = r.RA_CC AND c.D_E_L_E_T_ = ' ' WHERE r.D_E_L_E_T_ = ' ' AND j.D_E_L_E_T_ = ' ' GROUP BY c.CTT_CUSTO;
prot_top|sqlserver|=10||SELECT r.RA_MAT, j.RJ_DESC, r.RA_SALARIO FROM db.it_jp_sra r JOIN db.it_jp_srj j ON j.RJ_FILIAL = r.RA_FILIAL AND j.RJ_FUNCAO = r.RA_CODFUNC WHERE r.D_E_L_E_T_ = ' ' ORDER BY r.RA_SALARIO DESC, r.R_E_C_N_O_ LIMIT 10;
float_float|sqlserver|fewer||SELECT x.id, y.id AS yid, x.f FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.f = x.f;
real_float|sqlserver|fewer||SELECT x.id, y.id AS yid, x.r, y.f FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.f = x.r;
float_real|sqlserver|fewer||SELECT x.id, y.id AS yid, x.f, y.r FROM db.it_jp_num x LEFT JOIN db.it_jp_num2 y ON y.r = x.f;
float_bigint|sqlserver|fewer||SELECT x.id, y.id AS yid, x.f, y.b FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.b = x.f;
float_decimal|sqlserver|same|beside decimal key|SELECT x.id, y.id AS yid FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.dd = x.f;
money_int|sqlserver|fewer||SELECT x.id, y.id AS yid, x.m FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.i = x.m;
money_decimal|sqlserver|fewer||SELECT x.id, y.id AS yid, x.m FROM db.it_jp_num x LEFT JOIN db.it_jp_num2 y ON y.dd = x.m;
money_bigint|sqlserver|same|converted to money|SELECT x.id, y.id AS yid FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.b = x.m;
smallmoney_int|sqlserver|same|converted to money|SELECT x.id, y.id AS yid FROM db.it_jp_num x JOIN db.it_jp_num2 y ON y.i = x.sm;
datetime|sqlserver|fewer||SELECT x.id, y.id AS yid, x.dt FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.dt = x.dt;
datetime_left|sqlserver|fewer||SELECT x.id, y.id AS yid FROM db.it_jp_tm x LEFT JOIN db.it_jp_tm y ON y.dt = x.dt;
datetime_datetime2|sqlserver|same|are of two types|SELECT x.id, y.id AS yid FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.d2 = x.dt;
datetime_datetime2_3|sqlserver|same|are of two types|SELECT x.id, y.id AS yid FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.d3 = x.dt;
datetime2_7|sqlserver|same|holds a 7th place of a second|SELECT x.id, y.id AS yid FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.d2 = x.d2;
datetime2_6_3|sqlserver|fewer||SELECT x.id, y.id AS yid, x.d3, y.d6 FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.d6 = x.d3;
smalldatetime|sqlserver|fewer||SELECT x.id, y.id AS yid, x.sdt FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.sdt = x.sdt;
datetimeoffset|sqlserver|fewer||SELECT x.id, y.id AS yid, x.dto, y.dto FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.dto = x.dto;
datetimeoffset_naive|sqlserver|same|are of two types|SELECT x.id, y.id AS yid FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.d6 = x.dto;
date_time|sqlserver|fewer||SELECT x.id, y.id AS yid, x.dd, x.tt FROM db.it_jp_tm x JOIN db.it_jp_tm y ON y.dd = x.dd AND y.tt = x.tt;
nchar_char|sqlserver|fewer||SELECT x.id, y.id AS yid, x.c, y.n FROM db.it_jp_nch x JOIN db.it_jp_nch y ON y.n = x.c;
nchar_char_left|sqlserver|same|which would match a left row the engine extends with NULLs|SELECT x.id, y.id AS yid FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.n = x.c;
collations|sqlserver|same|are of two collations|SELECT x.id, y.id AS yid FROM db.it_jp_nch x JOIN db.it_jp_nch y ON y.v = x.c;
bin_char_varchar|sqlserver|fewer||SELECT x.id, y.id AS yid, x.c, y.vb FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.vb = x.c;
bin_char_char|sqlserver|fewer||SELECT x.id, y.id AS yid FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.c5 = x.c;
bin2_nvarchar|sqlserver|fewer||SELECT x.id, y.id AS yid, x.n2 FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.n2 = x.n2;
bin_count|sqlserver|=1||SELECT count(*) AS n, count(y.id) AS m FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.vb = x.vb;
guid_bit|sqlserver|fewer||SELECT x.id, y.id AS yid, x.u FROM db.it_jp_nch x LEFT JOIN db.it_jp_nch y ON y.u = x.u AND y.bt = x.bt;
CASES
  if $B run -q --format csv -c "$decl SELECT a.id FROM db.it_jp_a a JOIN db.it_jp_b b ON b.k = a.id;" >/dev/null 2>"$out/jp_mixed.log" ||
     ! grep -q "are not comparable" "$out/jp_mixed.log"; then
    bad=1; echo "  $d: a text key against an int one was not refused"
  fi
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_jp_a; DROP TABLE IF EXISTS it_jp_b; DROP TABLE IF EXISTS it_jp_c; DROP TABLE IF EXISTS it_jp_ch3; DROP TABLE IF EXISTS it_jp_ch5; DROP TABLE IF EXISTS it_jp_cli; DROP TABLE IF EXISTS it_jp_ped; DROP TABLE IF EXISTS it_jp_item\$\$);" >/dev/null 2>&1 || true
  [ "$d" = sqlserver ] && { $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_jp_sra; DROP TABLE IF EXISTS it_jp_srj; DROP TABLE IF EXISTS it_jp_ctt; DROP TABLE IF EXISTS it_jp_num; DROP TABLE IF EXISTS it_jp_num2; DROP TABLE IF EXISTS it_jp_tm; DROP TABLE IF EXISTS it_jp_nch\$\$);" >/dev/null 2>&1 || true; }
  if [ $bad = 0 ]; then report "$d-join-pushdown" ok; else report "$d-join-pushdown" bad; fi
}

runs mysql     && joinrt mysql     "$MYSQL_OPTS"
runs postgres  && joinrt postgres  "$PG_OPTS"
runs sqlserver && joinrt sqlserver "$MSSQL_OPTS"

# A join on computed keys (`ON trim(b.k) = trim(d.k)`) runs in the engine, and the
# side it would read whole takes the other side's keys as its key's own expression
# `IN (…)`, translated exactly. Each case runs as is and under WITH (key_pushdown =
# false): the answers must match, the first must read fewer rows, and its query
# must hold that expression's IN list ($3 the dialect's trim, @F below). A WHERE on
# the FROM side by its alias reaches that side's read too.
keyexprrt() { # $1 mysql|postgres|sqlserver, $2 OPTIONS(...) body, $3 the trim form sent
  local d=$1 bad=0 name words q ron roff
  local decl="CREATE CONNECTION db TYPE $1 OPTIONS ($2);"
  if ! brun run -c "$decl
LOAD INTO db.it_kx_d REPLACE AS SELECT CAST(range AS INT) AS id, CASE range % 4 WHEN 0 THEN concat('k', CAST(range % 7 AS STRING)) WHEN 1 THEN concat(' k', CAST(range % 7 AS STRING)) WHEN 2 THEN concat('k', CAST(range % 7 AS STRING), chr(9)) ELSE concat(chr(10), 'K', CAST(range % 7 AS STRING), '  ') END AS k, CAST(range AS INT) AS n FROM RANGE(20);
LOAD INTO db.it_kx_b REPLACE AS SELECT CAST(range AS INT) AS id, CASE range % 3 WHEN 0 THEN concat('k', CAST(range AS STRING)) WHEN 1 THEN concat('k', CAST(range AS STRING), ' ') ELSE concat(chr(13), chr(10), 'k', CAST(range AS STRING)) END AS k, CAST(range AS INT) AS n FROM RANGE(3000);"; then
    report "$d-key-pushdown-computed (setup error)" bad
    return
  fi
  while IFS='|' read -r name words q; do
    words=${words//@F/$3}
    $B run --log-format json --log-level info --format csv -c "$decl ${q//@W/}" >"$out/kx_on.csv" 2>"$out/kx_on.log" || { bad=1; echo "  $d $name: failed"; tail -2 "$out/kx_on.log"; continue; }
    $B run --log-format json --log-level info --format csv -c "$decl ${q//@W/WITH (key_pushdown = false)}" >"$out/kx_off.csv" 2>"$out/kx_off.log" || { bad=1; echo "  $d $name: failed off"; tail -2 "$out/kx_off.log"; continue; }
    if ! cmp -s <(head -1 "$out/kx_on.csv"; tail -n +2 "$out/kx_on.csv" | LC_ALL=C sort) <(head -1 "$out/kx_off.csv"; tail -n +2 "$out/kx_off.csv" | LC_ALL=C sort); then
      bad=1; echo "  $d $name: answer differs"; diff "$out/kx_off.csv" "$out/kx_on.csv" | head -6 || true
    fi
    ron=$(grep -o '"rows_read":[0-9]*' "$out/kx_on.log" | tail -1 | cut -d: -f2)
    roff=$(grep -o '"rows_read":[0-9]*' "$out/kx_off.log" | tail -1 | cut -d: -f2)
    [ "${ron:-0}" -lt "${roff:-0}" ] || { bad=1; echo "  $d $name: read $ron rows, not fewer than $roff"; }
    $B run -c "$decl EXPLAIN ANALYZE ${q//@W/}" >"$out/kx_x.txt" 2>&1 || true
    grep "sent:" "$out/kx_x.txt" | grep "it_kx_b" | grep -F "$words" | grep -qF " IN (" || { bad=1; echo "  $d $name: it_kx_b was not read with $words… IN (…)"; grep "sent:" "$out/kx_x.txt" | grep "it_kx_b" | head -2 | cut -c1-240; }
    if [ "$name" = where_alias ] && ! grep "sent:" "$out/kx_x.txt" | grep "it_kx_d" | grep -qF ">= 10"; then
      bad=1; echo "  $d $name: the WHERE on d did not reach its read"; grep "sent:" "$out/kx_x.txt" | grep "it_kx_d" | head -2 | cut -c1-240
    fi
  done <<'CASES'
trim|@F|SELECT d.id, b.id AS bid FROM db.it_kx_d d JOIN db.it_kx_b b ON trim(b.k) = trim(d.k) @W;
upper_trim|UPPER(@F|SELECT d.id, b.id AS bid FROM db.it_kx_d d JOIN db.it_kx_b b ON upper(trim(b.k)) = upper(trim(d.k)) @W;
cast|CAST(|SELECT d.id, b.id AS bid FROM db.it_kx_d d JOIN db.it_kx_b b ON CAST(b.n AS BIGINT) = d.n * 100 @W;
where_alias|@F|SELECT d.id, b.id AS bid FROM db.it_kx_d d JOIN db.it_kx_b b ON trim(b.k) = trim(d.k) @W WHERE d.id >= 10;
CASES
  $B run -q -c "$decl CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_kx_d; DROP TABLE IF EXISTS it_kx_b\$\$);" >/dev/null 2>&1 || true
  if [ $bad = 0 ]; then report "$d-key-pushdown-computed" ok; else report "$d-key-pushdown-computed" bad; fi
}

runs mysql     && keyexprrt mysql     "$MYSQL_OPTS" "REGEXP_REPLACE("
runs postgres  && keyexprrt postgres  "$PG_OPTS" "BTRIM("
runs sqlserver && keyexprrt sqlserver "$MSSQL_OPTS" "TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM"

# A watermark over a source that is not there fails in the source's own words, with
# no warning first that its aggregate runs engine-side: the schema probe that failed
# was swallowed, and the warning gave a stock reason that was not why.
probefailrt() { # $1 label, $2 declaration, $3 the missing source, $4 the words the error has
  $B run -c "$2 LET w = (SELECT max(ts) FROM $3); SELECT \$w AS w;" >"$out/probefail_$1.log" 2>&1 || true
  if grep -q "$4" "$out/probefail_$1.log" && ! grep -q "engine-side" "$out/probefail_$1.log"; then
    report "$1-missing-source-error" ok
  else
    report "$1-missing-source-error" bad; head -3 "$out/probefail_$1.log"
  fi
}
runs mysql    && probefailrt mysql "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);" db.it_no_such_table "doesn't exist"
runs postgres && probefailrt postgres "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);" db.it_no_such_table "does not exist"
runs parquet  && probefailrt parquet "" "'$out/no_such.parquet'" "FileNotFound"

# A REPLACE into a table that is not there yet loads a staging table made by the
# target's DDL and renames it into place, so its rows are written once: they land,
# no staging table is left and the log says so. A REPLACE into a table that exists
# keeps it the same object, a trigger on it included, and copies the rows in.
freshrt() { # $1 label, $2 declaration, $3 query runner, $4 the staging tables left, $5 the trigger's count, $6 trigger setup
  local q=$3 bad=0
  $q "DROP TABLE IF EXISTS it_fresh" >/dev/null 2>&1
  $B run --log-level info -c "$2 LOAD INTO db.it_fresh REPLACE AS SELECT range AS id, concat('r', range) AS s FROM RANGE(1000);" >"$out/fresh_$1.log" 2>&1 || bad=1
  grep -q "renamed into place" "$out/fresh_$1.log" || bad=1
  [ "$($q "SELECT count(*) FROM it_fresh")" = 1000 ] || bad=1
  [ "$($q "$4")" = 0 ] || bad=1
  if [ $bad = 0 ]; then report "$1-replace-new-table-renames" ok; else report "$1-replace-new-table-renames" bad; head -5 "$out/fresh_$1.log"; fi
  bad=0
  $q "$6" >/dev/null 2>&1
  $B run --log-level info -c "$2 LOAD INTO db.it_fresh REPLACE AS SELECT range AS id, 'x' AS s FROM RANGE(5);" >"$out/fresh2_$1.log" 2>&1 || bad=1
  grep -q "renamed into place" "$out/fresh2_$1.log" && bad=1
  [ "$($q "SELECT count(*) FROM it_fresh")" = 5 ] || bad=1
  [ "$($q "$5")" = 1 ] || bad=1
  if [ $bad = 0 ]; then report "$1-replace-existing-table-keeps-trigger" ok; else report "$1-replace-existing-table-keeps-trigger" bad; head -5 "$out/fresh2_$1.log"; fi
  $q "DROP TABLE IF EXISTS it_fresh" >/dev/null 2>&1
}
# `primary_key` gives a table a REPLACE or APPEND creates its primary key, so a later
# UPSERT ON that key merges into it: without one MySQL and PostgreSQL refused it.
pkrt() { # $1 label, $2 declaration, $3 query runner
  local q=$3 mode
  for mode in REPLACE APPEND; do
    $q "DROP TABLE IF EXISTS it_pk" >/dev/null 2>&1
    if brun run -c "$2 LOAD INTO db.it_pk $mode WITH (primary_key = 'id') AS SELECT range AS id, 'a' AS v FROM RANGE(5);" &&
       brun run -c "$2 LOAD INTO db.it_pk UPSERT ON (id) AS SELECT range + 3 AS id, 'b' AS v FROM RANGE(5);" &&
       [ "$($q "SELECT count(*) FROM it_pk")" = 8 ] && [ "$($q "SELECT count(*) FROM it_pk WHERE v = 'b'")" = 5 ]; then
      report "$1-$mode-primary-key-then-upsert" ok
    else
      report "$1-$mode-primary-key-then-upsert" bad
    fi
  done
  $q "DROP TABLE IF EXISTS it_pk" >/dev/null 2>&1
}
if runs mysql; then
  myitq() { docker compose -f tests/integration/compose.yaml exec -T mysql mysql -uroot -pit -N it -e "$1" 2>/dev/null; }
  freshrt mysql "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);" myitq \
    "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '\\_basalt\\_stage\\_it\\_fresh%'" \
    "SELECT count(*) FROM information_schema.triggers WHERE event_object_table = 'it_fresh'" \
    "CREATE TRIGGER it_fresh_t BEFORE INSERT ON it_fresh FOR EACH ROW SET NEW.s = NEW.s"
  pkrt mysql "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);" myitq
fi
if runs postgres; then
  pgitq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -c "$1"; }
  freshrt postgres "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);" pgitq \
    "SELECT count(*) FROM pg_tables WHERE tablename LIKE '\\_basalt\\_stage\\_it\\_fresh%'" \
    "SELECT count(*) FROM pg_trigger WHERE tgname = 'it_fresh_t'" \
    "CREATE OR REPLACE FUNCTION it_fresh_f() RETURNS trigger AS \$\$BEGIN RETURN NEW; END\$\$ LANGUAGE plpgsql; CREATE TRIGGER it_fresh_t BEFORE INSERT ON it_fresh FOR EACH ROW EXECUTE FUNCTION it_fresh_f();"
  pkrt postgres "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);" pgitq
fi

# A QUERY batch runs to its end: statements before the SELECT and after it both
# run, a second result set is refused rather than dropped or appended, and an
# error after the rows fails the read with the server's message.
batchrt() { # $1 label, $2 CREATE CONNECTION db ..., $3 table name, $4 its create statement
  local decl=$2 t=$3 bad=0 got
  brun run -c "$decl SELECT * FROM db.QUERY(\$\$$4\$\$);" >/dev/null 2>&1 || true
  got=$($B run --format csv -q -c "$decl SELECT * FROM db.QUERY(\$\$DELETE FROM $t; INSERT INTO $t (n) VALUES (1), (2); SELECT count(*) AS c FROM $t\$\$);" 2>&1 | tail -1)
  [ "$got" = 2 ] || { bad=1; echo "  $1: DELETE; INSERT; SELECT gave '$got'"; }
  $B run --format csv -q -c "$decl SELECT * FROM db.QUERY(\$\$SELECT 1 AS a; INSERT INTO $t (n) VALUES (3)\$\$);" >/dev/null 2>&1 || true
  got=$($B run --format csv -q -c "$decl SELECT * FROM db.QUERY(\$\$SELECT count(*) AS c FROM $t\$\$);" 2>&1 | tail -1)
  [ "$got" = 3 ] || { bad=1; echo "  $1: the INSERT after the SELECT did not run (count '$got')"; }
  if $B run --format csv -q -c "$decl SELECT * FROM db.QUERY(\$\$SELECT 1 AS a; SELECT 2 AS a\$\$);" >"$out/b_two.txt" 2>&1 ||
     ! grep -q "more than one result set" "$out/b_two.txt"; then bad=1; echo "  $1: two result sets were not refused"; cat "$out/b_two.txt"; fi
  if [ $bad = 0 ]; then report "$1-query-batch" ok; else report "$1-query-batch" bad; fi
}

runs postgres  && batchrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      it_multi "CREATE TABLE IF NOT EXISTS it_multi (n int)"
runs sqlserver && batchrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" dbo.it_multi "IF OBJECT_ID('dbo.it_multi') IS NULL CREATE TABLE dbo.it_multi (n int, s varchar(3))"

# The SQL Server session is the one SSMS and the ODBC/JDBC/.NET drivers open:
# a value too long for its column is refused, not truncated; a varchar keeps its
# trailing spaces; a column declared without NULL allows nulls; and an error
# after a SELECT's rows fails the read with SQL Server's words.
if runs sqlserver; then
  MX="CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);"
  sbad=0
  got=$($B run --format csv -q -c "$MX SELECT * FROM db.QUERY(\$\$SELECT CAST(SESSIONPROPERTY('ANSI_WARNINGS') AS int) + CAST(SESSIONPROPERTY('ANSI_NULLS') AS int) + CAST(SESSIONPROPERTY('ANSI_PADDING') AS int) + CAST(SESSIONPROPERTY('QUOTED_IDENTIFIER') AS int) + CAST(SESSIONPROPERTY('CONCAT_NULL_YIELDS_NULL') AS int) + CAST(SESSIONPROPERTY('ARITHABORT') AS int) + SIGN(@@OPTIONS & 1024) AS k\$\$);" 2>&1 | tail -1)
  [ "$got" = 7 ] || { sbad=1; echo "  session options on: $got of 7"; }
  if $B run -q -c "$MX SELECT * FROM db.QUERY(\$\$INSERT INTO dbo.it_multi (n, s) VALUES (9, 'abcdef')\$\$);" >"$out/s_trunc.txt" 2>&1 ||
     ! grep -q "would be truncated" "$out/s_trunc.txt"; then sbad=1; echo "  a too-long value was not refused"; fi
  if $B run -q -c "$MX SELECT * FROM db.QUERY(\$\$SELECT 1 AS a; INSERT INTO dbo.it_multi (n, s) VALUES (9, 'abcdef')\$\$);" >"$out/s_after.txt" 2>&1 ||
     ! grep -q "read failed (QueryFailed): String or binary data would be truncated" "$out/s_after.txt"; then sbad=1; echo "  an error after the rows did not fail the read with its message"; cat "$out/s_after.txt"; fi
  got=$($B run --format csv -q -c "$MX SELECT * FROM db.QUERY(\$\$IF OBJECT_ID('dbo.it_sess') IS NOT NULL DROP TABLE dbo.it_sess; CREATE TABLE dbo.it_sess (n int, v varchar(10)); INSERT INTO dbo.it_sess VALUES (NULL, 'ab  '); SELECT DATALENGTH(v) AS dl FROM dbo.it_sess\$\$);" 2>&1 | tail -1)
  [ "$got" = 4 ] || { sbad=1; echo "  a varchar's trailing spaces, or a null into an undeclared column: '$got'"; }
  if [ $sbad = 0 ]; then report "sqlserver-session-options" ok; else report "sqlserver-session-options" bad; fi
fi

runs mysql     && paramrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"
runs postgres  && paramrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"
runs sqlserver && paramrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);"

# connect_timeout bounds the login and is lifted once the session is up;
# query_timeout stays on after it. A real server must log in and answer under both.
timeoutrt() { # $1 connector, $2 OPTIONS(...) body
  if $B run --format csv -q -c "CREATE CONNECTION db TYPE $1 OPTIONS ($2, connect_timeout = 30, query_timeout = 600);
SELECT id FROM db.it_topn WHERE id = 1;" >"$out/timeout_$1.csv" 2>"$out/timeout_$1.log" &&
     [ "$(tr '\n' ' ' <"$out/timeout_$1.csv")" = "id 1 " ]; then
    report "$1-timeouts" ok
  else
    report "$1-timeouts" bad; tail -5 "$out/timeout_$1.log"
  fi
}
runs mysql     && timeoutrt mysql     "$MYSQL_OPTS"
runs postgres  && timeoutrt postgres  "$PG_OPTS"
runs sqlserver && timeoutrt sqlserver "$MSSQL_OPTS"

runs mysql     && catalogrt mysql     "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);"      it
runs postgres  && catalogrt postgres  "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);"      public
runs sqlserver && catalogrt sqlserver "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" dbo

# A SQL Server database with a binary collation, as Protheus runs on: there only
# `INFORMATION_SCHEMA.TABLES` and `TABLE_NAME` resolve, not their lower case.
if runs sqlserver; then
  MSSQL_BIN=$(printf '%s' "$MSSQL_OPTS" | sed "s/database = 'master'/database = 'it_bin'/")
  case $MSSQL_BIN in *"'it_bin'"*) ;; *) echo "MSSQL_BIN did not take the it_bin database" >&2; exit 2 ;; esac
  if brun run -c "CREATE CONNECTION m TYPE sqlserver OPTIONS ($MSSQL_OPTS);
SELECT * FROM m.QUERY(\$\$IF DB_ID('it_bin') IS NULL EXEC('CREATE DATABASE it_bin COLLATE Latin1_General_BIN'); SELECT 1 AS ok\$\$);" &&
     brun run -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_BIN);
LOAD INTO db.dbo.it_topn REPLACE AS SELECT CAST(id AS INT) AS id, CAST(amt AS DECIMAL(10,2)) AS amt FROM 'tests/integration/topn.csv';"; then
    catalogrt sqlserver-binary-collation "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_BIN);" dbo
    collrt sqlserver-binary "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_BIN);" db.it_coll

    # Protheus-shaped: char/varchar under a binary collation, where a char(n) comes
    # back space-padded and SQL Server compares padded — `c > 'ab'` is false there
    # for 'ab      ' and true here. The pushed forms (widened where re-filtered,
    # exact through DATALENGTH where not) must still answer as the engine does.
    PX="CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_BIN);"
    # one batch, run to its end
    if [ "$($B run --format csv -q -c "$PX SELECT * FROM db.QUERY(\$\$IF OBJECT_ID('dbo.it_prot') IS NOT NULL DROP TABLE dbo.it_prot; CREATE TABLE dbo.it_prot (n int, c char(8), v varchar(10), p char(8) NOT NULL); INSERT INTO dbo.it_prot VALUES (1, 'ab', 'ab', 'ab'), (2, 'ab' + CHAR(9), 'aB', 'ab'), (3, 'abc', 'b', 'abc'), (4, 'aa', '000123', 'aa'), (5, NULL, NULL, 'zz'), (6, 'B', 'Z', 'B'); SELECT count(*) AS k FROM dbo.it_prot\$\$);" | tail -1)" = 6 ] &&
       brun run -c "$PX LOAD INTO '$out/prot.parquet' AS SELECT n, c, v, p FROM db.dbo.it_prot;"; then
      pbad=0
      # p is a NOT NULL char(8): it comes back padded, 'ab      '
      for q in "c > 'ab'" "c >= 'ab'" "c < 'ab'" "c <= 'ab'" "c = 'ab'" "c <> 'ab'" "v >= 'b'" "v > '000123'" "c IS NOT EMPTY" \
               "p > 'ab'" "p >= 'ab'" "p < 'ab'" "p = 'ab'" "p <> 'ab'" "NOT (p = 'ab')"; do
        $B run --format csv -q -c "$PX SELECT n FROM db.dbo.it_prot WHERE $q ORDER BY n;" >"$out/p_got.csv" 2>&1
        $B run --format csv -q -c "SELECT n FROM '$out/prot.parquet' WHERE $q ORDER BY n;" >"$out/p_want.csv" 2>&1
        cmp -s "$out/p_got.csv" "$out/p_want.csv" || { pbad=1; echo "  protheus: WHERE $q"; diff "$out/p_want.csv" "$out/p_got.csv" | head -4 || true; }
      done
      for q in "count(*) AS k FROM %T WHERE c = 'ab'" "count(*) AS k FROM %T WHERE c > 'ab'" "n FROM %T WHERE c >= 'ab' ORDER BY n DESC LIMIT 2" \
               "count(*) AS k FROM %T WHERE p = 'ab'" "count(*) AS k FROM %T WHERE p > 'ab'" "n FROM %T WHERE p > 'ab' ORDER BY n LIMIT 3"; do
        $B run --format csv -q -c "$PX SELECT ${q//%T/db.dbo.it_prot};" >"$out/p_got.csv" 2>&1
        $B run --format csv -q -c "SELECT ${q//%T/\'$out/prot.parquet\'};" >"$out/p_want.csv" 2>&1
        cmp -s "$out/p_got.csv" "$out/p_want.csv" || { pbad=1; echo "  protheus: SELECT $q"; diff "$out/p_want.csv" "$out/p_got.csv" | head -4 || true; }
      done
      # and it still descends: the range reaches SQL Server
      $B run --format csv --log-level debug -c "$PX SELECT n FROM db.dbo.it_prot WHERE c >= 'ab';" >"$out/p_log.txt" 2>&1 || true
      grep -q "LIKE 'ab%'" "$out/p_log.txt" || { pbad=1; echo "  protheus: the range did not descend"; }
      if [ $pbad = 0 ]; then report "sqlserver-protheus-padding" ok; else report "sqlserver-protheus-padding" bad; fi
    else
      report "sqlserver-protheus-padding (setup error)" bad
    fi

  else
    report "sqlserver-binary-collation (setup error)" bad
  fi
fi

# SQL Server date-time and time columns the engine reads to the microsecond: a
# datetime's 1/300 s ticks (.003 read as .003333), a 7th place cut, a smalldatetime
# a string would round to its minute. Each WHERE, its whole aggregate and a join
# handing a Parquet side's keys to the table must answer what the same query over a
# Parquet copy does, and the datetime and 7-place comparisons must still descend.
# Legacy text/ntext columns compare as their (N)VARCHAR(MAX), filter and keys alike.
mstimert() {
  local x="CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);" tbad=0 w got want c
  if ! brun run -c "$x CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_mstime; CREATE TABLE it_mstime (id int, dt datetime, sdt smalldatetime, d2 datetime2(7), d6 datetime2(6), dto datetimeoffset(7), t7 time(7), t3 time(3), txt text, ntx ntext); INSERT INTO it_mstime VALUES (1, '2024-01-01 00:00:00.000', '2024-01-01 00:00', '2024-01-01 00:00:00.0000000', '2024-01-01 00:00:00.000000', '2024-01-01 00:00:00.0000000 +00:00', '00:00:00.0000000', '00:00:00.000', 'a', N'a'), (2, '2024-01-01 00:00:00.003', '2024-01-01 00:01', '2024-01-01 00:00:00.0000001', '2024-01-01 00:00:00.000001', '2024-01-01 02:00:00.0000001 +02:00', '00:00:00.0000001', '00:00:00.003', 'b ', N'b'), (3, '2024-01-01 00:00:00.007', '2024-01-01 00:02', '2024-01-01 00:00:00.0000009', '2024-01-01 00:00:00.003333', '2024-01-01 00:00:00.0000009 +00:00', '00:00:00.0000009', '00:00:00.007', 'B', N'B'), (4, '2024-01-01 00:00:00.010', '2024-01-01 23:59', '2024-01-01 00:00:00.0000010', '2024-01-01 00:00:00.006666', '2024-01-01 00:00:00.0000010 +00:00', '00:00:00.0000010', '00:00:00.010', NULL, NULL), (5, '2024-01-01 23:59:59.997', NULL, '2024-01-01 00:00:00.0033333', '2024-01-01 23:59:59.999999', '2024-01-01 01:00:00.0033333 +01:00', '23:59:59.9999999', '23:59:59.997', 'c', N'c'), (6, NULL, '2024-01-02 00:00', NULL, NULL, NULL, NULL, NULL, 'a', N'a')\$\$);
LOAD INTO '$out/mstime.parquet' AS SELECT id, dt, sdt, d2, d6, dto, t7, t3, txt FROM db.it_mstime;"; then
    report "sqlserver-datetime-exact (setup error)" bad
    return
  fi
  while IFS= read -r w; do
    for c in "id FROM %T WHERE $w ORDER BY id" "count(*) AS n FROM %T WHERE $w"; do
      got=$($B run -q --format csv -c "$x SELECT ${c//%T/db.it_mstime};" 2>&1)
      want=$($B run -q --format csv -c "SELECT ${c//%T/\'$out/mstime.parquet\'};" 2>&1)
      [ "$got" = "$want" ] || { tbad=1; echo "  datetime: SELECT $c: got $(echo $got) want $(echo $want)"; }
    done
  done <<'PREDS'
dt = TIMESTAMP '2024-01-01 00:00:00.003333'
dt <= TIMESTAMP '2024-01-01 00:00:00.003333'
dt < TIMESTAMP '2024-01-01 00:00:00.003333'
dt > TIMESTAMP '2024-01-01 00:00:00.003333'
dt >= TIMESTAMP '2024-01-01 00:00:00.003333'
dt <> TIMESTAMP '2024-01-01 00:00:00.003333'
dt = TIMESTAMP '2024-01-01 00:00:00.003'
dt <= '2024-01-01 00:00:00.003333'
dt = '2024-01-01 00:00:00.006666'
dt > '2024-01-01 00:00:00.006666'
dt BETWEEN '2024-01-01 00:00:00.003333' AND '2024-01-01 00:00:00.01'
dt IN (TIMESTAMP '2024-01-01 00:00:00.003333', TIMESTAMP '2024-01-01 00:00:00.006666', TIMESTAMP '2024-01-01 00:00:00.007')
NOT (dt <= TIMESTAMP '2024-01-01 00:00:00.006666')
dt < DATE '2024-01-02'
dt <= TIMESTAMP '2024-01-01 23:59:59.996666'
dt < TIMESTAMP '1700-01-01 00:00:00'
sdt < '2024-01-01 00:00:20'
sdt <= '2024-01-01 00:00:40'
sdt >= '2024-01-01 00:00:20'
d2 = TIMESTAMP '2024-01-01 00:00:00'
d2 <= TIMESTAMP '2024-01-01 00:00:00'
d2 > TIMESTAMP '2024-01-01 00:00:00'
d2 <> '2024-01-01 00:00:00'
d6 <= '2024-01-01 00:00:00.003333'
dto = TIMESTAMP '2024-01-01 00:00:00'
dto <= '2024-01-01 00:00:00.003333'
t7 = TIME '00:00:00'
t7 > TIME '00:00:00'
t7 <= '23:59:59.999999'
t3 = '00:00:00.007'
txt = 'a'
txt <> 'b '
PREDS
  for c in dt sdt d2 d6 dto t7 txt; do
    got=$($B run -q --format csv -c "$x SELECT k.id, t.id AS tid FROM '$out/mstime.parquet' k JOIN db.it_mstime t ON t.$c = k.$c ORDER BY k.id, tid;" 2>&1)
    want=$($B run -q --format csv -c "SELECT k.id, t.id AS tid FROM '$out/mstime.parquet' k JOIN '$out/mstime.parquet' t ON t.$c = k.$c ORDER BY k.id, tid;" 2>&1)
    [ "$got" = "$want" ] || { tbad=1; echo "  datetime: keys of $c: got $(echo $got) want $(echo $want)"; }
  done
  $B run --format csv --log-level debug -c "$x SELECT id FROM db.it_mstime WHERE dt <= '2024-01-01 00:00:00.003333' AND d2 <> TIMESTAMP '2024-01-01 00:00:01';" >"$out/mst_log.txt" 2>&1 || true
  grep -qF "[dt] <= CAST(CAST('2024-01-01 00:00:00.003000' AS DATETIME2) AS DATETIME)" "$out/mst_log.txt" || { tbad=1; echo "  datetime: the datetime bound did not descend as its tick"; }
  grep -qF "[d2] >= CAST('2024-01-01 00:00:01.000001' AS DATETIME2)" "$out/mst_log.txt" || { tbad=1; echo "  datetime: the 7-place bound did not descend to the next microsecond"; }
  $B run -q -c "$x CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_mstime\$\$);" >/dev/null 2>&1 || true
  if [ $tbad = 0 ]; then report sqlserver-datetime-exact ok; else report sqlserver-datetime-exact bad; fi
}
runs sqlserver && mstimert

# Split-parallel probe over a shared join index: the key-range lanes must produce
# exactly what the serial driver does. The split is forced by hint — basalt_it is
# three rows, far under the auto-split threshold. Lanes interleave, so both sides
# are sorted before the compare.
pgjoin() { # $1 threads, $2 output csv
  brun run -j "$1" -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$2' AS
WITH labels AS (SELECT id, name FROM 'tests/integration/seed.csv')
SELECT t.id, l.name FROM db.basalt_it t WITH (split = id, splits = 4) JOIN labels l ON t.id = l.id;"
}

# A PostgreSQL table read with no key named is cut by ctid pages, every lane under
# the snapshot one transaction exported, the read's own filter inside each range's
# query. `splits` forces it on db.it_push (3000 rows, under the automatic size); the
# lanes must answer what one lane does, into CSV and into Parquet (encoded on the
# lanes), and EXPLAIN ANALYZE must say how it read.
pgpages() { # $1 threads, $2 output
  brun run -j "$1" -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$2' AS SELECT id, qty, note FROM db.it_push WITH (splits = 4) WHERE id > 100;"
}

pgpagesum() { # $1 parquet file
  $B run -q --format csv -c "SELECT count(*) AS n, sum(id) AS s, sum(qty) AS q, max(note) AS m FROM '$1';"
}

if runs postgres; then
  if pgpages 4 "$out/pg_pages_j4.csv" && pgpages 1 "$out/pg_pages_j1.csv" &&
     pgpages 4 "$out/pg_pages_j4.parquet" && pgpages 1 "$out/pg_pages_j1.parquet"; then
    sort "$out/pg_pages_j4.csv" >"$out/pg_pages_j4.sorted"
    sort "$out/pg_pages_j1.csv" >"$out/pg_pages_j1.sorted"
    check postgres-page-ranges "$out/pg_pages_j4.sorted" "$out/pg_pages_j1.sorted"
    pgpagesum "$out/pg_pages_j4.parquet" >"$out/pg_pages_j4.sum"
    pgpagesum "$out/pg_pages_j1.parquet" >"$out/pg_pages_j1.sum"
    check postgres-page-ranges-parquet "$out/pg_pages_j4.sum" "$out/pg_pages_j1.sum"
    $B run -j 4 -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
EXPLAIN ANALYZE LOAD INTO '$out/pg_pages_x.csv' AS SELECT id FROM db.it_push WITH (splits = 4) WHERE id > 100;" >"$out/pg_pages_x.txt" 2>&1 || true
    if grep -q "4 page ranges" "$out/pg_pages_x.txt" && grep -q "once per page range: .* WHERE (\"id\" > 100)" "$out/pg_pages_x.txt"; then
      report postgres-page-ranges-explain ok
    else
      report postgres-page-ranges-explain bad; grep -E "Path:|sent:" "$out/pg_pages_x.txt" | cut -c1-200
    fi
  else
    report "postgres-page-ranges (run error)" bad
  fi

  if pgjoin 4 "$out/pg_join_j4.csv" && pgjoin 1 "$out/pg_join_j1.csv"; then
    sort "$out/pg_join_j4.csv" >"$out/pg_join_j4.sorted"
    sort "$out/pg_join_j1.csv" >"$out/pg_join_j1.sorted"
    check postgres-split-join "$out/pg_join_j4.sorted" "$out/pg_join_j1.sorted"
  else
    report "postgres-split-join (run error)" bad
  fi

  # A column pushed to the table must be the table's: `l.label` is the joined
  # side's, and so is a bare `label` the table does not have. Asking the table
  # for either — or for a column named after the qualifier `l` — is a query
  # the database refuses.
  if brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_join_cols.csv' AS
WITH labels AS (SELECT id AS lid, name AS label FROM 'tests/integration/seed.csv')
SELECT id, l.label AS a, upper(label) AS b FROM db.basalt_it t JOIN labels l ON t.id = l.lid ORDER BY id;"; then
    printf 'id,a,b\n1,alpha,ALPHA\n2,"beta, gamma","BETA, GAMMA"\n3,delta,DELTA\n' >"$out/pg_join_cols_want.csv"
    check postgres-join-projects-own-columns "$out/pg_join_cols.csv" "$out/pg_join_cols_want.csv"
  else
    report "postgres-join-projects-own-columns (run error)" bad
  fi

  # A CTE column nothing reads is still asked of the database, so one the table
  # lacks fails the run as it always did, rather than being pruned away unseen;
  # the same for an unread column of a joined database side.
  for q in "WITH c AS (SELECT id, nosuch FROM db.basalt_it) SELECT count(*) AS n FROM c;" \
           "WITH c AS (SELECT s.id, t.nosuch FROM 'tests/integration/seed.csv' s JOIN db.basalt_it t ON s.id = t.id) SELECT count(*) AS n FROM c;"; do
    if $B run -q -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
$q" >"$out/pg_unread.log" 2>&1; then
      report "postgres-unread-missing-column (ran: $q)" bad
    elif ! grep -q "nosuch" "$out/pg_unread.log"; then
      report "postgres-unread-missing-column (wrong message)" bad
      head -3 "$out/pg_unread.log"
    else
      report "postgres-unread-missing-column" ok
    fi
  done
fi

# A union under schema_from casts each branch to the named branch's types, so a
# filter descends into a branch only over columns declared alike: compared as
# varchar before the cast, '2024-01-15 00:00:00' would miss a date that matches.
# Two REPLACEs into one table at once each stage into a table of their own: the
# target ends up holding exactly one run's rows, never a mix, and neither leaves
# a staging table behind. A staging name fixed per target let the second drop and
# recreate the first's mid-load.
if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_conc; CREATE TABLE it_conc (k int, v int);" >/dev/null 2>&1
  for v in 1 2; do
    $B run -q -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO db.it_conc REPLACE AS SELECT range AS k, $v AS v FROM RANGE(300000);" >"$out/pg_conc_$v.log" 2>&1 &
  done
  wait
  got=$(pgq -c "SELECT count(*), count(DISTINCT v), min(v) = max(v) FROM it_conc;")
  left=$(pgq -c "SELECT count(*) FROM pg_tables WHERE tablename LIKE '_basalt_stage_it_conc%';")
  if [ "$got" = "300000,1,t" ] && [ "$left" = 0 ]; then
    report postgres-concurrent-replace ok
  else
    report "postgres-concurrent-replace (rows $got, staging left $left)" bad
    cat "$out/pg_conc_1.log" "$out/pg_conc_2.log" | head -4
  fi
fi

if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_ua, it_ub;
          CREATE TABLE it_ua (id int, d date);
          CREATE TABLE it_ub (id int, d varchar(30));
          INSERT INTO it_ua VALUES (1, '2024-01-15');
          INSERT INTO it_ub VALUES (2, '2024-01-15 00:00:00'), (3, '2024-01-15'), (4, '2024-02-01');" >/dev/null 2>&1
  if brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_union_canon.csv' AS
SELECT * FROM EACH TABLE OF (db.QUERY(\$\$SELECT 'it_ua', 'a' UNION ALL SELECT 'it_ub', 'b'\$\$)) AS (table_name, src)
WITH (schema_from = 'it_ua') WHERE d = '2024-01-15' ORDER BY id;"; then
    printf 'src,id,d\na,1,2024-01-15\nb,2,2024-01-15\nb,3,2024-01-15\n' >"$out/pg_union_canon_want.csv"
    check postgres-union-canon-filter "$out/pg_union_canon.csv" "$out/pg_union_canon_want.csv"
  else
    report "postgres-union-canon-filter (run error)" bad
  fi
fi

# A bare postgres `numeric` is typed decimal(38,6), but a value keeps its own
# dscale: a typed writer refuses one with digits past the column's scale rather
# than round it away, and a CAST to that scale rounds it on purpose.
if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_wide;
          CREATE TABLE it_wide (k int, n numeric);
          INSERT INTO it_wide VALUES (1, 2.5), (2, 0.0000001);" >/dev/null 2>&1
  if $B run -q -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_wide.parquet' AS SELECT k, n FROM db.public.it_wide;" >"$out/pg_wide.log" 2>&1; then
    report "postgres-decimal-write-exact (rounded silently)" bad
  elif ! grep -q 'column `n`' "$out/pg_wide.log"; then
    report "postgres-decimal-write-exact (wrong message)" bad
    head -3 "$out/pg_wide.log"
  elif brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_wide.parquet' AS SELECT k, CAST(n AS DECIMAL(38,6)) AS n FROM db.public.it_wide ORDER BY k;
LOAD INTO '$out/pg_wide.csv' AS SELECT * FROM '$out/pg_wide.parquet' ORDER BY k;"; then
    printf 'k,n\n1,2.500000\n2,0.000000\n' >"$out/pg_wide_want.csv"
    check postgres-decimal-write-exact "$out/pg_wide.csv" "$out/pg_wide_want.csv"
  else
    report "postgres-decimal-write-exact (CAST run error)" bad
  fi
fi

# A $param, a LET or a scalar subquery in the SELECT list over a database table is
# the engine's value, never a column the table is asked for.
if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_sq; CREATE TABLE it_sq (p text); INSERT INTO it_sq VALUES ('a'), ('b');" >/dev/null 2>&1
  if brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
PARAM n INT DEFAULT 7;
LOAD INTO '$out/pg_dollar.csv' AS
SELECT p, \$n AS x, (SELECT count(*) FROM db.public.it_sq WHERE p = 'a') AS hit FROM db.public.it_sq WHERE p <> 'z' ORDER BY p;"; then
    printf 'p,x,hit\na,7,1\nb,7,1\n' >"$out/pg_dollar_want.csv"
    check postgres-dollar-in-select "$out/pg_dollar.csv" "$out/pg_dollar_want.csv"
  else
    report "postgres-dollar-in-select (run error)" bad
  fi
fi

# A query read has no catalog, so a text function in its WHERE descends only once
# a zero-row probe has typed the query's columns: over text it goes to the source,
# over a date it stays in the engine, as the source's own conversion differs.
if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_qtext; CREATE TABLE it_qtext (p text, d date); INSERT INTO it_qtext VALUES ('a', '2024-01-05'), ('b', '2025-02-01');" >/dev/null 2>&1
  if $B run --log-level debug --format csv -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
SELECT p FROM db.QUERY(\$\$SELECT p, d FROM it_qtext\$\$) WHERE upper(p) = 'A';
SELECT p FROM db.QUERY(\$\$SELECT p, d FROM it_qtext\$\$) WHERE left(d, 4) = '2025';" >"$out/pg_qtext.txt" 2>&1 &&
     grep -q 'WHERE (UPPER("p") = '"'"'A'"'"')' "$out/pg_qtext.txt" && ! grep -q 'LEFT("d"' "$out/pg_qtext.txt" &&
     grep -qx 'a' "$out/pg_qtext.txt" && grep -qx 'b' "$out/pg_qtext.txt"; then
    report postgres-query-text-pushdown ok
  else
    report postgres-query-text-pushdown bad; grep -i "sql read\|error" "$out/pg_qtext.txt" | head -5
  fi
fi

# Decimal aggregates against the source's own answer. A bare postgres `numeric`
# has no typmod, so the column is typed decimal(38,6) while each value arrives at
# its own dscale — summing raw unscaled integers scaled the total by 10^4, and
# hashing (unscaled, scale) counted `1.5` and `1.50` as two distinct values.
# psql computes the expected row, so this stays honest if the engine changes.
if runs postgres; then
  pgq() { docker compose -f tests/integration/compose.yaml exec -T postgres psql -U postgres -d it -t -A -F, "$@"; }
  pgq -c "DROP TABLE IF EXISTS it_dec;
          CREATE TABLE it_dec (k int, n numeric, m numeric(12,2));
          INSERT INTO it_dec VALUES (1,1.5,1.50),(1,1.50,1.50),(1,0.001,0.10),(2,2.25,2.25);" >/dev/null 2>&1
  { echo "s,d,mn,mx,fixed";
    pgq -c "SELECT CAST(SUM(n) AS numeric(20,3)), COUNT(DISTINCT n),
                   CAST(MIN(n) AS numeric(20,3)), CAST(MAX(n) AS numeric(20,3)),
                   CAST(SUM(m) AS numeric(20,2)) FROM it_dec;"; } \
    | sed 's/[[:space:]]*$//' >"$out/pg_dec_expected.csv"
  if brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_dec.csv' AS
SELECT CAST(SUM(n) AS DECIMAL(20,3)) AS s, COUNT(DISTINCT n) AS d,
       CAST(MIN(n) AS DECIMAL(20,3)) AS mn, CAST(MAX(n) AS DECIMAL(20,3)) AS mx,
       CAST(SUM(m) AS DECIMAL(20,2)) AS fixed
FROM db.it_dec;"; then
    check postgres-decimal-aggregates "$out/pg_dec.csv" "$out/pg_dec_expected.csv"
  else
    report "postgres-decimal-aggregates (run error)" bad
  fi
fi

# PostgreSQL bytea and time. A bytea read as text kept its `\x01ff` spelling and
# a time read as text, not TIME. bytea is decoded from either `bytea_output`: the
# hex default, then escape, set on the database so basalt's next session gets it.
if runs postgres; then
  pgq -c "DROP TABLE IF EXISTS it_bytea;
          CREATE TABLE it_bytea (k int, b bytea, t time);
          INSERT INTO it_bytea VALUES (1, '\\x01ff5c', '01:02:03'),
            (2, '\\x01615c62ff', '23:59:59.999999'), (3, '', '00:00:00'), (4, NULL, NULL);" >/dev/null 2>&1
  { echo "k,b,t";
    echo "1,01FF5C,01:02:03";
    echo "2,01615C62FF,23:59:59.999999";
    echo '3,"",00:00:00';
    echo "4,,"; } >"$out/pg_bytea_expected.csv"
  for fmt in hex escape; do
    pgq -c "ALTER DATABASE it SET bytea_output = '$fmt';" >/dev/null 2>&1
    want='\x01ff5c'; [ "$fmt" = escape ] && want='\001\377\\'
    if [ "$(pgq -c "SELECT b FROM it_bytea WHERE k = 1;")" != "$want" ]; then
      report "postgres-bytea-time-$fmt (server not in $fmt output)" bad
    elif brun run -c "CREATE CONNECTION db TYPE postgres OPTIONS ($PG_OPTS);
LOAD INTO '$out/pg_bytea_$fmt.csv' AS SELECT k, hex(b) AS b, t FROM db.it_bytea ORDER BY k;"; then
      check "postgres-bytea-time-$fmt" "$out/pg_bytea_$fmt.csv" "$out/pg_bytea_expected.csv"
    else
      report "postgres-bytea-time-$fmt (run error)" bad
    fi
  done
  pgq -c "ALTER DATABASE it RESET bytea_output;" >/dev/null 2>&1
fi

# A load into an existing SQL Server table with a (max) text column or an IDENTITY
# column: INSERT BULK declared every column nvarchar(4000), which the server
# refuses for a (max) column, and kept no identity values, which it refuses for an
# IDENTITY one. Each load must land its rows whole, with the ids it brings.
if runs sqlserver; then
  msq() { docker compose -f tests/integration/compose.yaml exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P It_Passw0rd1 -C -h -1 -W -s, "$@"; }
  for def in "id bigint, v nvarchar(max)" "id bigint, v varchar(max)" "id bigint NOT NULL, v nvarchar(max)" "id bigint IDENTITY(1,1) PRIMARY KEY, v nvarchar(max)"; do
    for mode in APPEND REPLACE "UPSERT ON (id)"; do
      msq -Q "USE master; DROP TABLE IF EXISTS dbo.it_bulkcols; CREATE TABLE dbo.it_bulkcols ($def);" >/dev/null 2>&1
      if $B run -q -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.dbo.it_bulkcols $mode AS SELECT CAST(40 + range AS INT) AS id, rpad('x', 5000 + range, 'y') AS v FROM RANGE(3);" >"$out/ms_bulkcols.log" 2>&1; then
        got=$(msq -Q "SET NOCOUNT ON; SELECT STRING_AGG(CAST(id AS varchar(10)) + ':' + CAST(LEN(v) AS varchar(10)), ' ') WITHIN GROUP (ORDER BY id) FROM master.dbo.it_bulkcols;" | tr -d '\r' | head -1)
        if [ "$got" = "40:5000 41:5001 42:5002" ]; then report "sqlserver-bulk-columns [$def] $mode" ok
        else report "sqlserver-bulk-columns [$def] $mode (got $got)" bad; fi
      else
        report "sqlserver-bulk-columns [$def] $mode ($(head -1 "$out/ms_bulkcols.log"))" bad
      fi
    done
  done
  # A load that leaves the IDENTITY column out lets the table number its rows.
  if $B run -q -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.dbo.it_bulkcols APPEND AS SELECT 'z' AS v FROM RANGE(2);" >"$out/ms_bulkcols.log" 2>&1 &&
     [ "$(msq -Q "SET NOCOUNT ON; SELECT COUNT(*), MAX(id) FROM master.dbo.it_bulkcols;" | tr -d '\r' | head -1)" = "5,44" ]; then
    report sqlserver-identity-numbered ok
  else report "sqlserver-identity-numbered ($(head -1 "$out/ms_bulkcols.log"))" bad; fi
  # An UPSERT is staged by bulk and merged in by one MERGE: on lanes into a heap with
  # no index on the key (row-literal MERGE batches scanned it once each, and the
  # lanes deadlocked), and a key the rows hold twice refused with the table kept.
  msq -Q "USE master; DROP TABLE IF EXISTS dbo.it_upheap; CREATE TABLE dbo.it_upheap (id bigint, v nvarchar(20));" >/dev/null 2>&1
  if brun run -j 4 -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.dbo.it_upheap UPSERT ON (id) AS SELECT range AS id, 'a' AS v FROM RANGE(200000);" &&
     brun run -j 4 -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.dbo.it_upheap UPSERT ON (id) AS SELECT range * 2 AS id, 'b' AS v FROM RANGE(150000);"; then
    got=$(msq -Q "SET NOCOUNT ON; SELECT COUNT(*), SUM(CASE WHEN v = 'b' THEN 1 ELSE 0 END) FROM master.dbo.it_upheap;" | tr -d '\r' | head -1)
    if [ "$got" = "250000,150000" ]; then report sqlserver-upsert-staged ok; else report "sqlserver-upsert-staged (got $got)" bad; fi
  else report "sqlserver-upsert-staged (run error)" bad; fi
  $B run -q -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.dbo.it_upheap UPSERT ON (id) AS SELECT 7 AS id, 'x' AS v UNION ALL SELECT 7 AS id, 'y' AS v;" >"$out/ms_updup.log" 2>&1 || true
  got=$(msq -Q "SET NOCOUNT ON; SELECT COUNT(*) FROM master.dbo.it_upheap WHERE v IN ('x', 'y'); SELECT COUNT(*) FROM master.sys.tables WHERE name LIKE '_basalt_stage%';" | tr -d '\r' | tr '\n' ' ')
  if grep -q "the rows hold the key (id = 7) 2 times" "$out/ms_updup.log" && [ "$got" = "0 0 " ]; then report sqlserver-upsert-key-twice-refused ok
  else report "sqlserver-upsert-key-twice-refused (got $got)" bad; head -2 "$out/ms_updup.log"; fi
  # A batch longer than one TDS packet over TLS: each packet goes out as written,
  # or SQL Server drops the connection.
  long=$(printf 'x%.0s' $(seq 1 20000))
  if [ "$($B run -q --format csv -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
SELECT length(t) AS n FROM (SELECT * FROM db.QUERY(\$\$SELECT N'$long' AS t\$\$)) q;" 2>&1 | tail -1)" = 20000 ]; then
    report sqlserver-long-batch-tls ok
  else report sqlserver-long-batch-tls bad; fi
fi

# A union under schema_from sends its filter into every branch that declares the
# column as the named branch does. The cached catalog facts held each column's
# declared type in a freed arena, so a branch read after another's facts were
# computed compared garbage and was read whole (2,882 rows read to keep 1).
if runs sqlserver; then
  msq() { docker compose -f tests/integration/compose.yaml exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P It_Passw0rd1 -C -h -1 -W -s, "$@"; }
  for t in 10 20 30; do
    msq -Q "USE master; DROP TABLE IF EXISTS dbo.it_sc50$t; CREATE TABLE dbo.it_sc50$t (C5_NUM varchar(6), S_T_A_M_P_ datetime2(3) NULL);
            INSERT INTO dbo.it_sc50$t SELECT TOP 500 RIGHT('00000' + CAST(ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS varchar(6)), 6), '2024-01-01' FROM sys.all_objects;
            INSERT INTO dbo.it_sc50$t VALUES ('NEW$t', '2026-11-16 06:48:00');" >/dev/null 2>&1
  done
  if $B run -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO '$out/ms_union_stamp.csv' AS
SELECT * FROM EACH TABLE OF (db.QUERY(\$\$SELECT 'it_sc5010', '01' UNION ALL SELECT 'it_sc5020', '02' UNION ALL SELECT 'it_sc5030', '03'\$\$)) AS (table_name, emp)
WITH (schema_from = 'it_sc5010') WHERE S_T_A_M_P_ >= '2026-11-16 00:00:00' ORDER BY emp;" >"$out/ms_union_stamp.log" 2>&1 &&
     grep -qE "^Loaded 3 rows|Read 3 rows" "$out/ms_union_stamp.log"; then
    report sqlserver-union-filter-every-branch ok
  else
    report "sqlserver-union-filter-every-branch ($(grep -o 'Read [0-9,]* rows' "$out/ms_union_stamp.log" | head -1))" bad
    head -3 "$out/ms_union_stamp.log"
  fi
  # A split-parallel union into a table is one load: the summary called each branch
  # a target of its own ("Loaded 3 targets").
  if $B run -j 4 -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.it_union_sum REPLACE AS
SELECT * FROM EACH TABLE OF (db.QUERY(\$\$SELECT 'it_sc5010', '01' UNION ALL SELECT 'it_sc5020', '02' UNION ALL SELECT 'it_sc5030', '03'\$\$)) AS (table_name, emp)
WITH (schema_from = 'it_sc5010');" >"$out/ms_union_sum.log" 2>&1 &&
     grep -qE "^(Loaded 1,503 rows|Read 1,503 rows, loaded 1,503) into db.it_union_sum" "$out/ms_union_sum.log"; then
    report sqlserver-union-one-load ok
  else
    report sqlserver-union-one-load bad
    tail -2 "$out/ms_union_sum.log"
  fi
fi

# SQL Server money and time. `money` is a scaled integer of ten-thousandths sent
# high word first, not a float — decoding it as one turned -0.0001 into NaN — and
# the fixed-length forms (money NOT NULL) were missing from the type switch
# entirely. `time(n)` was read as CP1252 text, so it came back as mojibake.
if runs sqlserver; then
  docker compose -f tests/integration/compose.yaml exec -T mssql /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -P It_Passw0rd1 -C -Q \
    "USE master; DROP TABLE IF EXISTS dbo.it_money;
     CREATE TABLE dbo.it_money (k int, a money NULL, b smallmoney NULL,
                                c money NOT NULL, f smallmoney NOT NULL,
                                t0 time(0) NULL, t7 time(7) NULL);
GO
     INSERT INTO dbo.it_money VALUES
       (1, -0.0001, -0.0001, 1.0000, 2.5000, '12:00:00', '23:59:59.9999999'),
       (2, 922337203685477.5807, 214748.3647, -214748.3648, -2.5000, '00:00:00', '00:00:00.0000001'),
       (3, NULL, NULL, 0.0000, 0.0000, NULL, NULL);" >/dev/null 2>&1
  { echo "k,a,b,c,f,t0,t7";
    echo "1,-0.0001,-0.0001,1.0000,2.5000,12:00:00,23:59:59.999999";
    echo "2,922337203685477.5807,214748.3647,-214748.3648,-2.5000,00:00:00,00:00:00";
    echo "3,,,0.0000,0.0000,,"; } >"$out/mssql_money_expected.csv"
  if brun run -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO '$out/mssql_money.csv' AS SELECT * FROM db.it_money ORDER BY k;"; then
    check sqlserver-money-time "$out/mssql_money.csv" "$out/mssql_money_expected.csv"
  else
    report "sqlserver-money-time (run error)" bad
  fi

  # Non-BMP text. UCS-2 sends it as a surrogate PAIR; the reader encoded each
  # half on its own, which UTF-8 rejects, so every emoji came back as `??` even
  # though the writer had always paired them — an asymmetric, silent round-trip.
  # Written by basalt and read back by basalt, so both halves are on trial.
  printf 'k,s\n1,a\xf0\x9f\x98\x80b\n2,h\xc3\xa9llo\n3,\xf0\x9d\x84\x9e\xf0\x9d\x95\x8f\n' >"$out/mssql_uni.csv"
  if brun run -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO db.it_uni REPLACE AS SELECT * FROM '$out/mssql_uni.csv';" &&
     brun run -c "CREATE CONNECTION db TYPE sqlserver OPTIONS ($MSSQL_OPTS);
LOAD INTO '$out/mssql_uni_out.csv' AS SELECT k, s FROM db.it_uni ORDER BY k;"; then
    check sqlserver-unicode "$out/mssql_uni_out.csv" "$out/mssql_uni.csv"
  else
    report "sqlserver-unicode (run error)" bad
  fi
fi

# Volume: ~7MB encoded (300k rows, nulls every 10th val) — crosses the 4MB
# segment boundary, so each bulk sink commits and count-verifies 2+ segments,
# and the Azure writer stages more than one block.
volcsv="$out/vol.csv"
{ echo "id,name,val"; awk 'BEGIN{for(i=1;i<=300000;i++) printf "%d,name_%d,%s\n", i, i, (i%10==0 ? "" : i*3)}'; } > "$volcsv"
brun run -c "LOAD INTO '$out/vol_expected.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM '$volcsv';"

runs mysql     && volrt mysql     "$MYSQL_OPTS"
runs postgres  && volrt postgres  "$PG_OPTS"
runs sqlserver && volrt sqlserver "$MSSQL_OPTS"

# MySQL over TLS: the only path through the vendored tls_client. A round trip, the
# bulk LOAD DATA volume, and the session's cipher, so a silent plaintext fallback fails.
if runs mysql; then
  tdecl="CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS, tls = 'insecure');"
  if brun run -c "$tdecl
LOAD INTO db.basalt_it_tls REPLACE AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$tdecl
LOAD INTO '$out/mysql_tls.csv' AS SELECT * FROM db.basalt_it_tls ORDER BY id;"; then
    check mysql-tls "$out/mysql_tls.csv" tests/integration/expected.csv
  else
    report "mysql-tls (run error)" bad
  fi
  if brun run -c "$tdecl
LOAD INTO db.basalt_vol_tls REPLACE AS SELECT * FROM '$volcsv';" &&
     brun run -c "$tdecl
LOAD INTO '$out/vol_mysql_tls.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM db.basalt_vol_tls;"; then
    check mysql-tls-volume "$out/vol_mysql_tls.csv" "$out/vol_expected.csv"
  else
    report "mysql-tls-volume (run error)" bad
  fi
  if brun run -c "$tdecl
LOAD INTO '$out/mysql_tls_cipher.csv' AS SELECT * FROM db.QUERY(\$\$SHOW SESSION STATUS LIKE 'Ssl_cipher'\$\$);" &&
     grep -q 'Ssl_cipher,.\+' "$out/mysql_tls_cipher.csv"; then
    report mysql-tls-cipher ok
  else
    report "mysql-tls-cipher (no TLS cipher on the session)" bad
    cat "$out/mysql_tls_cipher.csv" 2>/dev/null | head -3
  fi
fi

# A value over 16 MB does not fit one MySQL packet; the server splits it and the
# client must glue the run back together. `readPacket` took only the first
# packet, so the query failed *and* left the continuations queued — every later
# read on that connection was one packet out of step. The second statement runs
# on the same connection and is the desync half of the check.
if runs mysql; then
  docker exec it-mysql-1 mysql -uroot -pit it -e "
    DROP TABLE IF EXISTS basalt_big;
    CREATE TABLE basalt_big (id INT, v LONGTEXT);
    INSERT INTO basalt_big VALUES (1, CONCAT('A', REPEAT('x', 19999998), 'Z'));" >/dev/null 2>&1
  if brun run -c "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);
LOAD INTO '$out/mysql_big.csv' AS
SELECT id, LENGTH(v) AS n, SUBSTR(v, 1, 1) AS a, SUBSTR(v, 20000000, 1) AS z FROM db.basalt_big;
LOAD INTO '$out/mysql_after.csv' AS SELECT * FROM db.basalt_it ORDER BY id;"; then
    { echo "id,n,a,z"; echo "1,20000000,A,Z"; } >"$out/mysql_big_expected.csv"
    check mysql-large-packet "$out/mysql_big.csv" "$out/mysql_big_expected.csv"
    check mysql-large-packet-no-desync "$out/mysql_after.csv" tests/integration/expected.csv
  else
    report "mysql-large-packet (run error)" bad
  fi
fi

# MySQL converts a TIMESTAMP from and to the session's time zone. With the server
# defaulting to +05:00, a session left in it read 12:00 UTC as 17:00 and stored a
# loaded 12:00 as 07:00 UTC; basalt's sessions run in UTC, as PostgreSQL's do.
if runs mysql; then
  docker exec it-mysql-1 mysql -uroot -pit it -e "
    SET GLOBAL time_zone = '+05:00';
    SET time_zone = '+00:00';
    DROP TABLE IF EXISTS basalt_tz;
    CREATE TABLE basalt_tz (id INT, ts TIMESTAMP NULL);
    INSERT INTO basalt_tz VALUES (1, '2024-01-01 12:00:00');" >/dev/null 2>&1
  if brun run -c "CREATE CONNECTION db TYPE mysql OPTIONS ($MYSQL_OPTS);
LOAD INTO '$out/mysql_tz.csv' AS SELECT * FROM db.basalt_tz ORDER BY id;
LOAD INTO db.basalt_tz APPEND AS SELECT 2 AS id, CAST('2024-01-01 12:00:00' AS TIMESTAMP) AS ts;"; then
    { echo "id,ts"; echo "1,2024-01-01 12:00:00"; } >"$out/mysql_tz_expected.csv"
    check mysql-timestamp-utc-read "$out/mysql_tz.csv" "$out/mysql_tz_expected.csv"
    if docker exec it-mysql-1 mysql -uroot -pit it -N -e "SET time_zone = '+00:00'; SELECT ts FROM basalt_tz WHERE id = 2;" 2>/dev/null | grep -qx '2024-01-01 12:00:00'; then
      report mysql-timestamp-utc-write ok
    else
      report mysql-timestamp-utc-write bad
    fi
  else
    report "mysql-timestamp-utc (run error)" bad
  fi
  docker exec it-mysql-1 mysql -uroot -pit -e "SET GLOBAL time_zone = 'SYSTEM';" >/dev/null 2>&1
fi

# StarRocks: write via stream load, read back through its MySQL-protocol FE.
# Reads over Arrow Flight SQL (`arrow_flight_port`): the seed table as the MySQL
# read gives it, and 300,000 rows (many DATA frames and window updates) landed in
# Parquet whole; $4, when given, is SQL run first (a StarRocks session setting).
flightread() { # $1 label, $2 the Flight connection, $3 its MySQL twin (writes the big table), $4 setup SQL
  local l="$1"
  if [ -n "${4:-}" ]; then brun run -c "$3 CALL execute_on('$(conn_name "$3")', \$\$$4\$\$);" >/dev/null 2>&1 || true; fi
  if brun run -c "$2 LOAD INTO '$out/${l}_flight.csv' AS SELECT * FROM $(conn_name "$2").basalt_it ORDER BY id;"; then
    check "$l-flight-read" "$out/${l}_flight.csv" tests/integration/expected.csv
  else
    report "$l-flight-read (run error)" bad
  fi
  printf 'n,s,d\n300000,44999850000,300000\n' >"$out/${l}_flight_big_want.csv"
  if brun run -c "$3 LOAD INTO $(conn_name "$3").flight_big REPLACE AS SELECT range AS id, 'r' || range AS s FROM range(300000);" &&
     brun run -j 4 -c "$2 LOAD INTO '$out/${l}_flight_big.parquet' AS SELECT * FROM $(conn_name "$2").flight_big;" &&
     brun run -c "LOAD INTO '$out/${l}_flight_big.csv' AS SELECT count(*) AS n, sum(id) AS s, count(DISTINCT s) AS d FROM '$out/${l}_flight_big.parquet';"; then
    check "$l-flight-big" "$out/${l}_flight_big.csv" "$out/${l}_flight_big_want.csv"
  else
    report "$l-flight-big (run error)" bad
  fi
}

# The name a `CREATE CONNECTION <name> TYPE ...` declares.
conn_name() { sed -E 's/^CREATE CONNECTION ([a-z_0-9]+) .*/\1/' <<<"$1"; }

if runs starrocks; then
  if brun run -c "CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');
LOAD INTO sr.basalt_it REPLACE AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "CREATE CONNECTION fe TYPE mysql OPTIONS (host = '127.0.0.1', port = 39030, user = 'root', password = '', database = 'it');
LOAD INTO '$out/starrocks.csv' AS SELECT * FROM fe.basalt_it ORDER BY id;"; then
    check starrocks "$out/starrocks.csv" tests/integration/expected.csv
  else
    report "starrocks (run error)" bad
  fi

  SRM="CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');"
  SRF="CREATE CONNECTION sf TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, arrow_flight_port = 9408, database = 'it', user = 'root', password = '');"
  flightread starrocks "$SRF" "$SRM"
  flightread starrocks-be "$SRF" "$SRM" "SET GLOBAL arrow_flight_proxy_enabled = false"
  brun run -c "$SRM CALL execute_on('sr', \$\$SET GLOBAL arrow_flight_proxy_enabled = true\$\$);" >/dev/null 2>&1 || true

  # Flight under TLS through the nginx front (`flighttls`). The FE names its own
  # cleartext port for the rows, which `tls` refuses, naming it, until
  # arrow_flight_proxy points at the front; then `require` (the front's CA given)
  # and `insecure` read the seed table, and a cleartext connection to the FE
  # reaches the front's grpc+tls:// place over verified TLS.
  docker cp it-flighttls-1:/pki/ca.pem "$out/flight_ca.pem" >/dev/null
  if BASALT_CA_BUNDLE="$out/flight_ca.pem" $B run -q -c "CREATE CONNECTION st TYPE starrocks OPTIONS (fe_host = 'localhost', fe_port = 39030, arrow_flight_port = 39443, tls = 'require', database = 'it', user = 'root', password = '');
LOAD INTO '$out/flight_tls_clear.csv' AS SELECT * FROM st.basalt_it;" >"$out/flight_tls_clear.log" 2>&1; then
    report "starrocks-flight-tls-cleartext-place (expected refusal, got success)" bad
  elif grep -q "in cleartext" "$out/flight_tls_clear.log"; then
    report starrocks-flight-tls-cleartext-place ok
  else
    report "starrocks-flight-tls-cleartext-place (wrong error)" bad
    tail -3 "$out/flight_tls_clear.log"
  fi
  brun run -c "$SRM CALL execute_on('sr', \$\$SET GLOBAL arrow_flight_proxy = 'grpcs://localhost:39443'\$\$);" >/dev/null 2>&1 || true
  for mode in require insecure; do
    if BASALT_CA_BUNDLE="$out/flight_ca.pem" brun run -c "CREATE CONNECTION st TYPE starrocks OPTIONS (fe_host = 'localhost', fe_port = 39030, arrow_flight_port = 39443, tls = '$mode', database = 'it', user = 'root', password = '');
LOAD INTO '$out/flight_tls_$mode.csv' AS SELECT * FROM st.basalt_it ORDER BY id;"; then
      check "starrocks-flight-tls-$mode" "$out/flight_tls_$mode.csv" tests/integration/expected.csv
    else
      report "starrocks-flight-tls-$mode (run error)" bad
    fi
  done
  if BASALT_CA_BUNDLE="$out/flight_ca.pem" brun run -c "$SRF LOAD INTO '$out/flight_tls_place.csv' AS SELECT * FROM sf.basalt_it ORDER BY id;"; then
    check starrocks-flight-tls-place "$out/flight_tls_place.csv" tests/integration/expected.csv
  else
    report "starrocks-flight-tls-place (run error)" bad
  fi
  brun run -c "$SRM CALL execute_on('sr', \$\$SET GLOBAL arrow_flight_proxy = ''\$\$);" >/dev/null 2>&1 || true

  if brun run -c "CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, database = 'it', user = 'root', password = '', connect_timeout = 30, query_timeout = 600);
LOAD INTO '$out/timeout_starrocks.csv' AS SELECT id FROM sr.basalt_it ORDER BY id LIMIT 1;"; then
    report starrocks-timeouts ok
  else
    report starrocks-timeouts bad
  fi

  # `\N` is the Stream Load null marker and StarRocks CSV has no escape for it —
  # `enclose` does not exempt the field and backslashes are never unescaped — so
  # a value of exactly those two bytes used to land as NULL. It must fail the
  # load instead. `\N` inside a longer value is ordinary data and must survive.
  SR_CONN="CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');"
  printf 'id,s\n1,\\N\n' > "$out/sr_marker.csv"
  printf 'id,s\n2,a\\Nb\n' > "$out/sr_embedded.csv"
  printf 'id,s\n2,a\\Nb\n' > "$out/sr_embedded_expected.csv"
  if $B run -q -c "$SR_CONN
LOAD INTO sr.it_nullmark REPLACE AS SELECT * FROM '$out/sr_marker.csv';" >"$out/sr_marker.log" 2>&1; then
    report "starrocks-null-marker (a literal \\N was accepted)" bad
  elif ! grep -q "StreamLoadNullMarkerInData" "$out/sr_marker.log"; then
    report "starrocks-null-marker (wrong message)" bad
    head -3 "$out/sr_marker.log"
  elif brun run -c "$SR_CONN
LOAD INTO sr.it_nullmark2 REPLACE AS SELECT * FROM '$out/sr_embedded.csv';" &&
       brun run -c "CREATE CONNECTION fe TYPE mysql OPTIONS (host = '127.0.0.1', port = 39030, user = 'root', password = '', database = 'it');
LOAD INTO '$out/sr_embedded_out.csv' AS SELECT id, s FROM fe.it_nullmark2 ORDER BY id;"; then
    check starrocks-null-marker "$out/sr_embedded_out.csv" "$out/sr_embedded_expected.csv"
  else
    report "starrocks-null-marker (run error)" bad
  fi

  # StarRocks loads non-strict unless told, so a value too long for its VARCHAR
  # column used to land as NULL. The load must fail and leave the table empty.
  $B run -q -c "$SR_CONN SELECT * FROM sr.QUERY(\$\$DROP TABLE IF EXISTS it_strict\$\$);" >/dev/null 2>&1
  $B run -q -c "$SR_CONN SELECT * FROM sr.QUERY(\$\$CREATE TABLE it_strict (id INT, s VARCHAR(5)) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num' = '1')\$\$);" >/dev/null 2>&1
  if $B run -q -c "$SR_CONN
LOAD INTO sr.it_strict APPEND AS SELECT 1 AS id, 'abcdefgh' AS s;" >"$out/sr_strict.log" 2>&1; then
    report "starrocks-strict (a too-long value loaded)" bad
  elif [ "$($B run --format csv -q -c "$SR_CONN SELECT count(*) AS n FROM sr.it_strict;" 2>&1 | tail -1)" != 0 ]; then
    report "starrocks-strict (rows landed)" bad
  else
    report "starrocks-strict" ok
  fi

  # REPLACE truncates the table first whether or not `auto_create` may create it;
  # with `auto_create = false` the TRUNCATE was skipped and REPLACE appended.
  $B run -q -c "$SR_CONN LOAD INTO sr.it_replace_nc REPLACE AS SELECT * FROM RANGE(3);" >/dev/null 2>&1
  if brun run -c "CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '', auto_create = false);
LOAD INTO sr.it_replace_nc REPLACE AS SELECT 7 AS range;"; then
    n=$($B run --format csv -q -c "$SR_CONN SELECT count(*) AS n FROM sr.it_replace_nc;" 2>&1 | tail -1)
    if [ "$n" = 1 ]; then report starrocks-replace-no-autocreate ok; else report "starrocks-replace-no-autocreate ($n rows, not 1)" bad; fi
  else
    report "starrocks-replace-no-autocreate (run error)" bad
  fi

  # read back through a starrocks connection, so the starrocks dialect renders it
  topnrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "db.it_topn"
  paramrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');"
  collrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "db.it_coll"
  trimrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "db.it_trim" "REGEXP_REPLACE("
  pushrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "db.it_push"
  upsertkeyrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');"
  changesrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '', load_size = '2KB');"
  olapdmlrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 2"
  boolrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" "db.it_bool" lossy
  catalogrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" it
  embrt starrocks "CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');" array_length

  # A table basalt creates holds a list column as a native ARRAY of its element type.
  SR_CONN="CREATE CONNECTION db TYPE starrocks OPTIONS (fe_host = '127.0.0.1', fe_port = 39030, be_url = 'http://127.0.0.1:38040', database = 'it', user = 'root', password = '');"
  $B run -q -c "$SR_CONN CALL execute_on('db', \$\$DROP TABLE IF EXISTS it_arr\$\$);" >/dev/null 2>&1 || true
  printf 'id,k,v\n1,0,1.5\n1,1,2.5\n2,0,-1\n' >"$out/sr_arr.csv"
  printf 'id,n,s,t\n1,2,4.0,ARRAY<DOUBLE>\n2,1,-1.0,ARRAY<DOUBLE>\n' >"$out/sr_arr_expected.csv"
  if brun run -c "$SR_CONN
LOAD INTO db.it_arr AS SELECT id, array_agg(CAST(v AS DOUBLE) ORDER BY k) AS emb FROM '$out/sr_arr.csv' GROUP BY id;" &&
     brun run -c "$SR_CONN
LOAD INTO '$out/sr_arr_out.csv' AS SELECT * FROM db.QUERY(\$\$SELECT a.id, array_length(a.emb) AS n, CAST(array_sum(a.emb) AS DECIMAL(10,1)) AS s, upper(c.COLUMN_TYPE) AS t FROM it_arr a, information_schema.columns c WHERE c.TABLE_SCHEMA = 'it' AND c.TABLE_NAME = 'it_arr' AND c.COLUMN_NAME = 'emb' ORDER BY a.id\$\$);"; then
    check starrocks-array-ddl "$out/sr_arr_out.csv" "$out/sr_arr_expected.csv"
  else
    report "starrocks-array-ddl (run error)" bad
  fi
fi

# DELETE, UPDATE and INSERT on a CSV, a Parquet and an Excel file under the remote
# folder $2 (through the connection $3 declares, if any), read back against the same
# changes made to local files.
dmlops() { echo "DELETE FROM '$1' WHERE id = 1; UPDATE '$1' SET name = upper(name), val = val + 1 WHERE id = 3; INSERT INTO '$1' SELECT 99 AS id, 'novo' AS name;"; }
filedml() { # $1 label, $2 the remote folder, ending `/`, $3 a connection statement or empty
  local f ext got want c=${3-}
  for f in dml.csv dml.parquet dml.xlsx; do
    ext=${f#*.}
    got="$out/$1_dml_${ext}_got.csv"
    want="$out/$1_dml_${ext}_want.csv"
    if brun run -c "$c LOAD INTO '$2$f' AS SELECT * FROM 'tests/integration/seed.csv';" &&
       brun run -c "LOAD INTO '$out/$1_$f' AS SELECT * FROM 'tests/integration/seed.csv';" &&
       brun run -c "$c $(dmlops "$2$f")" &&
       brun run -c "$(dmlops "$out/$1_$f")" &&
       brun run -c "$c LOAD INTO '$got' AS SELECT * FROM '$2$f';" &&
       brun run -c "LOAD INTO '$want' AS SELECT * FROM '$out/$1_$f';"; then
      check "$1-file-dml-$ext" "$got" "$want"
    else
      report "$1-file-dml-$ext (run error)" bad
    fi
  done
  # a second sheet loaded into the remote workbook keeps the first, read back as a
  # local workbook written the same way reads
  if brun run -c "$c LOAD INTO '$2sheets.xlsx' WITH (sheet = 'Um') AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$c LOAD INTO '$2sheets.xlsx' WITH (sheet = 'Dois') AS SELECT 7 AS n;" &&
     brun run -c "LOAD INTO '$out/$1_sheets.xlsx' WITH (sheet = 'Um') AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$c LOAD INTO '$out/$1_sheets_got.csv' AS SELECT * FROM '$2sheets.xlsx' WITH (sheet = 'Um');" &&
     brun run -c "LOAD INTO '$out/$1_sheets_want.csv' AS SELECT * FROM '$out/$1_sheets.xlsx' WITH (sheet = 'Um');"; then
    if [ "$($B run --format csv -q -c "$c SELECT n FROM '$2sheets.xlsx' WITH (sheet = 'Dois');" 2>&1 | tail -1)" = 7 ]; then
      check "$1-xlsx-second-sheet" "$out/$1_sheets_got.csv" "$out/$1_sheets_want.csv"
    else
      report "$1-xlsx-second-sheet (sheet Dois not read back)" bad
    fi
  else
    report "$1-xlsx-second-sheet (run error)" bad
  fi
}

# SFTP: an OpenSSH server, reached with a password and with an Ed25519 key, its
# host keys taken from the container itself rather than trusted on first connect.
if runs sftp; then
  SC=it-sftp-1
  docker exec $SC sh -c 'cat /config/ssh_host_keys/*.pub' | awk '{print "[127.0.0.1]:42222 "$1" "$2}' >"$out/known_hosts"
  # the server rekeys every megabyte, so the larger files cross several key exchanges,
  # and takes only the post-quantum hybrid key exchange, so every case goes through it
  docker exec $SC sh -c 'printf "RekeyLimit 1M\nKexAlgorithms mlkem768x25519-sha256\n" | cat - /config/sshd/sshd_config > /tmp/c && cp /tmp/c /config/sshd/sshd_config'
  docker restart $SC >/dev/null
  for _ in $(seq 1 30); do docker exec $SC pgrep -f sshd >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  docker exec $SC sh -c 'mkdir -p /config/in/parts /config/out && chown -R 1000:1000 /config/in /config/out'
  docker cp tests/integration/seed.csv $SC:/config/in/seed.csv
  docker cp src/format/testdata/openpyxl.xlsx $SC:/config/in/book.xlsx
  printf 'id,v\n1,a\n' | docker exec -i $SC sh -c 'cat > /config/in/parts/p2.csv'
  printf 'id,v\n0,z\n' | docker exec -i $SC sh -c 'cat > /config/in/parts/p1.csv'
  # a folder read skips what is not a CSV
  head -c 4096 /dev/urandom | docker exec -i $SC sh -c 'cat > /config/in/parts/logo.png'
  docker exec $SC sh -c 'chown -R 1000:1000 /config/in'
  PW="CREATE CONNECTION box TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', password = 'it', known_hosts = '$out/known_hosts');"
  KEY="CREATE CONNECTION box TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', key_file = '$keydir/id_ed25519', known_hosts = '$out/known_hosts');"

  # a CSV read with a password, the same through a key
  if brun run -c "$PW LOAD INTO '$out/sftp_pw.csv' AS SELECT * FROM 'sftp://box/~/in/seed.csv' ORDER BY id;" &&
     brun run -c "$KEY LOAD INTO '$out/sftp_key.csv' AS SELECT * FROM 'sftp://box/~/in/seed.csv' ORDER BY id;"; then
    check sftp-password "$out/sftp_pw.csv" tests/integration/expected.csv
    check sftp-key "$out/sftp_key.csv" tests/integration/expected.csv
  else
    report "sftp (run error)" bad
  fi

  # Parquet written through a .part and read back by range, past several rekeys
  awk 'BEGIN{print "id,name,val"; for(i=1;i<=200000;i++) printf "%d,name_%d,%d\n", i, i, i*7}' >"$out/sftp_big.csv"
  if brun run -c "$KEY LOAD INTO 'sftp://box/~/out/big.parquet' AS SELECT * FROM '$out/sftp_big.csv';" &&
     brun run -c "$KEY LOAD INTO '$out/sftp_big_got.csv' AS SELECT COUNT(*) AS n, SUM(val) AS s FROM 'sftp://box/~/out/big.parquet';"; then
    brun run -c "LOAD INTO '$out/sftp_big_want.csv' AS SELECT COUNT(*) AS n, SUM(val) AS s FROM '$out/sftp_big.csv';"
    check sftp-parquet-roundtrip "$out/sftp_big_got.csv" "$out/sftp_big_want.csv"
  else
    report "sftp-parquet-roundtrip (run error)" bad
  fi

  # an Excel workbook, read through the zip by range; a folder, files in name order
  if brun run -c "$KEY LOAD INTO '$out/sftp_xlsx.csv' AS SELECT codigo, qtd FROM 'sftp://box/~/in/book.xlsx' WITH (sheet = 'Notas', range = 'A3:B5');" &&
     brun run -c "$KEY LOAD INTO '$out/sftp_dir.csv' AS SELECT * FROM 'sftp://box/~/in/parts/';"; then
    printf 'codigo,qtd\nx1,5\nx2,7\n' >"$out/sftp_xlsx_want.csv"
    printf 'id,v\n0,z\n1,a\n' >"$out/sftp_dir_want.csv"
    check sftp-xlsx "$out/sftp_xlsx.csv" "$out/sftp_xlsx_want.csv"
    check sftp-folder "$out/sftp_dir.csv" "$out/sftp_dir_want.csv"
  else
    report "sftp-xlsx-folder (run error)" bad
  fi

  # a failed load takes its .part back and leaves no target
  $B run -q -c "$KEY LOAD INTO 'sftp://box/~/out/bad.csv' AS SELECT CAST(name AS INT) AS x FROM 'tests/integration/seed.csv';" >/dev/null 2>&1 || true
  if docker exec $SC sh -c 'ls /config/out' | grep -q "bad"; then report "sftp-aborted-load-leaves-nothing" bad; else report "sftp-aborted-load-leaves-nothing" ok; fi

  # an unknown host is refused with its fingerprint; a wrong pin is a changed key
  $B run -q -c "CREATE CONNECTION box TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', password = 'it', known_hosts = '/dev/null'); SELECT * FROM 'sftp://box/~/in/seed.csv';" >"$out/sftp_unknown.txt" 2>&1 || true
  if grep -q "not in known_hosts: ssh-ed25519 SHA256:" "$out/sftp_unknown.txt"; then report "sftp-unknown-host-refused" ok; else report "sftp-unknown-host-refused" bad; cat "$out/sftp_unknown.txt"; fi
  $B run -q -c "CREATE CONNECTION box TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', password = 'it', host_key = 'SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'); SELECT * FROM 'sftp://box/~/in/seed.csv';" >"$out/sftp_pin.txt" 2>&1 || true
  if grep -q "SshHostKeyChanged" "$out/sftp_pin.txt"; then report "sftp-changed-key-refused" ok; else report "sftp-changed-key-refused" bad; cat "$out/sftp_pin.txt"; fi

  # a folder of Parquet, nested as Spark writes it, with a marker file beside the data
  docker exec $SC sh -c 'mkdir -p /config/out/pq/day=2 /config/out/pq/_temporary && chown -R 1000:1000 /config/out'
  if brun run -c "$KEY LOAD INTO 'sftp://box/~/out/pq/part-0.parquet' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "$KEY LOAD INTO 'sftp://box/~/out/pq/day=2/part-1.parquet' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "$KEY LOAD INTO 'sftp://box/~/out/pq/_temporary/x.csv' AS SELECT 1 AS done;" &&
     brun run -c "$KEY LOAD INTO '$out/sftp_pq_dir.csv' AS SELECT * FROM 'sftp://box/~/out/pq/' ORDER BY id;"; then
    check sftp-parquet-folder "$out/sftp_pq_dir.csv" tests/integration/expected.csv
  else report "sftp-parquet-folder (run error)" bad; fi
  # the same folder folded in parallel, a file per lane, against the local file
  if $B run -j 4 --log-level debug -c "$KEY LOAD INTO '$out/sftp_pq_agg.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s FROM 'sftp://box/~/out/pq/';" 2>"$out/sftp_pq_agg.log" &&
     grep -q "parallel aggregate: fold" "$out/sftp_pq_agg.log"; then
    brun run -c "LOAD INTO '$out/sftp_pq_agg_want.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s FROM 'tests/integration/seed.csv';"
    check sftp-parquet-folder-parallel "$out/sftp_pq_agg.csv" "$out/sftp_pq_agg_want.csv"
  else report "sftp-parquet-folder-parallel (run error or not parallel)" bad; cat "$out/sftp_pq_agg.log"; fi
  # a file whose columns differ fails the read by name, though a lane found it
  brun run -c "$KEY LOAD INTO 'sftp://box/~/out/pq/zz.parquet' AS SELECT 'x' AS other;" >/dev/null
  $B run -q -j 4 -c "$KEY SELECT * FROM 'sftp://box/~/out/pq/';" >"$out/sftp_pq_bad.txt" 2>&1 || true
  if grep -q "zz.parquet. in folder .* does not match" "$out/sftp_pq_bad.txt"; then report "sftp-parquet-folder-mismatch-named" ok
  else report "sftp-parquet-folder-mismatch-named" bad; cat "$out/sftp_pq_bad.txt"; fi

  # a rename that cannot happen (the target is a folder) fails the load and leaves no .part
  docker exec $SC sh -c 'mkdir -p /config/out/isdir/x && chown -R 1000:1000 /config/out'
  if $B run -q -c "$KEY LOAD INTO 'sftp://box/~/out/isdir' AS SELECT * FROM 'tests/integration/seed.csv';" >/dev/null 2>&1 ||
     docker exec $SC sh -c 'ls /config/out' | grep -q 'isdir\..*part$'; then
    report "sftp-failed-rename-leaves-nothing" bad
  else report "sftp-failed-rename-leaves-nothing" ok; fi
  filedml sftp "sftp://box/~/out/" "$KEY"

  # a second connection to the same server with a wrong pin is refused, not handed the first one's session
  $B run -q -c "$PW CREATE CONNECTION pinned TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', password = 'it', host_key = 'SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA');
SELECT COUNT(*) FROM 'sftp://box/~/in/seed.csv'; SELECT COUNT(*) FROM 'sftp://pinned/~/in/seed.csv';" >"$out/sftp_pool.txt" 2>&1 || true
  if grep -q "SshHostKeyChanged" "$out/sftp_pool.txt"; then report "sftp-pool-keeps-trust-apart" ok; else report "sftp-pool-keeps-trust-apart" bad; cat "$out/sftp_pool.txt"; fi

  # known_hosts with only the server's ECDSA key: that is the key asked for; a passphrase-protected key logs in
  grep ecdsa-sha2-nistp256 "$out/known_hosts" >"$out/known_hosts_ecdsa"
  docker exec -i $SC sh -c 'cat >> /config/.ssh/authorized_keys' <"$keydir/id_pp.pub"
  if brun run -c "CREATE CONNECTION box TYPE sftp OPTIONS (host = '127.0.0.1', port = 42222, user = 'basalt', key_file = '$keydir/id_pp', key_passphrase = 'it-pp', known_hosts = '$out/known_hosts_ecdsa');
LOAD INTO '$out/sftp_ecdsa.csv' AS SELECT * FROM 'sftp://box/~/in/seed.csv' ORDER BY id;"; then
    check sftp-ecdsa-host-passphrase-key "$out/sftp_ecdsa.csv" tests/integration/expected.csv
  else report "sftp-ecdsa-host-passphrase-key (run error)" bad; fi

  # keyboard-interactive only, over AES-CTR with HMAC and the server's RSA host key
  docker exec $SC sh -c 'printf "PasswordAuthentication no\nKbdInteractiveAuthentication yes\nCiphers aes128-ctr\nMACs hmac-sha2-256\nHostKeyAlgorithms rsa-sha2-512\n" | cat - /config/sshd/sshd_config > /tmp/c && cp /tmp/c /config/sshd/sshd_config'
  docker restart $SC >/dev/null
  for _ in $(seq 1 30); do docker exec $SC pgrep -f sshd >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  if brun run -c "$PW LOAD INTO '$out/sftp_kbd.csv' AS SELECT * FROM 'sftp://box/~/in/seed.csv' ORDER BY id;"; then
    check sftp-kbd-interactive-ctr-rsa "$out/sftp_kbd.csv" tests/integration/expected.csv
  else report "sftp-kbd-interactive-ctr-rsa (run error)" bad; fi

  # a server without the post-quantum hybrid (OpenSSH before 9.9) gets classical curve25519
  docker exec $SC sh -c 'printf "KexAlgorithms curve25519-sha256\n" | cat - /config/sshd/sshd_config > /tmp/c && cp /tmp/c /config/sshd/sshd_config'
  docker restart $SC >/dev/null
  for _ in $(seq 1 30); do docker exec $SC pgrep -f sshd >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  if brun run -c "$PW LOAD INTO '$out/sftp_classical.csv' AS SELECT * FROM 'sftp://box/~/in/seed.csv' ORDER BY id;"; then
    check sftp-classical-kex-fallback "$out/sftp_classical.csv" tests/integration/expected.csv
  else report "sftp-classical-kex-fallback (run error)" bad; fi
fi

# Samba with signing mandatory: a CSV and a 200k-row Parquet round trip, a folder,
# an Excel workbook, an aborted load, and the failures named.
if runs smb; then
  SMB="CREATE CONNECTION box TYPE smb OPTIONS (host = '127.0.0.1', port = 44445, user = 'basalt', password = 'it');"
  docker exec it-smb-1 sh -c 'rm -rf /share/* && mkdir -p /share/folder/sub /share/folder/_skip && chown -R basalt /share'
  if brun run -c "$SMB LOAD INTO 'smb://box/data/seed.csv' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$SMB LOAD INTO '$out/smb_rt.csv' AS SELECT * FROM 'smb://box/data/seed.csv' ORDER BY id;"; then
    check smb-csv-roundtrip "$out/smb_rt.csv" tests/integration/expected.csv
  else
    report "smb-csv-roundtrip (run error)" bad
  fi

  awk 'BEGIN{print "id,name,val"; for(i=1;i<=200000;i++) printf "%d,name_%d,%d\n", i, i, i*7}' >"$out/smb_big.csv"
  if brun run -c "$SMB LOAD INTO 'smb://box/data/big.parquet' AS SELECT * FROM '$out/smb_big.csv';" &&
     brun run -c "$SMB LOAD INTO '$out/smb_big_got.csv' AS SELECT COUNT(*) AS n, SUM(val) AS s FROM 'smb://box/data/big.parquet';"; then
    brun run -c "LOAD INTO '$out/smb_big_want.csv' AS SELECT COUNT(*) AS n, SUM(val) AS s FROM '$out/smb_big.csv';"
    check smb-parquet-roundtrip "$out/smb_big_got.csv" "$out/smb_big_want.csv"
  else
    report "smb-parquet-roundtrip (run error)" bad
  fi

  # a folder: subfolders read, `_` ones skipped
  docker exec it-smb-1 sh -c 'cp /share/seed.csv /share/folder/a.csv && cp /share/seed.csv /share/folder/sub/b.csv && cp /share/seed.csv /share/folder/_skip/c.csv && chown -R basalt /share'
  if brun run -c "$SMB LOAD INTO '$out/smb_folder.csv' AS SELECT COUNT(*) AS n FROM 'smb://box/data/folder/';" &&
     brun run -c "LOAD INTO '$out/smb_folder_want.csv' AS SELECT COUNT(*) * 2 AS n FROM 'tests/integration/seed.csv';"; then
    check smb-folder "$out/smb_folder.csv" "$out/smb_folder_want.csv"
  else
    report "smb-folder (run error)" bad
  fi

  docker cp src/format/testdata/openpyxl.xlsx it-smb-1:/share/book.xlsx >/dev/null
  docker exec it-smb-1 chown basalt /share/book.xlsx
  if brun run -c "$SMB LOAD INTO '$out/smb_xlsx.csv' AS SELECT * FROM 'smb://box/data/book.xlsx';" &&
     brun run -c "LOAD INTO '$out/smb_xlsx_want.csv' AS SELECT * FROM 'src/format/testdata/openpyxl.xlsx';"; then
    check smb-xlsx "$out/smb_xlsx.csv" "$out/smb_xlsx_want.csv"
  else
    report "smb-xlsx (run error)" bad
  fi

  # a load that fails mid-way leaves the target as it was and no .part
  $B run -q -c "$SMB LOAD INTO 'smb://box/data/seed.csv' AS SELECT id, CAST(name AS INT) AS name FROM 'tests/integration/seed.csv';" >/dev/null 2>&1 || true
  if docker exec it-smb-1 sh -c 'ls /share' | grep -q '\.part$'; then
    report "smb-aborted-load-leaves-nothing" bad
  elif brun run -c "$SMB LOAD INTO '$out/smb_after.csv' AS SELECT * FROM 'smb://box/data/seed.csv' ORDER BY id;"; then
    check smb-aborted-load-keeps-target "$out/smb_after.csv" tests/integration/expected.csv
  else
    report "smb-aborted-load-keeps-target (run error)" bad
  fi
  filedml smb "smb://box/data/" "$SMB"

  # the failures say what they are
  $B run -q -c "CREATE CONNECTION box TYPE smb OPTIONS (host = '127.0.0.1', port = 44445, user = 'basalt', password = 'wrong'); SELECT * FROM 'smb://box/data/seed.csv';" >"$out/smb_pw.txt" 2>&1 || true
  if grep -q "SmbLogonFailure" "$out/smb_pw.txt"; then report "smb-wrong-password-named" ok; else report "smb-wrong-password-named" bad; cat "$out/smb_pw.txt"; fi
  $B run -q -c "$SMB SELECT * FROM 'smb://box/nosuch/seed.csv';" >"$out/smb_share.txt" 2>&1 || true
  if grep -q "SmbBadShare" "$out/smb_share.txt"; then report "smb-unknown-share-named" ok; else report "smb-unknown-share-named" bad; cat "$out/smb_share.txt"; fi

  # SMB 2.1, 3.0 and 3.0.2, which a run never picks against this server, through the
  # session: logins, encrypted shares, and VALIDATE_NEGOTIATE_INFO confirmed on 3.0.x
  if BASALT_SMB_TEST_PORT=44445 zig build test-unit -Dtest-filter="smb: a live login" --summary all >"$out/smb_live.log" 2>&1 &&
     ! grep -q skipped "$out/smb_live.log"; then
    report smb-dialects-below-3.1.1 ok
  else
    report smb-dialects-below-3.1.1 bad; tail -30 "$out/smb_live.log"
  fi
fi

# Doris: the same arrangement as StarRocks, which forked from it — stream load in,
# its MySQL-protocol FE out — with what Doris does differently checked by name.
if runs doris; then
  DR="CREATE CONNECTION dr TYPE doris OPTIONS (host = '127.0.0.1', port = 49030, load_url = 'http://127.0.0.1:48040', database = 'it', user = 'root', password = '');"
  DB="CREATE CONNECTION db TYPE doris OPTIONS (host = '127.0.0.1', port = 49030, load_url = 'http://127.0.0.1:48040', database = 'it', user = 'root', password = '');"
  if brun run -c "$DR
LOAD INTO dr.basalt_it REPLACE AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$DR
LOAD INTO '$out/doris.csv' AS SELECT * FROM dr.basalt_it ORDER BY id;"; then
    check doris "$out/doris.csv" tests/integration/expected.csv
  else
    report "doris (run error)" bad
  fi
  flightread doris "CREATE CONNECTION df TYPE doris OPTIONS (host = '127.0.0.1', port = 49030, arrow_flight_port = 8070, database = 'it', user = 'root', password = '');" "$DR"

  # Doris reads the row delimiter from `line_delimiter` and ignores StarRocks'
  # `row_delimiter`, splitting rows on newlines instead: a value with one in it
  # came back as two broken rows, and the load said Success. A table opening with
  # a DOUBLE also checks the DDL — Doris takes no FLOAT, DOUBLE or STRING key.
  printf 'score,note,at\n1.5,"line one\nline two",2026-10-03 10:11:12.123456\n2.25,plain,\n' > "$out/dr_nl.csv"
  if brun run -c "$DR
LOAD INTO dr.it_newline REPLACE AS SELECT CAST(score AS DOUBLE) AS score, note, CAST(at AS TIMESTAMP) AS at FROM '$out/dr_nl.csv';" &&
     brun run -c "$DR
LOAD INTO '$out/dr_nl_out.csv' AS SELECT score, note, at FROM dr.it_newline ORDER BY score;"; then
    brun run -c "LOAD INTO '$out/dr_nl_want.csv' AS SELECT CAST(score AS DOUBLE) AS score, note, CAST(at AS TIMESTAMP) AS at FROM '$out/dr_nl.csv' ORDER BY score;"
    check doris-embedded-newline "$out/dr_nl_out.csv" "$out/dr_nl_want.csv"
  else
    report "doris-embedded-newline (run error)" bad
  fi

  # an upsert creates a merge-on-write unique-key table: a second load replaces a
  # key's row and adds the new one
  printf 'k,v\na,1\nb,2\n' > "$out/dr_up1.csv"
  printf 'k,v\nb,20\nc,3\n' > "$out/dr_up2.csv"
  printf 'k,v\na,1\nb,20\nc,3\n' > "$out/dr_up_want.csv"
  if brun run -c "$DR
LOAD INTO dr.it_upsert UPSERT ON (k) AS SELECT k, CAST(v AS INT) AS v FROM '$out/dr_up1.csv';" &&
     brun run -c "$DR
LOAD INTO dr.it_upsert UPSERT ON (k) AS SELECT k, CAST(v AS INT) AS v FROM '$out/dr_up2.csv';" &&
     brun run -c "$DR
LOAD INTO '$out/dr_up_out.csv' AS SELECT k, v FROM dr.it_upsert ORDER BY k;"; then
    check doris-upsert "$out/dr_up_out.csv" "$out/dr_up_want.csv"
  else
    report "doris-upsert (run error)" bad
  fi

  topnrt doris "$DB" "db.it_topn"
  paramrt doris "$DB"
  collrt doris "$DB" "db.it_coll"
  trimrt doris "$DB" "db.it_trim" "REGEXP_REPLACE("
  pushrt doris "$DB" "db.it_push"
  upsertkeyrt doris "$DB"
  changesrt doris "CREATE CONNECTION db TYPE doris OPTIONS (host = '127.0.0.1', port = 49030, load_url = 'http://127.0.0.1:48040', database = 'it', user = 'root', password = '', load_size = '2KB');"
  olapdmlrt doris "$DB" "UNIQUE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')"
  boolrt doris "$DB" "db.it_bool" lossy
  catalogrt doris "$DB" it
  embrt doris "$DB" array_size
fi

# A Delta table in an object store: found by listing `_delta_log/`, a Hive-escaped
# timestamp partition (a space and a literal `%3A` in the object's name), lanes over
# the files the log sized. Each answer must be the one the same table gives on disk.
lakebuild() { # the table under $out/lake/, made once
  [ -d "$out/lake" ] && return 0
  local d="$out/lake/delta" p="ts=2026-01-01 00%3A00%3A00" q="ts=2026-01-02 00%3A00%3A00"
  mkdir -p "$d/_delta_log" "$d/$p" "$d/$q"
  brun run -c "LOAD INTO '$d/a.parquet' AS SELECT id, name FROM 'tests/integration/seed.csv' WHERE id = 1;" &&
    brun run -c "LOAD INTO '$d/$p/b.parquet' AS SELECT id, name FROM 'tests/integration/seed.csv' WHERE id = 2;" &&
    brun run -c "LOAD INTO '$d/$q/c.parquet' AS SELECT id, name FROM 'tests/integration/seed.csv' WHERE id = 3;" || return 1
  local schema='{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"name\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"ts\",\"type\":\"timestamp\",\"nullable\":true,\"metadata\":{}}]}'
  cat >"$d/_delta_log/00000000000000000000.json" <<J
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"it","format":{"provider":"parquet","options":{}},"schemaString":"$schema","partitionColumns":["ts"],"configuration":{},"createdTime":0}}
{"add":{"path":"a.parquet","partitionValues":{"ts":null},"size":$(stat -c %s "$d/a.parquet"),"modificationTime":0,"dataChange":true}}
{"add":{"path":"ts=2026-01-01%2000%253A00%253A00/b.parquet","partitionValues":{"ts":"2026-01-01 00:00:00"},"size":$(stat -c %s "$d/$p/b.parquet"),"modificationTime":0,"dataChange":true}}
J
  cat >"$d/_delta_log/00000000000000000001.json" <<J
{"remove":{"path":"a.parquet","deletionTimestamp":0,"dataChange":true}}
{"add":{"path":"ts=2026-01-02%2000%253A00%253A00/c.parquet","partitionValues":{"ts":"2026-01-02 00:00:00"},"modificationTime":0,"dataChange":true}}
J
}

lakert() { # $1 label, $2 the remote folder the tables were copied to, ending `/`
  local r="$2" j
  printf 'id,name\n2,"beta, gamma"\n3,delta\n' >"$out/lake_names.csv"
  printf 'n\n2\n' >"$out/lake_v0.csv"
  brun run -c "LOAD INTO '$out/lake_local_delta.csv' AS SELECT id, name, ts FROM '$out/lake/delta/' ORDER BY id;" || {
    report "$1-lake (local read error)" bad
    return
  }
  for j in 1 4; do
    if brun run -j $j -c "LOAD INTO '$out/lake_$1_names_$j.csv' AS SELECT id, name FROM '${r}delta/' ORDER BY id;"; then
      check "$1-delta-j$j" "$out/lake_$1_names_$j.csv" "$out/lake_names.csv"
    else
      report "$1-delta-j$j (run error)" bad
    fi
  done
  if brun run -c "LOAD INTO '$out/lake_$1_ts.csv' AS SELECT id, name, ts FROM '${r}delta/' ORDER BY id;"; then
    check "$1-delta-partitions" "$out/lake_$1_ts.csv" "$out/lake_local_delta.csv"
  else
    report "$1-delta-partitions (run error)" bad
  fi
  if brun run -c "LOAD INTO '$out/lake_$1_v0.csv' AS SELECT COUNT(*) AS n FROM '${r}delta/' WITH (version = 0);"; then
    check "$1-delta-version" "$out/lake_$1_v0.csv" "$out/lake_v0.csv"
  else
    report "$1-delta-version (run error)" bad
  fi
}

# A Delta table written to an object store: created partitioned, appended to,
# upserted (whole rows, PARTIAL COLS, and spilling past --op-memory), deleted
# from (a whole partition and a row), updated, inserted into, replaced,
# each version read back; an UPSERT of no rows creates its table. The
# commits go through the store's create-if-absent PUT, which a store ignoring
# `If-None-Match` fails.
icewrite() { # $1 label, $2 the table as a query names it, $3 as CALL names it, $4 declarations, $5 the create's WITH
  local t="$2" d="$4" l="$1"
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",\n3,delta,7\n11,alpha,10\n12,"beta, gamma",\n13,delta,7\n' >"$out/iw_all.csv"
  if brun run -c "$d LOAD INTO $t $5 AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$d LOAD INTO $t AS SELECT id + 10 AS id, name, val FROM 'tests/integration/seed.csv';" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_all.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-write-append" "$out/iw_${l}_all.csv" "$out/iw_all.csv"
  else
    report "$l-write-append (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",\n3,delta,7\n4,omega,40\n11,alpha,10\n12,"beta, gamma",99\n13,delta,70\n' >"$out/iw_up.csv"
  if brun run -c "$d LOAD INTO $t UPSERT ON (id) AS SELECT 12 AS id, 'beta, gamma' AS name, 99 AS val UNION ALL SELECT 4 AS id, 'omega' AS name, 40 AS val;" &&
     brun run -c "$d LOAD INTO $t UPSERT ON (id) PARTIAL COLS (val) AS SELECT 13 AS id, 70 AS val;" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_up.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-write-upsert" "$out/iw_${l}_up.csv" "$out/iw_up.csv"
  else
    report "$l-write-upsert (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,11\n2,"beta, gamma",\n3,delta,8\n4,omega,41\n11,alpha,11\n12,"beta, gamma",100\n13,delta,71\n' >"$out/iw_sp.csv"
  if brun run -j 4 --op-memory 1KB -c "$d LOAD INTO $t UPSERT ON (id) AS SELECT id, name, val + 1 AS val FROM $t;" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_sp.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-write-upsert-spilled" "$out/iw_${l}_sp.csv" "$out/iw_sp.csv"
  else
    report "$l-write-upsert-spilled (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,22\n2,"beta, gamma",\n11,alpha,22\n12,"beta, gamma",100\n13,delta,71\n20,zeta,5\n' >"$out/iw_dml.csv"
  if brun run -c "$d DELETE FROM $t WHERE name = 'omega';" &&
     brun run -c "$d DELETE FROM $t WHERE id = 3;" &&
     brun run -c "$d UPDATE $t SET val = val * 2 WHERE name = 'alpha';" &&
     brun run -c "$d INSERT INTO $t SELECT 20 AS id, 'zeta' AS name, 5 AS val;" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_dml.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-write-dml" "$out/iw_${l}_dml.csv" "$out/iw_dml.csv"
  else
    report "$l-write-dml (run error)" bad
  fi
  if brun run -c "$d CALL iceberg_expire_snapshots('$3', 0, 1);" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_exp.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-expire-snapshots" "$out/iw_${l}_exp.csv" "$out/iw_dml.csv"
  else
    report "$l-expire-snapshots (run error)" bad
  fi
  printf 'id,name,val\n101,alpha,10\n' >"$out/iw_rep.csv"
  if brun run -j 4 -c "$d LOAD INTO $t REPLACE AS SELECT id + 100 AS id, name, val FROM 'tests/integration/seed.csv' WHERE id = 1;" &&
     brun run -c "$d LOAD INTO '$out/iw_${l}_rep.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-write-replace" "$out/iw_${l}_rep.csv" "$out/iw_rep.csv"
  else
    report "$l-write-replace (run error)" bad
  fi
}

# An Iceberg table evolved by its writes: created at format version 2 partitioned
# by `name`, then a write upgrades it to version 3, adds a column, partitions it
# by a bucket and sorts it, setting a property; an UPDATE keeps its rows' ids, an
# UPSERT deletes by equality across both specs, it is compacted (its delete files
# gone, so PyIceberg, which applies no equality deletes, reads it too), and orphan
# files are removed with the table read the same after. Through a catalog each change is the catalog's
# commit update (upgrade-format-version, add-schema, add-spec, add-sort-order,
# set-properties).
iceevolve() { # $1 label, $2 the table as a query names it, $3 as CALL names it, $4 declarations, $5 the create's WITH
  local t="$2" d="$4" l="$1"
  printf 'id,name,val,extra\n1,alpha,5,y\n2,"beta, gamma",,\n3,delta,7,\n11,alpha,0,x\n12,"beta, gamma",,x\n13,delta,7,x\n' >"$out/ie_want.csv"
  if brun run -c "$d LOAD INTO $t $5 AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$d LOAD INTO $t WITH (format_version = 3, merge_schema = true, partition_by = 'bucket(2, id)', sort_by = 'val DESC', table_properties = 'owner=it') AS SELECT id + 10 AS id, name, val, 'x' AS extra FROM 'tests/integration/seed.csv';" &&
     brun run -c "$d UPDATE $t SET val = 0 WHERE id = 11;" &&
     brun run -c "$d LOAD INTO $t UPSERT ON (id, name) WITH (equality_deletes = true) AS SELECT 1 AS id, 'alpha' AS name, 5 AS val, 'y' AS extra;" &&
     brun run -c "$d LOAD INTO '$out/ie_${l}_got.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-evolve" "$out/ie_${l}_got.csv" "$out/ie_want.csv"
  else
    report "$l-evolve (run error)" bad
  fi
  if brun run -c "$d CALL iceberg_optimize('$3');" &&
     brun run -c "$d LOAD INTO '$out/ie_${l}_opt.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-optimize" "$out/ie_${l}_opt.csv" "$out/ie_want.csv"
  else
    report "$l-optimize (run error)" bad
  fi
  if brun run -c "$d CALL iceberg_remove_orphan_files('$3', 0);" &&
     brun run -c "$d LOAD INTO '$out/ie_${l}_orph.csv' AS SELECT * FROM $t ORDER BY id;"; then
    check "$l-remove-orphan-files" "$out/ie_${l}_orph.csv" "$out/ie_want.csv"
  else
    report "$l-remove-orphan-files (run error)" bad
  fi
}

lakewrite() { # $1 label, $2 the remote folder to write under, ending `/`
  local t="$2dw_$$/"
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",\n3,delta,7\n11,alpha,10\n12,"beta, gamma",\n13,delta,7\n' >"$out/dw_all.csv"
  printf 'id,name,val\n101,alpha,10\n' >"$out/dw_rep.csv"
  if brun run -c "LOAD INTO '$t' WITH (format = 'delta', partition_by = 'name') AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$t' AS SELECT id + 10 AS id, name, val FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/dw_$1_all.csv' AS SELECT * FROM '$t' ORDER BY id;" &&
     brun run -c "LOAD INTO '$out/dw_$1_v0.csv' AS SELECT * FROM '$t' WITH (version = 0) ORDER BY id;"; then
    check "$1-delta-write-append" "$out/dw_$1_all.csv" "$out/dw_all.csv"
    check "$1-delta-write-v0" "$out/dw_$1_v0.csv" tests/integration/expected.csv
  else
    report "$1-delta-write-append (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",\n3,delta,7\n4,omega,40\n11,alpha,10\n12,"beta, gamma",99\n13,delta,70\n' >"$out/dw_up.csv"
  if brun run -c "LOAD INTO '$t' UPSERT ON (id) AS SELECT 12 AS id, 'beta, gamma' AS name, 99 AS val UNION ALL SELECT 4 AS id, 'omega' AS name, 40 AS val;" &&
     brun run -c "LOAD INTO '$t' UPSERT ON (id) PARTIAL COLS (val) AS SELECT 13 AS id, 70 AS val;" &&
     brun run -c "LOAD INTO '$out/dw_$1_up.csv' AS SELECT * FROM '$t' ORDER BY id;"; then
    check "$1-delta-write-upsert" "$out/dw_$1_up.csv" "$out/dw_up.csv"
  else
    report "$1-delta-write-upsert (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,11\n2,"beta, gamma",\n3,delta,8\n4,omega,41\n11,alpha,11\n12,"beta, gamma",100\n13,delta,71\n' >"$out/dw_sp.csv"
  if brun run -j 4 --op-memory 1KB -c "LOAD INTO '$t' UPSERT ON (id) AS SELECT id, name, val + 1 AS val FROM '$t';" &&
     brun run -c "LOAD INTO '$out/dw_$1_sp.csv' AS SELECT * FROM '$t' ORDER BY id;"; then
    check "$1-delta-write-upsert-spilled" "$out/dw_$1_sp.csv" "$out/dw_sp.csv"
  else
    report "$1-delta-write-upsert-spilled (run error)" bad
  fi
  printf 'n\n0\n' >"$out/dw_empty.csv"
  if brun run -c "LOAD INTO '$2dwe_$$/' WITH (format = 'delta') UPSERT ON (id) AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 99;" &&
     brun run -c "LOAD INTO '$out/dw_$1_empty.csv' AS SELECT COUNT(*) AS n FROM '$2dwe_$$/';"; then
    check "$1-delta-write-empty-upsert" "$out/dw_$1_empty.csv" "$out/dw_empty.csv"
  else
    report "$1-delta-write-empty-upsert (run error)" bad
  fi
  printf 'id,name,val\n1,alpha,22\n2,"beta, gamma",\n11,alpha,22\n12,"beta, gamma",100\n13,delta,71\n20,zeta,5\n' >"$out/dw_dml.csv"
  if brun run -c "DELETE FROM '$t' WHERE name = 'omega';" &&
     brun run -c "DELETE FROM '$t' WHERE id = 3;" &&
     brun run -c "UPDATE '$t' SET val = val * 2 WHERE name = 'alpha';" &&
     brun run -c "INSERT INTO '$t' SELECT 20 AS id, 'zeta' AS name, 5 AS val;" &&
     brun run -c "LOAD INTO '$out/dw_$1_dml.csv' AS SELECT * FROM '$t' ORDER BY id;"; then
    check "$1-delta-write-dml" "$out/dw_$1_dml.csv" "$out/dw_dml.csv"
  else
    report "$1-delta-write-dml (run error)" bad
  fi
  if brun run -j 4 -c "LOAD INTO '$t' REPLACE AS SELECT id + 100 AS id, name, val FROM 'tests/integration/seed.csv' WHERE id = 1;" &&
     brun run -c "LOAD INTO '$out/dw_$1_rep.csv' AS SELECT * FROM '$t' ORDER BY id;"; then
    check "$1-delta-write-replace" "$out/dw_$1_rep.csv" "$out/dw_rep.csv"
  else
    report "$1-delta-write-replace (run error)" bad
  fi
}

# Azure Blob (Azurite). ADLS Gen2 data is reached through the Blob endpoint —
# Azurite implements no DFS endpoint and no hierarchical namespace. Credentials
# are Azurite's published well-known devstore pair, not a secret.
if runs azure; then
  export AZURE_BLOB_ENDPOINT="http://127.0.0.1:31000"
  export AZURE_STORAGE_KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

  # Single blob: out through the block-staging writer, back through the signed
  # reader — a green run exercises both halves of the Shared Key path.
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/seed.csv' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/azure.csv' AS SELECT * FROM 'az://devstoreaccount1/basalt-it/seed.csv' ORDER BY id;"; then
    check azure "$out/azure.csv" tests/integration/expected.csv
  else
    report "azure (run error)" bad
  fi

  kernel_part --scan-remote "az://devstoreaccount1/basalt-it/"

  # Prefix read: two blobs under one prefix must read back as a single table, in
  # listing order. Guards the multi-blob rollover, which one blob cannot.
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/parts/a.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/parts/b.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/azure_prefix.csv' AS SELECT * FROM 'az://devstoreaccount1/basalt-it/parts/' ORDER BY id;"; then
    check azure-prefix "$out/azure_prefix.csv" tests/integration/expected.csv
  else
    report "azure-prefix (run error)" bad
  fi

  # a blob name with `&` and `<` is listed escaped (`&amp;`, `&lt;`); read as written
  # it was a 404 that failed the whole prefix
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/amp/a&b<1>.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/amp/c.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/azure_amp.csv' AS SELECT * FROM 'az://devstoreaccount1/basalt-it/amp/' ORDER BY id;"; then
    check azure-prefix-escaped-names "$out/azure_amp.csv" tests/integration/expected.csv
  else
    report "azure-prefix-escaped-names (run error)" bad
  fi

  # Volume: ~7MB is several 4MiB blocks, so this is the only test that commits a
  # multi-entry block list. A single-block write never exercises that path.
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/vol.csv' AS SELECT * FROM '$volcsv';" &&
     brun run -c "LOAD INTO '$out/vol_azure.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM 'az://devstoreaccount1/basalt-it/vol.csv';"; then
    check azure-volume "$out/vol_azure.csv" "$out/vol_expected.csv"
  else
    report "azure-volume (run error)" bad
  fi

  # Parquet out to a blob. The parquet writer used to open its target with
  # `std.fs.cwd().createFile` unconditionally, so an `az://` path failed with
  # FileNotFound from a local directory named `az:` — the README's own opening
  # example. This is the routing guard; the read half already worked.
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/bronze/seed.parquet' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/azure_parquet.csv' AS
SELECT * FROM 'az://devstoreaccount1/basalt-it/bronze/seed.parquet' ORDER BY id;"; then
    check azure-parquet "$out/azure_parquet.csv" tests/integration/expected.csv
  else
    report "azure-parquet (run error)" bad
  fi

  # The same volume rows land at ~4.1MB of Parquet — just past one 4MiB block, so
  # the footer is written into a second block and the commit has a list to order.
  # A one-block write would pass even if block sequencing were wrong.
  if brun run -c "LOAD INTO 'az://devstoreaccount1/basalt-it/bronze/vol.parquet' AS SELECT * FROM '$volcsv';" &&
     brun run -c "LOAD INTO '$out/vol_azure_parquet.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM 'az://devstoreaccount1/basalt-it/bronze/vol.parquet';"; then
    check azure-parquet-volume "$out/vol_azure_parquet.csv" "$out/vol_expected.csv"
  else
    report "azure-parquet-volume (run error)" bad
  fi

  # Reading that blob back is now a HEAD plus ranged GETs rather than one
  # whole-object fetch, and Shared Key signs the Range header — so a signing
  # mistake shows up here as a 403, not as wrong data. The volume blob is the
  # one worth reading: at ~4.1MB it spans several ranges.
  if brun run -c "LOAD INTO '$out/azure_parquet_ranged.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM 'az://devstoreaccount1/basalt-it/bronze/vol.parquet';"; then
    check azure-parquet-ranged "$out/azure_parquet_ranged.csv" "$out/vol_expected.csv"
  else
    report "azure-parquet-ranged (run error)" bad
  fi

  # A prefix that matches nothing must say so. It used to surface as `EmptyCsv`,
  # which sent the reader to debug a file rather than the prefix they mistyped.
  if $B run -c "SELECT * FROM 'az://devstoreaccount1/basalt-it/nothing-here/';" >"$out/empty.log" 2>&1; then
    report "azure-empty-prefix (expected failure, got success)" bad
  elif grep -q "no blobs under prefix" "$out/empty.log"; then
    report azure-empty-prefix ok
  else
    report "azure-empty-prefix (wrong message)" bad
    tail -3 "$out/empty.log"
  fi

  # The Delta table, put by a Shared Key signer of the suite's own (not basalt's)
  # with the names as they are on disk.
  if lakebuild && python3 tests/integration/azure_put.py "$AZURE_BLOB_ENDPOINT" devstoreaccount1 "$AZURE_STORAGE_KEY" basalt-it lake "$out/lake"; then
    lakert azure "az://devstoreaccount1/basalt-it/lake/"
  else
    report "azure-lake (upload error)" bad
  fi
  lakewrite azure "az://devstoreaccount1/basalt-it/"
  filedml azure "az://devstoreaccount1/basalt-it/"
fi

# S3 (SeaweedFS). Real SigV4 signing, ListObjectsV2 and ranged GETs against an S3
# implementation that is not ours. Credentials are the stock dev pair, not a
# secret. The store starts with no buckets and its image ships `weed shell`, so
# the suite creates the bucket here rather than via a one-shot init container.
if runs s3; then
  export AWS_ENDPOINT_URL="http://127.0.0.1:39000"
  export AWS_ACCESS_KEY_ID="minioadmin"
  export AWS_SECRET_ACCESS_KEY="minioadmin"
  export AWS_REGION="us-east-1"

  docker compose -f tests/integration/compose.yaml exec -T s3 sh -c \
    "echo 's3.bucket.create -name basalt-it' | weed shell" >/dev/null 2>&1 || true

  # Single object: out through the writer, back through the signed reader — a
  # green run exercises both halves of the SigV4 path.
  if brun run -c "LOAD INTO 's3://basalt-it/seed.csv' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/s3.csv' AS SELECT * FROM 's3://basalt-it/seed.csv' ORDER BY id;"; then
    check s3 "$out/s3.csv" tests/integration/expected.csv
  else
    report "s3 (run error)" bad
  fi

  kernel_part --scan-remote "s3://basalt-it/"

  # Prefix read: two objects under one prefix must read back as a single table,
  # in listing order. ListObjectsV2 paging or ordering bugs show up here and
  # nowhere else.
  if brun run -c "LOAD INTO 's3://basalt-it/parts/a.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/parts/b.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/s3_prefix.csv' AS SELECT * FROM 's3://basalt-it/parts/' ORDER BY id;"; then
    check s3-prefix "$out/s3_prefix.csv" tests/integration/expected.csv
  else
    report "s3-prefix (run error)" bad
  fi

  # a key with `&` and `<` is listed escaped (`&amp;`, `&lt;`); read as written it
  # was a 404 that failed the whole prefix
  if brun run -c "LOAD INTO 's3://basalt-it/amp/a&b<1>.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/amp/c.csv' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/s3_amp.csv' AS SELECT * FROM 's3://basalt-it/amp/' ORDER BY id;"; then
    check s3-prefix-escaped-names "$out/s3_amp.csv" tests/integration/expected.csv
  else
    report "s3-prefix-escaped-names (run error)" bad
  fi

  # a prefix of Parquet objects, one nested, reads as one table; a marker object is skipped
  if brun run -c "LOAD INTO 's3://basalt-it/pq/part-0.parquet' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/pq/day=2/part-1.parquet' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/pq/_temporary/x.csv' AS SELECT 1 AS done;" &&
     brun run -c "LOAD INTO '$out/s3_pq_prefix.csv' AS SELECT * FROM 's3://basalt-it/pq/' ORDER BY id;"; then
    check s3-parquet-prefix "$out/s3_pq_prefix.csv" tests/integration/expected.csv
  else
    report "s3-parquet-prefix (run error)" bad
  fi

  # Parquet out to an object and back — the routing guard, same as azure-parquet:
  # an s3:// target must not be opened as a local file named `s3:`.
  if brun run -c "LOAD INTO 's3://basalt-it/bronze/seed.parquet' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/s3_parquet.csv' AS
SELECT * FROM 's3://basalt-it/bronze/seed.parquet' ORDER BY id;"; then
    check s3-parquet "$out/s3_parquet.csv" tests/integration/expected.csv
  else
    report "s3-parquet (run error)" bad
  fi

  # Ranged read: at ~4.1MB the volume parquet spans several ranged GETs, and
  # SigV4 signs the Range header — a signing mistake surfaces here as a 403,
  # not as wrong data.
  if brun run -c "LOAD INTO 's3://basalt-it/bronze/vol.parquet' AS SELECT * FROM '$volcsv';" &&
     brun run -c "LOAD INTO '$out/s3_parquet_ranged.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM 's3://basalt-it/bronze/vol.parquet';"; then
    check s3-parquet-ranged "$out/s3_parquet_ranged.csv" "$out/vol_expected.csv"
  else
    report "s3-parquet-ranged (run error)" bad
  fi

  # Projection: two columns of three, so the val chunks need never be fetched —
  # the point of ranged reads. Correctness check, not a transfer-volume one: it
  # would still pass on a whole-object fallback.
  printf 'id,name\n1,alpha\n2,"beta, gamma"\n3,delta\n' >"$out/s3_proj_expected.csv"
  if brun run -c "LOAD INTO '$out/s3_parquet_proj.csv' AS
SELECT id, name FROM 's3://basalt-it/bronze/seed.parquet' ORDER BY id;"; then
    check s3-parquet-projection "$out/s3_parquet_proj.csv" "$out/s3_proj_expected.csv"
  else
    report "s3-parquet-projection (run error)" bad
  fi

  # JSON objects under one prefix — NDJSON, a gzipped NDJSON and a JSON array — read as
  # one table. basalt does not write JSON, so curl puts them with its own SigV4.
  printf '{"id":1,"name":"alpha","val":10}\n' >"$out/j1.ndjson"
  printf '{"id":2,"name":"beta, gamma","val":20}\n' | gzip >"$out/j2.ndjson.gz"
  printf '[{"val":30,"id":3,"name":"delta"}]' >"$out/j3.json"
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",20\n3,delta,30\n' >"$out/s3_json_expected.csv"
  put_ok=1
  for f in j1.ndjson j2.ndjson.gz j3.json; do
    curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user "minioadmin:minioadmin" \
      -T "$out/$f" "$AWS_ENDPOINT_URL/basalt-it/js/$f" >/dev/null || put_ok=0
  done
  if [ "$put_ok" = 1 ] &&
     brun run -c "LOAD INTO '$out/s3_json.csv' AS SELECT id, name, val FROM 's3://basalt-it/js/' ORDER BY id;"; then
    check s3-json-prefix "$out/s3_json.csv" "$out/s3_json_expected.csv"
  else
    report "s3-json-prefix (run error)" bad
  fi

  # basalt's own JSON out to objects and back: gzipped NDJSON and an array.
  if brun run -c "LOAD INTO 's3://basalt-it/jw/a.ndjson.gz' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/jw/b.json' WITH (array = true) AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/s3_jsonw.csv' AS SELECT id, name, val FROM 's3://basalt-it/jw/' ORDER BY id;"; then
    check s3-json-write "$out/s3_jsonw.csv" tests/integration/expected.csv
  else
    report "s3-json-write (run error)" bad
  fi

  # XML out to objects and back over HTTP, plain and gzipped: the tokenizer must stop
  # at the body's end rather than read past it
  if brun run -c "LOAD INTO 's3://basalt-it/xml/a.xml' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id <= 1;" &&
     brun run -c "LOAD INTO 's3://basalt-it/xml/b.xml.gz' AS SELECT * FROM 'tests/integration/seed.csv' WHERE id > 1;" &&
     brun run -c "LOAD INTO '$out/s3_xml.csv' AS SELECT id, name, val FROM 's3://basalt-it/xml/' ORDER BY id;"; then
    check s3-xml-write "$out/s3_xml.csv" tests/integration/expected.csv
  else
    report "s3-xml-write (run error)" bad
  fi

  # an Excel workbook out to an object and back, through the same upload path
  if brun run -c "LOAD INTO 's3://basalt-it/xl/seed.xlsx' WITH (sheet = 'Seed') AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/s3_xlsx.csv' AS SELECT id, name, val FROM 's3://basalt-it/xl/seed.xlsx' WITH (sheet = 'Seed') ORDER BY id;"; then
    check s3-xlsx-write "$out/s3_xlsx.csv" tests/integration/expected.csv
  else
    report "s3-xlsx-write (run error)" bad
  fi

  # The Delta table, put by curl under their names percent-encoded once.
  put_ok=1
  if lakebuild; then
    while IFS= read -r f; do
      key=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1]))' "lake/${f#"$out/lake/"}")
      curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user "minioadmin:minioadmin" \
        -T "$f" "$AWS_ENDPOINT_URL/basalt-it/$key" >/dev/null || put_ok=0
    done < <(find "$out/lake" -type f)
  else
    put_ok=0
  fi
  if [ "$put_ok" = 1 ]; then
    lakert s3 "s3://basalt-it/lake/"
  else
    report "s3-lake (upload error)" bad
  fi
  lakewrite s3 "s3://basalt-it/"
  filedml s3 "s3://basalt-it/"
fi

# Iceberg: a table in a folder on S3, and tables of a REST catalog (the Apache
# reference server, its files on the same SeaweedFS), each created, appended to,
# upserted into (PARTIAL COLS, and spilled), changed by DELETE, UPDATE and INSERT,
# replaced and its snapshots expired; a catalog table keyed by identifier fields
# takes a bare UPSERT. PyIceberg then reads the catalog's tables back.
# ClickHouse over HTTP as Arrow: the seed table (made by execute_on) read back, its
# types, an aggregate the server runs against the same aggregate asked of it
# directly, 3M rows read on four lanes by key ranges, a failure the server meets
# mid-stream, a refused login; then writes: REPLACE, APPEND, INSERT of some columns,
# UPSERT, DELETE and UPDATE in turn, 300K rows on four lanes, the refusals of a
# repeated UPSERT key and of an UPDATE from another source, no staging table left.
if runs clickhouse; then
  CHC="CREATE CONNECTION ch TYPE clickhouse OPTIONS (host = '127.0.0.1', port = 48123, database = 'it', user = 'it', password = 'it');"
  chx() { brun run -c "$CHC CALL execute_on('ch', \$\$$1\$\$);" >/dev/null; }
  chq() { curl -sf -u it:it "http://127.0.0.1:48123/?database=it" --data-binary "$1"; }
  if chx "CREATE OR REPLACE TABLE basalt_it (id Int64, name Nullable(String), val Nullable(Int64)) ENGINE = MergeTree ORDER BY id" &&
     chx "INSERT INTO basalt_it VALUES (1, 'alpha', 10), (2, 'beta, gamma', NULL), (3, 'delta', 7)" &&
     brun run -c "$CHC LOAD INTO '$out/clickhouse.csv' AS SELECT * FROM ch.basalt_it ORDER BY id;"; then
    check clickhouse "$out/clickhouse.csv" tests/integration/expected.csv
  else
    report "clickhouse (run error)" bad
  fi
  printf 'id,b,i8,u64,f32,d,s,lc,dt,d32,ts,arr,m,tup,n\n1,true,-128,18446744073709551615,1.5,-12345678901234.5678,"h\xc3\xa9llo, ""q""",lc,2149-06-06,1900-01-01,2026-12-11 10:00:00.123456,"[1,2]","{""k"":1}","{""a"":7,""b"":""z""}",\n2,false,127,0,-0.5,0.0000,"","",1970-01-01,2299-12-31,1970-01-01 00:00:00,[],{},"{""a"":0,""b"":""""}",5\n' >"$out/ch_types_want.csv"
  if chx "CREATE OR REPLACE TABLE ch_types (id UInt8, b Bool, i8 Int8, u64 UInt64, f32 Float32, d Decimal(18,4), s String, lc LowCardinality(String), dt Date, d32 Date32, ts DateTime64(6, 'UTC'), arr Array(Int32), m Map(String, Int32), tup Tuple(a Int32, b String), n Nullable(Int32)) ENGINE = MergeTree ORDER BY id" &&
     chx "INSERT INTO ch_types VALUES (1, true, -128, 18446744073709551615, 1.5, -12345678901234.5678, 'h\xc3\xa9llo, \"q\"', 'lc', '2149-06-06', '1900-01-01', '2026-12-11 10:00:00.123456', [1, 2], {'k': 1}, (7, 'z'), NULL), (2, false, 127, 0, -0.5, 0, '', '', '1970-01-01', '2299-12-31', '1970-01-01 00:00:00', [], {}, (0, ''), 5)" &&
     brun run -c "$CHC LOAD INTO '$out/ch_types.csv' AS SELECT * FROM ch.ch_types ORDER BY id;"; then
    check clickhouse-types "$out/ch_types.csv" "$out/ch_types_want.csv"
  else
    report "clickhouse-types (run error)" bad
  fi
  if chx "CREATE OR REPLACE TABLE ch_big (id UInt64, k Int32, s String) ENGINE = MergeTree ORDER BY id" &&
     chx "INSERT INTO ch_big SELECT number, toInt32(number % 1000), concat('r', toString(number)) FROM numbers(3000000)" &&
     brun run -c "$CHC LOAD INTO '$out/ch_agg.csv' AS SELECT k, count(*) AS n, sum(k) AS s FROM ch.ch_big WHERE k < 5 GROUP BY k ORDER BY k;" &&
     brun run -j 4 -c "$CHC LOAD INTO '$out/ch_big.parquet' AS SELECT * FROM ch.ch_big;" &&
     brun run -c "LOAD INTO '$out/ch_big.csv' AS SELECT count(*) AS n, sum(id) AS s, count(DISTINCT s) AS d FROM '$out/ch_big.parquet';"; then
    { echo "k,n,s"; chq "SELECT k, count(), sum(k) FROM ch_big WHERE k < 5 GROUP BY k ORDER BY k FORMAT CSV"; } >"$out/ch_agg_want.csv"
    check clickhouse-aggregate "$out/ch_agg.csv" "$out/ch_agg_want.csv"
    printf 'n,s,d\n3000000,4499998500000,3000000\n' >"$out/ch_big_want.csv"
    check clickhouse-split-read "$out/ch_big.csv" "$out/ch_big_want.csv"
  else
    report "clickhouse-split-read (run error)" bad
  fi
  if ! $B run -q -c "$CHC LOAD INTO '$out/ch_mid.csv' AS SELECT * FROM ch.QUERY(\$\$SELECT number, throwIf(number = 300000) AS t FROM numbers(1000000) SETTINGS max_block_size = 1000\$\$);" 2>"$out/ch_mid.err" &&
     grep -q "Code: 395" "$out/ch_mid.err"; then
    report clickhouse-midstream-error ok
  else
    report clickhouse-midstream-error bad
  fi
  if ! $B run -q -c "CREATE CONNECTION ch TYPE clickhouse OPTIONS (host = '127.0.0.1', port = 48123, database = 'it', user = 'it', password = 'nope'); SELECT count(*) AS n FROM ch.basalt_it;" 2>"$out/ch_auth.err" &&
     grep -q "Authentication failed" "$out/ch_auth.err"; then
    report clickhouse-auth-refused ok
  else
    report clickhouse-auth-refused bad
  fi
  printf 'id,name,val\n1,ALPHA,20\n2,"beta, gamma",\n4,omega,40\n7,,\n11,alpha,10\n' >"$out/ch_dml_want.csv"
  if brun run -c "$CHC LOAD INTO ch.ch_w REPLACE AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$CHC LOAD INTO ch.ch_w AS SELECT id + 10 AS id, name, val FROM 'tests/integration/seed.csv' WHERE id = 1;" &&
     brun run -c "$CHC INSERT INTO ch.ch_w (id) VALUES (7);" &&
     brun run -c "$CHC LOAD INTO ch.ch_w UPSERT ON (id) AS SELECT * FROM (VALUES (1, 'alpha', 10), (4, 'omega', 40)) t(id, name, val);" &&
     brun run -c "$CHC DELETE FROM ch.ch_w WHERE id = 3;" &&
     brun run -c "$CHC UPDATE ch.ch_w SET name = upper(name), val = val * 2 WHERE id = 1;" &&
     brun run -c "$CHC LOAD INTO '$out/ch_dml.csv' AS SELECT * FROM ch.ch_w ORDER BY id;"; then
    check clickhouse-write-dml "$out/ch_dml.csv" "$out/ch_dml_want.csv"
  else
    report "clickhouse-write-dml (run error)" bad
  fi
  printf 'n,s\n300000,44999850000\n' >"$out/ch_par_want.csv"
  if brun run -j 4 -c "$CHC LOAD INTO ch.ch_par REPLACE AS SELECT range AS id, 'r' || range AS s FROM range(300000);" &&
     brun run -c "$CHC LOAD INTO '$out/ch_par.csv' AS SELECT count(*) AS n, sum(id) AS s FROM ch.ch_par;"; then
    check clickhouse-write-parallel "$out/ch_par.csv" "$out/ch_par_want.csv"
  else
    report "clickhouse-write-parallel (run error)" bad
  fi
  if ! $B run -q -c "$CHC LOAD INTO ch.ch_w UPSERT ON (id) AS SELECT * FROM (VALUES (2, 'a', 1), (2, 'b', 2)) t(id, name, val);" 2>"$out/ch_dup.err" &&
     grep -q "the rows hold the key (id = 2) 2 times" "$out/ch_dup.err" &&
     ! $B run -q -c "$CHC UPDATE ch.ch_w SET name = s.n FROM (SELECT 1 AS k, 'x' AS n) s WHERE id = s.k;" 2>"$out/ch_upd.err" &&
     grep -q "takes no rows from another source" "$out/ch_upd.err" &&
     [ "$(chq "SELECT count() FROM system.tables WHERE database = 'it' AND name LIKE '_basalt_stage%'")" = "0" ]; then
    report clickhouse-write-refusals ok
  else
    report clickhouse-write-refusals bad
  fi
fi

if runs iceberg; then
  export AWS_ENDPOINT_URL="http://127.0.0.1:39000"
  export AWS_ACCESS_KEY_ID="minioadmin"
  export AWS_SECRET_ACCESS_KEY="minioadmin"
  export AWS_REGION="us-east-1"
  for b in basalt-it warehouse; do
    $COMPOSE exec -T s3 sh -c "echo 's3.bucket.create -name $b' | weed shell" >/dev/null 2>&1 || true
  done
  for _ in $(seq 60); do curl -sf http://127.0.0.1:38181/v1/config >/dev/null && break; sleep 1; done
  icewrite iceberg-s3 "'s3://basalt-it/iw_$$/'" "s3://basalt-it/iw_$$/" "" "WITH (format = 'iceberg', partition_by = 'name')"
  ns="it_$$"
  curl -sf -X POST -H 'Content-Type: application/json' -d "{\"namespace\":[\"$ns\"]}" http://127.0.0.1:38181/v1/namespaces >/dev/null
  cat="CREATE CONNECTION lake TYPE iceberg OPTIONS (uri = 'http://127.0.0.1:38181', warehouse = 's3://warehouse/');"
  icewrite iceberg-catalog "lake.$ns.t" "lake.$ns.t" "$cat" "WITH (partition_by = 'name')"
  iceevolve iceberg-s3 "'s3://basalt-it/ie_$$/'" "s3://basalt-it/ie_$$/" "" "WITH (format = 'iceberg', partition_by = 'name')"
  iceevolve iceberg-catalog "lake.$ns.ev" "lake.$ns.ev" "$cat" "WITH (partition_by = 'name')"
  curl -sf -X POST -H 'Content-Type: application/json' http://127.0.0.1:38181/v1/namespaces/$ns/tables -d '{"name":"keyed","schema":{"type":"struct","schema-id":0,"identifier-field-ids":[1],"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"v","required":false,"type":"string"}]},"properties":{"format-version":"3"}}' >/dev/null
  printf 'id,v\n1,one\n2,TWO\n3,three\n' >"$out/ice_keyed.csv"
  if brun run -c "$cat LOAD INTO lake.$ns.keyed UPSERT AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) t(id, v);" &&
     brun run -c "$cat LOAD INTO lake.$ns.keyed UPSERT AS SELECT * FROM (VALUES (2, 'TWO'), (3, 'three')) t(id, v);" &&
     brun run -c "$cat LOAD INTO '$out/ice_keyed_got.csv' AS SELECT * FROM lake.$ns.keyed ORDER BY id;"; then
    check iceberg-catalog-bare-upsert "$out/ice_keyed_got.csv" "$out/ice_keyed.csv"
  else
    report "iceberg-catalog-bare-upsert (run error)" bad
  fi
  kernel_part --store-catalog "$cat" "lake.$ns.copied" "s3://warehouse/$ns/copied/"
  net=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$($COMPOSE ps -q s3)")
  if docker run --rm -i --network "$net" -e NS="$ns" python:3.12-slim sh -c "pip install -q --root-user-action=ignore 'pyiceberg[pyarrow]==0.10.0' >/dev/null 2>&1 && python -" >"$out/ice_pyiceberg.csv" 2>"$out/ice_pyiceberg.log" <<'PY'
import csv, os, sys
from pyiceberg.catalog import load_catalog
c = load_catalog("it", type="rest", uri="http://iceberg-rest:8181", warehouse="s3://warehouse/",
                 **{"s3.endpoint": "http://s3:9000", "s3.access-key-id": "minioadmin",
                    "s3.secret-access-key": "minioadmin", "s3.region": "us-east-1"})
for name in ("t", "keyed", "ev"):
    rows = c.load_table((os.environ["NS"], name)).scan().to_arrow().sort_by("id").to_pylist()
    for r in rows:
        csv.writer(sys.stdout, lineterminator="\n").writerow([name, *("" if v is None else v for v in r.values())])
PY
  then
    { awk -v p=t 'NR > 1 { print p "," $0 }' "$out/iw_iceberg-catalog_rep.csv"; awk -v p=keyed 'NR > 1 { print p "," $0 }' "$out/ice_keyed.csv"; awk -v p=ev 'NR > 1 { print p "," $0 }' "$out/ie_want.csv"; } >"$out/ice_pyiceberg_want.csv"
    check iceberg-catalog-pyiceberg-read "$out/ice_pyiceberg.csv" "$out/ice_pyiceberg_want.csv"
  else
    tail -5 "$out/ice_pyiceberg.log"
    report "iceberg-catalog-pyiceberg-read (run error)" bad
  fi
fi

# A Unity Catalog's managed Delta table, through its Delta API: created by its
# first write (a staging table, then registered), appended to, upserted into,
# deleted from and updated, each commit staged and added through the catalog and
# then published; read back by name, with its history, and refused by folder, as a
# catalog-managed table is the catalog's to read.
if runs unity; then
  for _ in $(seq 90); do curl -sf http://127.0.0.1:38080/api/2.1/unity-catalog/catalogs >/dev/null && break; sleep 2; done
  us="it_$$"
  curl -sf -X POST -H 'Content-Type: application/json' http://127.0.0.1:38080/api/2.1/unity-catalog/schemas -d "{\"name\":\"$us\",\"catalog_name\":\"unity\"}" >/dev/null
  uc="CREATE CONNECTION uc TYPE unity OPTIONS (uri = 'http://127.0.0.1:38080', catalog = 'unity');"
  printf 'id,name,val\n1,alpha,10\n2,"beta, gamma",\n12,"beta, gamma",99\n13,delta,70\n20,zeta,5\n' >"$out/uc_want.csv"
  if brun run -c "$uc LOAD INTO uc.$us.t AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "$uc LOAD INTO uc.$us.t AS SELECT id + 10 AS id, name, val FROM 'tests/integration/seed.csv';" &&
     brun run -c "$uc LOAD INTO uc.$us.t UPSERT ON (id) AS SELECT 12 AS id, 'beta, gamma' AS name, 99 AS val;" &&
     brun run -c "$uc DELETE FROM uc.$us.t WHERE id IN (3, 11);" &&
     brun run -c "$uc UPDATE uc.$us.t SET val = 70 WHERE id = 13;" &&
     brun run -c "$uc INSERT INTO uc.$us.t (id, name, val) VALUES (20, 'zeta', 5);" &&
     brun run -c "$uc LOAD INTO '$out/uc_got.csv' AS SELECT * FROM uc.$us.t ORDER BY id;"; then
    check unity-managed-write "$out/uc_got.csv" "$out/uc_want.csv"
  else
    report "unity-managed-write (run error)" bad
  fi
  if brun run -c "$uc LOAD INTO '$out/uc_hist.csv' AS SELECT COUNT(*) AS n FROM table_history('uc.$us.t');" && [ "$(tail -1 "$out/uc_hist.csv")" = "6" ]; then
    report unity-history ok
  else
    report unity-history bad
  fi
  loc=$(curl -sf "http://127.0.0.1:38080/api/2.1/unity-catalog/delta/v1/catalogs/unity/schemas/$us/tables/t" | python3 -c "import json,sys; print(json.load(sys.stdin)['metadata']['location'].replace('file://',''))")
  if ! brun run -c "SELECT COUNT(*) FROM '$loc/';" && grep -q "catalog-managed" "$out/last.log"; then
    report unity-folder-read-refused ok
  else
    report unity-folder-read-refused bad
  fi
fi

# Quoted column names, end to end. Headers with spaces are the rule in
# corporate CSV ("Data Emissao", "Valor Total"), and `"..."` used to be a second
# string syntax — so the query below wrote the constant "Valor Total" down the
# column instead of the values, with no error anywhere.
{ echo "Data Emissao,Valor Total"; echo "2025-01-01,100"; echo "2025-01-02,250"; } > "$out/spaced.csv"
printf 'd,total\n2025-01-01,100\n2025-01-02,250\n' > "$out/spaced_expected.csv"
if brun run -c "LOAD INTO '$out/spaced_out.csv' AS
SELECT \"Data Emissao\" AS d, SUM(\"Valor Total\") AS total FROM '$out/spaced.csv'
GROUP BY \"Data Emissao\" ORDER BY d;"; then
  check quoted-idents "$out/spaced_out.csv" "$out/spaced_expected.csv"
else
  report "quoted-idents (run error)" bad
fi

# An empty string is not a NULL. The writer used to emit it bare, which is
# exactly how the reader spells NULL — so `""` degraded to NULL on every hop and
# the degradation was invisible until something counted nulls. Two hops, because
# one would pass on a writer that merely echoed its input.
printf 'id,s\n1,""\n2,\n3,x\n' > "$out/es.csv"
printf 'id,s,n\n1,"",false\n2,,true\n3,x,false\n' > "$out/es_expected.csv"
if brun run -c "LOAD INTO '$out/es1.csv' AS SELECT * FROM '$out/es.csv' ORDER BY id;" &&
   brun run -c "LOAD INTO '$out/es2.csv' AS
SELECT id, s, s IS NULL AS n FROM '$out/es1.csv' ORDER BY id;"; then
  check csv-empty-string-vs-null "$out/es2.csv" "$out/es_expected.csv"
else
  report "csv-empty-string-vs-null (run error)" bad
fi

# THROW guards the script's own invariants, which basalt cannot infer. It must
# fire at plan time — so `check` rejects it, not just `run` — carry the author's
# message verbatim, and be permanent (exit 1), never transient: a scheduler must
# not retry a script that can never succeed.
tp_ok=1
TP="PARAM tbl STRING DEFAULT ''; THROW 'tbl is required' WHEN \$tbl IS EMPTY;
LOAD INTO '$out/tp.csv' AS SELECT * FROM 'tests/integration/seed.csv';"
if $B check -c "$TP" >"$out/tp.log" 2>&1; then tp_ok=0; echo "  check accepted a firing guard"; fi
if ! grep -q "tbl is required" "$out/tp.log"; then tp_ok=0; echo "  message not verbatim"; fi
tp_rc=0
$B run -q -c "$TP" >"$out/tp2.log" 2>&1 || tp_rc=$?
if [ "$tp_rc" != 1 ]; then tp_ok=0; echo "  run exit was $tp_rc, want 1 (75 would mean retryable)"; fi
if ! $B check -c "$TP" -p tbl=SC5 >"$out/tp3.log" 2>&1; then tp_ok=0; echo "  -p did not satisfy the guard"; fi
if [ "$tp_ok" = 1 ]; then report throw-guard ok; else report "throw-guard" bad; fi

# PRINT is the script's own output, not a diagnostic: visible by default (no
# --log-level needed), silenced by -q, and on stderr so --format json's stdout
# contract stays parseable.
pr_ok=1
PR="PRINT 'hello from the script'; SELECT id FROM 'tests/integration/seed.csv';"
$B run -c "$PR" 2>"$out/pr_err.log" >"$out/pr_out.log" || true
if ! grep -q "hello from the script" "$out/pr_err.log"; then pr_ok=0; echo "  not visible by default"; fi
if grep -q "hello from the script" "$out/pr_out.log"; then pr_ok=0; echo "  leaked onto stdout"; fi
$B run -q -c "$PR" 2>"$out/pr_q.log" >/dev/null || true
if grep -q "hello from the script" "$out/pr_q.log"; then pr_ok=0; echo "  -q did not silence it"; fi
if [ "$pr_ok" = 1 ]; then report print-stmt ok; else report "print-stmt" bad; fi

# EXPLAIN ANALYZE must print a plan whatever the pipeline shape, and must move
# no data. At the default -j it used to print nothing at all for an aggregate or
# a LOAD — ten parallel paths, only three of which reported — so whether you got
# output depended on the query. It also used to perform the load.
printf 'g,v\na,10\na,20\nb,30\n' > "$out/ea.csv"
rm -f "$out/ea_out.csv"
ea_ok=1
for q in "SELECT g, v FROM '$out/ea.csv' WHERE v > 5" "SELECT g, COUNT(*) AS n FROM '$out/ea.csv' GROUP BY g"; do
  $B run -c "EXPLAIN ANALYZE $q;" >"$out/ea.log" 2>&1
  grep -q "plan (actuals" "$out/ea.log" || { ea_ok=0; echo "  no plan for: $q"; }
  grep -qE "^(a|b)  *[0-9]" "$out/ea.log" && { ea_ok=0; echo "  printed rows for: $q"; }
done
$B run -c "EXPLAIN ANALYZE LOAD INTO '$out/ea_out.csv' AS SELECT g, v FROM '$out/ea.csv';" >>"$out/ea.log" 2>&1
[ -e "$out/ea_out.csv" ] && { ea_ok=0; echo "  EXPLAIN ANALYZE wrote the sink"; }
if [ "$ea_ok" = 1 ]; then report explain-analyze-plan-only ok; else report "explain-analyze-plan-only" bad; fi

# EXPLAIN is a statement, not just a script prefix: it has to be accepted after
# other statements, explain the query it precedes against the declarations above
# it, and leave those statements running normally. It used to be a parse error,
# which made it useless for any query built on a connection or a CTE.
rm -f "$out/es_ran.csv" "$out/es_never.csv"
es_ok=1
$B run -q -c "LOAD INTO '$out/es_ran.csv' AS SELECT g, v FROM '$out/ea.csv';
              EXPLAIN LOAD INTO '$out/es_never.csv' AS
              WITH big AS (SELECT g, v FROM '$out/ea.csv' WHERE v > 15)
              SELECT g FROM big;" >"$out/es.log" 2>&1 || { es_ok=0; echo "  run failed"; cat "$out/es.log"; }
grep -q "^plan" "$out/es.log" || { es_ok=0; echo "  no plan printed"; }
[ -e "$out/es_ran.csv" ] || { es_ok=0; echo "  the statement before EXPLAIN did not run"; }
[ -e "$out/es_never.csv" ] && { es_ok=0; echo "  EXPLAIN executed the query it explained"; }
$B run -q -c "SELECT g FROM '$out/ea.csv'; EXPLAIN ANALYZE SELECT g, COUNT(*) AS n FROM '$out/ea.csv' GROUP BY g;" >"$out/es2.log" 2>&1
grep -q "plan (actuals" "$out/es2.log" || { es_ok=0; echo "  no actuals for a mid-script EXPLAIN ANALYZE"; }
if [ "$es_ok" = 1 ]; then report explain-statement ok; else report "explain-statement" bad; fi

# NTLM config surface. The handshake itself needs a domain-joined server, which
# the mssql container is not — but the plan-time refusals need no server at all,
# and they are what stops a misconfigured script from ever reaching the wire.
NTLM_CONN="CREATE CONNECTION c TYPE sqlserver OPTIONS (host='h', database='d', auth='ntlm'"
if C_USER=u C_PASS=p $B run -q -c "${NTLM_CONN}); SELECT 1 AS x FROM c.QUERY(\$\$SELECT 1\$\$);" >"$out/ntlm_tls.log" 2>&1; then
  report "ntlm-requires-encryption (accepted plaintext)" bad
elif grep -q "requires an encrypted channel" "$out/ntlm_tls.log"; then
  report ntlm-requires-encryption ok
else
  report "ntlm-requires-encryption (wrong error)" bad; head -2 "$out/ntlm_tls.log"
fi

# A mistyped auth mode used to fall back to a SQL login, so the user got an
# opaque rejection instead of being told the keyword was wrong.
if $B run -q -c "CREATE CONNECTION c TYPE sqlserver OPTIONS (host='h', database='d', auth='ntlmv2', tls='require'); SELECT 1 AS x FROM c.QUERY(\$\$SELECT 1\$\$);" >"$out/ntlm_typo.log" 2>&1; then
  report "ntlm-auth-typo (accepted unknown mode)" bad
elif grep -q 'must be "sql", "aad", "ntlm" or "kerberos"' "$out/ntlm_typo.log"; then
  report ntlm-auth-typo ok
else
  report "ntlm-auth-typo (wrong error)" bad; head -2 "$out/ntlm_typo.log"
fi

# Write dispositions on a file target. `APPEND` used to truncate like every
# other disposition — two runs left only the second one's rows, silently, on the
# keyword documented as the default. A bare `LOAD INTO` and `REPLACE` must still
# truncate; only an explicit `APPEND` accumulates, and only one header.
printf 'id\n1\n2\n3\n' > "$out/app_expected.csv"
printf 'id\n3\n' > "$out/trunc_expected.csv"
rm -f "$out/app.csv" "$out/bare.csv" "$out/rep.csv"
for i in 1 2 3; do brun run -c "LOAD INTO '$out/app.csv' APPEND AS SELECT $i AS id;" || break; done
check append-accumulates "$out/app.csv" "$out/app_expected.csv"

for i in 1 2 3; do brun run -c "LOAD INTO '$out/bare.csv' AS SELECT $i AS id;" || break; done
check append-bare-truncates "$out/bare.csv" "$out/trunc_expected.csv"

for i in 1 2 3; do brun run -c "LOAD INTO '$out/rep.csv' REPLACE AS SELECT $i AS id;" || break; done
check append-replace-truncates "$out/rep.csv" "$out/trunc_expected.csv"

# A .csv.gz target is gzip that the system gzip reads back byte for byte, and so is
# one appended to: a second gzip member continues the stream.
rm -f "$out/out.csv.gz" "$out/out_gz_want.csv"
if brun run -c "LOAD INTO '$out/out.csv.gz' AS SELECT * FROM 'tests/integration/seed.csv';" &&
   brun run -c "LOAD INTO '$out/out.csv' AS SELECT * FROM 'tests/integration/seed.csv';" &&
   gzip -t "$out/out.csv.gz" && gzip -cd "$out/out.csv.gz" | cmp -s - "$out/out.csv"; then
  report csv-gzip-output ok
else report csv-gzip-output bad; fi
printf 'id\n1\n2\n' >"$out/gz_app_want.csv"
rm -f "$out/app.csv.gz"
brun run -c "LOAD INTO '$out/app.csv.gz' APPEND AS SELECT 1 AS id;" && brun run -c "LOAD INTO '$out/app.csv.gz' APPEND AS SELECT 2 AS id;"
gzip -cd "$out/app.csv.gz" >"$out/gz_app.csv" 2>/dev/null
check csv-gzip-append "$out/gz_app.csv" "$out/gz_app_want.csv"

# A parquet footer is written last, so the file cannot be extended in place.
# Refusing at plan time beats silently discarding the previous run — and `check`
# must catch it without touching the filesystem.
rm -f "$out/never.parquet"
if $B check -c "LOAD INTO '$out/never.parquet' APPEND AS SELECT 1 AS id;" >"$out/app_pq.log" 2>&1; then
  report "append-parquet-refused (check accepted it)" bad
elif grep -q "is not supported" "$out/app_pq.log" && [ ! -e "$out/never.parquet" ]; then
  report append-parquet-refused ok
else
  report "append-parquet-refused (wrong message or file created)" bad
  head -2 "$out/app_pq.log"
fi

# Parquet: read the committed fixtures through the CLI. The unit tests decode
# pages directly; this is the only check that the .parquet dispatch, planning and
# sink path all line up. Reference output comes from DuckDB, so a green run means
# basalt agrees with another implementation rather than with itself.
if runs parquet; then
  if brun run -c "LOAD INTO '$out/parquet.csv' AS
SELECT id, name, amt, flag FROM 'src/format/testdata/zstd.parquet' ORDER BY id;"; then
    check parquet "$out/parquet.csv" tests/integration/parquet_expected.csv
  else
    report "parquet (run error)" bad
  fi

  # Same rows, every codec: proves the codec dispatch survives the full pipeline,
  # not just the decoder unit tests.
  for c in uncompressed snappy gzip lz4; do
    if brun run -c "LOAD INTO '$out/parquet_$c.csv' AS
SELECT id, name, amt, flag FROM 'src/format/testdata/$c.parquet' ORDER BY id;"; then
      check "parquet-$c" "$out/parquet_$c.csv" tests/integration/parquet_expected.csv
    else
      report "parquet-$c (run error)" bad
    fi
  done

  # Write path: CSV -> parquet -> read back. Reading our own output only proves
  # self-consistency, so the seed round-trip is checked against tests/integration/expected.csv,
  # which every other backend is held to as well.
  if brun run -c "LOAD INTO '$out/w.parquet' AS SELECT * FROM 'tests/integration/seed.csv';" &&
     brun run -c "LOAD INTO '$out/parquet_rt.csv' AS SELECT * FROM '$out/w.parquet' ORDER BY id;"; then
    check parquet-write "$out/parquet_rt.csv" tests/integration/expected.csv
  else
    report "parquet-write (run error)" bad
  fi

  # Decimals past 18 digits need FIXED_LEN_BYTE_ARRAY: `12.5` in a DECIMAL(38,18)
  # column restates to 1.25e19, which INT64 cannot hold — it was first clamped to
  # 9.223372036854775807 and then rejected outright. DECIMAL(30,20) additionally
  # used to emit scale > precision, a schema no reader accepts.
  printf 'v\n12.5\n' >"$out/dec_in.csv"
  if brun run -c "LOAD INTO '$out/dec_wide.parquet' AS SELECT CAST(v AS DECIMAL(38,18)) AS d FROM '$out/dec_in.csv';" &&
     brun run -c "LOAD INTO '$out/dec_wide.csv' AS SELECT * FROM '$out/dec_wide.parquet';" &&
     brun run -c "LOAD INTO '$out/dec_badscale.parquet' AS SELECT CAST(v AS DECIMAL(30,20)) AS d FROM '$out/dec_in.csv';" &&
     brun run -c "LOAD INTO '$out/dec_badscale.csv' AS SELECT * FROM '$out/dec_badscale.parquet';"; then
    { echo "d"; echo "12.500000000000000000"; } >"$out/dec_wide_expected.csv"
    check parquet-decimal-wide "$out/dec_wide.csv" "$out/dec_wide_expected.csv"
    { echo "d"; echo "12.50000000000000000000"; } >"$out/dec_badscale_expected.csv"
    check parquet-decimal-scale-over-18 "$out/dec_badscale.csv" "$out/dec_badscale_expected.csv"
  else
    report "parquet-decimal-wide (run error)" bad
  fi

  # scale > precision is still no DECIMAL at all, and must say so rather than
  # writing a schema Spark and Arrow reject.
  rm -f "$out/dec_impossible.parquet"
  if $B run -q -c "LOAD INTO '$out/dec_impossible.parquet' AS SELECT CAST(v AS DECIMAL(10,12)) AS d FROM '$out/dec_in.csv';" >"$out/dec_bad.log" 2>&1; then
    report "parquet-decimal-impossible (scale > precision was accepted)" bad
  elif grep -q "DECIMAL scale 12 is larger than its precision 10" "$out/dec_bad.log" && [ ! -e "$out/dec_impossible.parquet" ]; then
    report parquet-decimal-impossible ok
  else
    report "parquet-decimal-impossible (wrong message)" bad
    head -3 "$out/dec_bad.log"
  fi

  # …while a decimal that does fit still round-trips unchanged.
  if brun run -c "LOAD INTO '$out/dec_ok.parquet' AS SELECT CAST(v AS DECIMAL(18,4)) AS d FROM '$out/dec_in.csv';" &&
     brun run -c "LOAD INTO '$out/dec_ok.csv' AS SELECT * FROM '$out/dec_ok.parquet';"; then
    { echo "d"; echo "12.5000"; } >"$out/dec_ok_expected.csv"
    check parquet-decimal-inrange "$out/dec_ok.csv" "$out/dec_ok_expected.csv"
  else
    report "parquet-decimal-inrange (run error)" bad
  fi

  # Parallel aggregate over a multi-row-group file. An ungrouped one (no GROUP
  # BY) returned 0 instead of the row count: lanes fold into a table keyed by
  # the grouping columns, and with none they folded into nothing at all, so the
  # merge emitted the identity. Only wrong above -j 1, and nothing else here
  # combines a local parquet, several row groups and more than one lane.
  if brun run -c "LOAD INTO '$out/vol.parquet' AS SELECT * FROM '$volcsv';" &&
     brun run -j 4 -c "LOAD INTO '$out/pq_par_agg.csv' AS
SELECT COUNT(*) AS rows, SUM(id) AS ids, SUM(val) AS vals FROM '$out/vol.parquet';"; then
    check parquet-parallel-agg "$out/pq_par_agg.csv" "$out/vol_expected.csv"
  else
    report "parquet-parallel-agg (run error)" bad
  fi

  # The grouped form runs through the same lanes and radix merge. Serial is the
  # oracle: one lane cannot disagree with itself about which group a row joins,
  # so any difference is a merge bug. ~9973 distinct keys spread across every
  # lane and partition.
  if brun run -j 1 -c "LOAD INTO '$out/grp_serial.csv' AS
SELECT name, COUNT(*) AS n, SUM(val) AS s FROM '$out/vol.parquet' GROUP BY name ORDER BY name;" &&
     brun run -j 4 -c "LOAD INTO '$out/grp_par.csv' AS
SELECT name, COUNT(*) AS n, SUM(val) AS s FROM '$out/vol.parquet' GROUP BY name ORDER BY name;"; then
    check parquet-parallel-agg-grouped "$out/grp_par.csv" "$out/grp_serial.csv"
  else
    report "parquet-parallel-agg-grouped (run error)" bad
  fi

  # `DISTINCT ON (k)` keeps the *first* row per key. Under -j>1 each lane
  # deduped its own chunk and whichever one reached the merge mutex first
  # supplied the non-key columns, so `v` changed between two -j 8 runs and
  # disagreed with -j 1. Row counts were always right, which is why it hid.
  # Each format is its own oracle: a parallel write interleaves row groups, so
  # dup.parquet is not in dup.csv's row order and "first row per key" is a
  # different row in each. -j 1 vs -j 8 over the *same* file is the comparison
  # that means anything.
  dupcsv="$out/dup.csv"
  { echo "k,v"; awk 'BEGIN{for(i=0;i<400000;i++) printf "%d,%d\n", i%500, i}'; } > "$dupcsv"
  if brun run -c "LOAD INTO '$out/dup.parquet' AS SELECT * FROM '$dupcsv';" &&
     brun run -j 1 -c "LOAD INTO '$out/dist_csv_ser.csv' AS SELECT DISTINCT ON (k) k, v FROM '$dupcsv';" &&
     brun run -j 8 -c "LOAD INTO '$out/dist_csv_par.csv' AS SELECT DISTINCT ON (k) k, v FROM '$dupcsv';" &&
     brun run -j 1 -c "LOAD INTO '$out/dist_pq_ser.csv' AS SELECT DISTINCT ON (k) k, v FROM '$out/dup.parquet';" &&
     brun run -j 8 -c "LOAD INTO '$out/dist_pq_par.csv' AS SELECT DISTINCT ON (k) k, v FROM '$out/dup.parquet';"; then
    check distinct-on-parallel-csv "$out/dist_csv_par.csv" "$out/dist_csv_ser.csv"
    check distinct-on-parallel-parquet "$out/dist_pq_par.csv" "$out/dist_pq_ser.csv"
  else
    report "distinct-on-parallel (run error)" bad
  fi

  # A file written by basalt must also satisfy a different implementation. Skipped
  # rather than failed when duckdb is absent, so the suite stays runnable anywhere.
  if command -v duckdb >/dev/null 2>&1 || [ -x "$HOME/.duckdb/cli/latest/duckdb" ]; then
    DUCK=$(command -v duckdb || echo "$HOME/.duckdb/cli/latest/duckdb")
    # COPY with NULLSTR '' so duckdb renders nulls the way basalt's CSV sink does
    if "$DUCK" -c "COPY (SELECT id, name, val FROM '$out/w.parquet' ORDER BY id) TO '$out/parquet_duck.csv' (FORMAT CSV, HEADER, NULLSTR '');" >/dev/null 2>&1; then
      check parquet-interop "$out/parquet_duck.csv" tests/integration/expected.csv
    else
      report "parquet-interop (duckdb could not read basalt output)" bad
    fi

    # Our own reader agreeing with our own writer proves little about a
    # FIXED_LEN_BYTE_ARRAY decimal — the byte order and width are exactly what a
    # second implementation has to confirm.
    if "$DUCK" -c "COPY (SELECT d FROM '$out/dec_wide.parquet') TO '$out/dec_duck.csv' (FORMAT CSV, HEADER);" >/dev/null 2>&1; then
      check parquet-decimal-wide-interop "$out/dec_duck.csv" "$out/dec_wide_expected.csv"
    else
      report "parquet-decimal-wide-interop (duckdb could not read the decimal)" bad
    fi

    # Reading it back is not enough: duckdb walks page headers and so tolerates
    # chunk sizes that Arrow-based readers (StarRocks, pyarrow) reject. Compare
    # each chunk's declared total_compressed_size against where the next chunk
    # actually starts. They were once 29 bytes apart — one uncounted page header
    # — which surfaced only as "Page was smaller than expected", elsewhere.
    if brun run -c "LOAD INTO '$out/sizes.parquet' AS SELECT * FROM '$volcsv';"; then
      mismatch=$("$DUCK" -noheader -list -c "
        SELECT COUNT(*) FROM (
          SELECT total_compressed_size AS declared,
                 LEAD(COALESCE(dictionary_page_offset, data_page_offset))
                   OVER (ORDER BY COALESCE(dictionary_page_offset, data_page_offset))
                 - COALESCE(dictionary_page_offset, data_page_offset) AS actual
          FROM parquet_metadata('$out/sizes.parquet')
        ) WHERE actual IS NOT NULL AND declared <> actual;" 2>/dev/null)
      if [ "$mismatch" = "0" ]; then
        report parquet-chunk-sizes ok
      else
        report "parquet-chunk-sizes ($mismatch chunk(s) misdeclared)" bad
      fi
    else
      report "parquet-chunk-sizes (run error)" bad
    fi
  else
    echo "SKIP parquet-interop (no duckdb)"
    echo "SKIP parquet-chunk-sizes (no duckdb)"
  fi

  # The DELTA encodings basalt writes by default, and `encodings = 'plain'`, must
  # read back in another implementation: pyarrow, cell for cell against basalt's
  # own reading. Skipped rather than failed when uv is absent, as above.
  if command -v uv >/dev/null 2>&1; then
    if uv run --quiet --with pyarrow python tests/integration/parquet_delta.py "$B" "$out" >"$out/delta.log" 2>&1; then
      report parquet-delta-pyarrow ok
    else
      report parquet-delta-pyarrow bad
      tail -8 "$out/delta.log"
    fi
  else
    echo "SKIP parquet-delta-pyarrow (no uv)"
  fi

  # Parquet over plain HTTP. This used to hit `std.fs.cwd().openFile("http://…")`
  # and fail with FileNotFound — documented as supported, never implemented. The
  # same fixture read locally is the oracle: identical rows, or the range
  # arithmetic is wrong.
  if brun run -c "LOAD INTO '$out/parquet_http.csv' AS
SELECT id, name, amt, flag FROM 'http://127.0.0.1:38080/snappy.parquet' ORDER BY id;"; then
    check parquet-http "$out/parquet_http.csv" tests/integration/parquet_expected.csv
  else
    report "parquet-http (run error)" bad
  fi

  # HTTPS whose server takes only the post-quantum hybrid group X25519MLKEM768:
  # the TLS client must offer it, or the handshake fails.
  docker cp it-pqtls-1:/pki/ca.pem "$out/pq_ca.pem" >/dev/null
  if BASALT_CA_BUNDLE="$out/pq_ca.pem" brun run -c "LOAD INTO '$out/pq_https.csv' AS
SELECT * FROM 'https://localhost:38443/seed.csv' ORDER BY id;"; then
    check https-post-quantum-kex "$out/pq_https.csv" tests/integration/expected.csv
  else
    report "https-post-quantum-kex (run error)" bad
  fi

  # Projection over HTTP: two columns of four. Exercises the point of ranged
  # reads — chunks the query does not touch are never fetched — and would still
  # pass if the reader silently fell back to pulling the whole object, so it is
  # a correctness check, not a transfer-volume one.
  if brun run -c "LOAD INTO '$out/parquet_http_proj.csv' AS
SELECT id, name FROM 'http://127.0.0.1:38080/snappy.parquet' ORDER BY id;"; then
    if cut -d, -f1,2 tests/integration/parquet_expected.csv > "$out/proj_expected.csv"; then
      check parquet-http-projection "$out/parquet_http_proj.csv" "$out/proj_expected.csv"
    fi
  else
    report "parquet-http-projection (run error)" bad
  fi

  # An origin that ignores Range answers 200 with the whole body. The reader has
  # to keep that body and serve every chunk from it — the rows must come out
  # identical to the ranged read above. Multiple row groups matter here: the
  # kept buffer is read again on the next batch, after the batch arena that
  # carried it has been recycled.
  if brun run -c "LOAD INTO '$out/parquet_norange.csv' AS
SELECT id, name, amt, flag FROM 'http://127.0.0.1:38081/snappy.parquet' ORDER BY id;"; then
    check parquet-http-norange "$out/parquet_norange.csv" tests/integration/parquet_expected.csv
  else
    report "parquet-http-norange (run error)" bad
  fi

  # A URL that is not there must report the HTTP fact, not a filesystem one.
  if $B run -q -c "SELECT * FROM 'http://127.0.0.1:38080/absent.parquet';" >"$out/missing.log" 2>&1; then
    report "parquet-http-missing (expected failure, got success)" bad
  elif grep -q "FileNotFound" "$out/missing.log"; then
    report "parquet-http-missing (reported a filesystem error for a URL)" bad
    tail -3 "$out/missing.log"
  else
    report parquet-http-missing ok
  fi
fi

# Arrow: the stream on stdout must be what an independent reader decodes, so the
# seed round-trip goes through pyarrow and is held to the same tests/integration/expected.csv as
# every backend. Rows are re-serialised by hand so the compare is byte-exact.
if runs arrow; then
  if ! command -v uv >/dev/null; then
    report "arrow (uv not installed, skipped)" bad
  elif $B run -q --format arrow -c "SELECT * FROM 'tests/integration/seed.csv' ORDER BY id;" >"$out/seed.arrows" 2>"$out/arrow.log" &&
       uv run --quiet --with pyarrow python - "$out/seed.arrows" "$out/arrow_rt.csv" <<'PY' 2>>"$out/arrow.log"
import sys, pyarrow.ipc as ipc
t = ipc.open_stream(sys.argv[1]).read_all()
t.validate(full=True)
def cell(v):
    if v is None: return ""
    s = str(v)
    return '"' + s.replace('"', '""') + '"' if any(c in s for c in ',"\n') else s
with open(sys.argv[2], "w") as f:
    f.write(",".join(t.column_names) + "\n")
    for row in t.to_pylist():
        f.write(",".join(cell(row[c]) for c in t.column_names) + "\n")
PY
  then
    check arrow "$out/arrow_rt.csv" tests/integration/expected.csv
  else
    report "arrow (run error)" bad
    tail -5 "$out/arrow.log"
  fi

  # Several results back to back: each stream names its statement, kind and
  # position, and ends with a zero-row trailer batch carrying its totals. An
  # EXPLAIN is a result of its own under arrow, a `plan` column.
  if command -v uv >/dev/null &&
     $B run -q --format arrow -c "SELECT id FROM 'tests/integration/seed.csv' ORDER BY id;
  SELECT 'x' AS b FROM RANGE(3);
EXPLAIN SELECT range FROM RANGE(5) WHERE range > 2;
DESCRIBE SELECT 1 AS z;" >"$out/multi.arrows" 2>>"$out/arrow.log" &&
     uv run --quiet --with pyarrow python - "$out/multi.arrows" <<'PY' >"$out/arrow_multi.txt" 2>>"$out/arrow.log"
import sys, pyarrow as pa, pyarrow.ipc as ipc
f = pa.OSFile(sys.argv[1])
while f.tell() < f.size():
    r = ipc.open_stream(f)
    md = {k.decode(): v.decode() for k, v in r.schema.metadata.items()}
    batches, trailer = [], {}
    while True:
        try:
            b, cm = r.read_next_batch_with_custom_metadata()
        except StopIteration:
            break
        if cm is not None:
            trailer = {k.decode(): v.decode() for k, v in cm.items()}
        batches.append(b)
    t = pa.Table.from_batches(batches, r.schema)
    t.validate(full=True)
    assert trailer["basalt.rows"] == str(t.num_rows), (trailer, t.num_rows)
    assert int(trailer["basalt.elapsed_ms"]) >= 0
    print(md["basalt.statement"], md["basalt.kind"], md["basalt.line"], md["basalt.col"], t.column_names[0], t.num_rows > 0)
PY
  then
    printf '0 select 1 1 id True\n1 select 2 3 b True\n2 explain 3 1 plan True\n3 describe 4 1 column True\n' >"$out/arrow_multi_want.txt"
    check "arrow: several results describe themselves" "$out/arrow_multi.txt" "$out/arrow_multi_want.txt"
  else
    report "arrow: several results describe themselves (run error)" bad
    tail -5 "$out/arrow.log"
  fi

  # Arrow IPC as a source and a sink. pyarrow writes the seed as an LZ4-compressed
  # Feather file, basalt reads it back; basalt writes `.arrow`, pyarrow reads it.
  # Both must come out as the seed itself.
  if command -v uv >/dev/null &&
     uv run --quiet --with pyarrow python - "$out/seed.feather" <<'PY' 2>>"$out/arrow.log" &&
import sys, pyarrow.csv as pcsv, pyarrow.feather as feather
feather.write_feather(pcsv.read_csv("tests/integration/seed.csv"), sys.argv[1], compression="lz4")
PY
     $B run -q -j 1 --format csv -c "SELECT * FROM '$out/seed.feather' ORDER BY id;" >"$out/feather_rt.csv" 2>>"$out/arrow.log"; then
    check "arrow: a pyarrow Feather file reads back as the seed" "$out/feather_rt.csv" tests/integration/expected.csv
  else
    report "arrow: a pyarrow Feather file reads back as the seed (run error)" bad
    tail -5 "$out/arrow.log"
  fi
  # Nested parquet columns — lists of structs, maps, any nesting — rebuilt as
  # JSON, cell by cell against pyarrow's reading, in three page layouts.
  if command -v uv >/dev/null && uv run --quiet --with pyarrow python tests/integration/parquet_nested.py "$B" "$out" >"$out/nested.log" 2>&1; then
    report "parquet: nested columns match pyarrow cell for cell" ok
  else
    report "parquet: nested columns match pyarrow cell for cell" bad
    tail -8 "$out/nested.log"
  fi
  # Whole-chunk PLAIN pages of 8-byte numbers, which decode in place, beside the
  # pages that do not: v1 and v2, three codecs, nulls or none, cell by cell.
  if command -v uv >/dev/null && uv run --quiet --with pyarrow python tests/integration/parquet_pages.py "$B" "$out" >"$out/pages.log" 2>&1; then
    report "parquet: whole-chunk pages match pyarrow cell for cell" ok
  else
    report "parquet: whole-chunk pages match pyarrow cell for cell" bad
    tail -8 "$out/pages.log"
  fi
  # WHERE over string chunks tested per dictionary entry, whole-dictionary chunks
  # and ones falling back to PLAIN pages, against the same rows written PLAIN.
  if command -v uv >/dev/null && uv run --quiet --with pyarrow python tests/integration/parquet_dict_filter.py "$B" "$out" >"$out/dictf.log" 2>&1; then
    report "parquet: a WHERE over dictionary chunks keeps the rows it keeps over PLAIN ones" ok
  else
    report "parquet: a WHERE over dictionary chunks keeps the rows it keeps over PLAIN ones" bad
    tail -8 "$out/dictf.log"
  fi
  if command -v uv >/dev/null &&
     brun run -c "LOAD INTO '$out/seed.arrow' AS SELECT * FROM 'tests/integration/seed.csv' ORDER BY id;" &&
     uv run --quiet --with pyarrow python - "$out/seed.arrow" "$out/arrow_sink_rt.csv" <<'PY' 2>>"$out/arrow.log"
import sys, pyarrow.ipc as ipc
t = ipc.open_file(sys.argv[1]).read_all()
t.validate(full=True)
def cell(v):
    if v is None: return ""
    s = str(v)
    return '"' + s.replace('"', '""') + '"' if any(c in s for c in ',"\n') else s
with open(sys.argv[2], "w") as f:
    f.write(",".join(t.column_names) + "\n")
    for row in t.to_pylist():
        f.write(",".join(cell(row[c]) for c in t.column_names) + "\n")
PY
  then
    check "arrow: LOAD INTO .arrow is a file pyarrow reads" "$out/arrow_sink_rt.csv" tests/integration/expected.csv
  else
    report "arrow: LOAD INTO .arrow is a file pyarrow reads (run error)" bad
    tail -5 "$out/arrow.log"
  fi
fi

# What `basalt run` puts on stdout, per --format. No container: the contract under
# test is the CLI's own — rows and nothing else for a program, and a result that is
# the same bytes whether stdout is a pipe or a file.
if runs stdout; then
  sel="SELECT * FROM 'tests/integration/seed.csv' ORDER BY id;"

  # csv is the seed back again: same quoting as a .csv sink, no rule, no footer.
  if $B run -q -j 1 --format csv -c "$sel" >"$out/stdout.csv" 2>"$out/stdout.log"; then
    check "stdout csv" "$out/stdout.csv" tests/integration/expected.csv
  else
    report "stdout csv (run error)" bad
    tail -5 "$out/stdout.log"
  fi

  # tsv carries the same cells; a field holding a comma needs no quotes under a tab.
  if $B run -q -j 1 --format tsv -c "$sel" >"$out/stdout.tsv" 2>>"$out/stdout.log" &&
     $B run -q -j 1 --format csv -c "SELECT * FROM '$out/stdout.tsv' WITH (format = 'csv', delimiter = '\t') ORDER BY id;" >"$out/stdout_tsv_rt.csv" 2>>"$out/stdout.log"; then
    check "stdout tsv" "$out/stdout_tsv_rt.csv" tests/integration/expected.csv
    if grep -q '"beta, gamma"' "$out/stdout.tsv"; then report "stdout tsv quotes only what a tab demands" bad; else report "stdout tsv quotes only what a tab demands" ok; fi
  else
    report "stdout tsv (run error)" bad
    tail -5 "$out/stdout.log"
  fi

  # Nothing but data on stdout: the summary and the logs stay on stderr.
  rows=$(($(wc -l <tests/integration/expected.csv)))
  got=$($B run --format csv -c "LOAD INTO '$out/stdout_side.csv' AS SELECT * FROM 'tests/integration/seed.csv'; $sel" 2>/dev/null | wc -l)
  if [ "$got" -eq "$rows" ]; then report "stdout csv carries rows only beside a LOAD" ok; else report "stdout csv carries rows only beside a LOAD ($got lines, want $rows)" bad; fi

  # A second SELECT appends. Redirected to a file it used to start again at offset
  # 0 and overwrite the first, while the same run through a pipe looked fine.
  for fmt in table csv json; do
    two="SELECT 1 AS first_q; SELECT 2 AS second_q;"
    $B run -q --format "$fmt" -c "$two" >"$out/two_file.$fmt" 2>/dev/null
    $B run -q --format "$fmt" -c "$two" 2>/dev/null | cat >"$out/two_pipe.$fmt"
    if grep -q first_q "$out/two_file.$fmt" && grep -q second_q "$out/two_file.$fmt" &&
       cmp -s "$out/two_file.$fmt" "$out/two_pipe.$fmt"; then
      report "stdout $fmt: two SELECTs to a file match the pipe" ok
    else
      report "stdout $fmt: two SELECTs to a file match the pipe" bad
      head -8 "$out/two_file.$fmt"
    fi
  done

  # `run` prints the whole table however narrow the terminal claims to be; only
  # the REPL fits one. `script` supplies the terminal, so skip where it is missing.
  if command -v script >/dev/null; then
    wide="SELECT range AS id, 'a fairly long value for row ' || range AS a, 'another long value for row ' || range AS b, 'tail-' || range AS last_col FROM RANGE(60);"
    script -qfc "stty cols 40; $B run -q -c \"$wide\"" /dev/null 2>/dev/null | tr -d '\r' >"$out/tty.txt"
    $B run -q -c "$wide" >"$out/pipe.txt" 2>/dev/null
    if cmp -s "$out/tty.txt" "$out/pipe.txt" && grep -q "last_col" "$out/tty.txt" && grep -q "^(60 rows)" "$out/tty.txt"; then
      report "stdout table: a terminal gets the same full table as a pipe" ok
    else
      report "stdout table: a terminal gets the same full table as a pipe" bad
      diff "$out/pipe.txt" "$out/tty.txt" | head -6 || true
    fi
  fi

  # Flags may come before the script, and `-` reads it from stdin wherever it sits.
  printf 'SELECT 1 AS a;\n' >"$out/flags_first.sql"
  got=$($B run -q --format csv "$out/flags_first.sql" 2>&1 | tr '\n' ' ')
  got2=$(printf 'SELECT 2 AS b;\n' | $B run -q --format csv - 2>&1 | tr '\n' ' ')
  if [ "$got" = "a 1 " ] && [ "$got2" = "b 2 " ]; then report "stdout: flags before the script path, and - after flags" ok
  else report "stdout: flags before the script path, and - after flags (got '$got' / '$got2')" bad; fi

  # Under --log-format json a SELECT reports its run too, on stderr, with what the
  # parquet reader was spared; stdout keeps only the rows.
  $B run -q --log-format json --format csv -c "SELECT id FROM '$out/stdout_side.csv';" >/dev/null 2>"$out/sel_summary.log" || true
  if grep -q '"event":"run_complete"' "$out/sel_summary.log"; then report "stdout: a SELECT's run_complete under --log-format json" ok
  else report "stdout: a SELECT's run_complete under --log-format json" bad; tail -3 "$out/sel_summary.log"; fi

  # A long LOAD under --log-format json says how it is going, once a second.
  timeout -k 10 3 $B run --log-format json -c "LOAD INTO '$out/endless.csv' AS SELECT range FROM RANGE(100000000000);" >/dev/null 2>"$out/progress.log" || true
  if grep -q '"event":"progress".*"rows":' "$out/progress.log"; then report "stdout: progress events under --log-format json" ok
  else report "stdout: progress events under --log-format json" bad; head -3 "$out/progress.log"; fi

  # Editor support: `check --format json` is an array of placed diagnostics, and
  # `complete` says what Tab would offer, as JSON.
  if $B check --format json -c "SELECT range FROM RANGE(2);" >"$out/chk_ok.json" 2>/dev/null &&
     ! $B check --format json -c "SELECT nope FROM RANGE(2);" >"$out/chk_bad.json" 2>/dev/null &&
     $B complete -c "SELECT range FROM RANGE(2) ORDER BY ran" >"$out/cmp.json" 2>/dev/null &&
     python3 - "$out" <<'PY' 2>>"$out/jerr.log"
import json, sys
d = sys.argv[1]
assert json.load(open(d + "/chk_ok.json")) == []
bad = json.load(open(d + "/chk_bad.json"))
assert len(bad) == 1 and bad[0]["col"] == 8 and bad[0]["end_col"] == 12, bad
cmp = json.load(open(d + "/cmp.json"))
assert {"text": "range", "kind": "keyword"} in cmp["items"] or any(i["text"].lower() == "range" for i in cmp["items"]), cmp
PY
  then report "stdout: check --format json and complete speak JSON" ok
  else report "stdout: check --format json and complete speak JSON" bad; cat "$out/chk_bad.json" "$out/cmp.json" 2>/dev/null | head -5; fi

  # `check` goes past its first error, parse and analysis alike, and `--known`
  # names tables the script reads without declaring.
  if ! $B check --format json --known enrich -c "SELECT nope FROM RANGE(2);
SELECT x FROM enrich WHERE y > 1;
SELECT 1 +;
SELECT alsonope FROM RANGE(2);" >"$out/chk_many.json" 2>/dev/null &&
     python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
assert [(e["line"], e["msg"].split("`")[1] if "`" in e["msg"] else "syntax") for e in d] == [(1, "nope"), (3, "syntax"), (4, "alsonope")], d
' "$out/chk_many.json"
  then report "stdout: check reports every problem, known tables included" ok
  else report "stdout: check reports every problem, known tables included" bad; cat "$out/chk_many.json"; fi

  # --max-rows: the first N rows of an endless source, at once, then a clean end.
  got=$(timeout -k 10 10 $B run -q --max-rows 3 --format csv -c "SELECT range FROM RANGE(100000000000);" 2>/dev/null | tr '\n' ' ')
  if [ "$got" = "range 0 1 2 " ]; then report "stdout: --max-rows previews an endless source" ok; else report "stdout: --max-rows previews an endless source (got '$got')" bad; fi

  # Under --log-format json an error is one NDJSON object an editor can place:
  # the span of the offending name, on its own line of a multi-line statement.
  $B run --log-format json -c "SELECT id,
       upper(nope) AS u
FROM 'tests/integration/seed.csv';" >/dev/null 2>"$out/jerr.log" || true
  if python3 -c '
import json, sys
e = json.loads(open(sys.argv[1]).read().strip().splitlines()[-1])
assert e["level"] == "error" and e["class"] == "permanent", e
assert (e["line"], e["col"], e["end_line"], e["end_col"]) == (2, 14, 2, 18), e
' "$out/jerr.log" 2>>"$out/jerr.log"; then
    report "stdout: a json-log error carries the offending span" ok
  else
    report "stdout: a json-log error carries the offending span" bad
    tail -3 "$out/jerr.log"
  fi

  if $B run --format xml -c "SELECT 1;" >/dev/null 2>"$out/badfmt.log"; then
    report "stdout: an unknown --format is refused" bad
  elif grep -q "table|json|csv|tsv|arrow" "$out/badfmt.log"; then
    report "stdout: an unknown --format is refused" ok
  else
    report "stdout: an unknown --format is refused" bad
  fi

  # The split-parallel union re-reads each branch's table by key range; a branch that
  # is a query has none, and at -j > 1 it opened an empty path instead.
  printf 'k\n1\n2\n' >"$out/ua.csv"; printf 'k\n3\n' >"$out/ub.csv"
  if $B run -q -j 4 --format csv -c "SELECT k FROM '$out/ua.csv' WHERE k > 1 UNION ALL BY NAME SELECT k FROM '$out/ub.csv';" >"$out/uq.csv" 2>"$out/uq.log" &&
     [ "$(tr -d '\r' <"$out/uq.csv" | paste -sd' ')" = "k 2 3" ]; then
    report "stdout: a union of queries runs at -j 4" ok
  else
    report "stdout: a union of queries runs at -j 4" bad
    cat "$out/uq.log" "$out/uq.csv"
  fi

  # The shell scripts and programs the book prints, run as it prints them.
  if command -v python3 >/dev/null; then
    python3 tests/integration/doc_programs.py "$B" >"$out/doc_programs.log" 2>&1 || true
    grep -E '^(PASS|FAIL|  got|  want) ' "$out/doc_programs.log" || tail -20 "$out/doc_programs.log"
    pass=$((pass + $(grep -c '^PASS ' "$out/doc_programs.log" || true)))
    fail=$((fail + $(grep -c '^FAIL ' "$out/doc_programs.log" || true)))
    grep -q '^==> doc programs:' "$out/doc_programs.log" || { report "doc programs (driver crashed)" bad; tail -20 "$out/doc_programs.log"; }
  fi
fi

# `basalt kernel`: the session protocol a notebook drives. The driver speaks it
# over pipes to the real binary and prints its own PASS/FAIL lines; its session
# catalog cache is driven against the PostgreSQL container.
if runs kernel; then
  if ! command -v python3 >/dev/null; then
    report "kernel (python3 not installed, skipped)" bad
  else
    python3 tests/integration/kernel.py "$B" >"$out/kernel.log" 2>&1 || true
    grep -E '^(PASS|FAIL) ' "$out/kernel.log" || tail -20 "$out/kernel.log"
    pass=$((pass + $(grep -c '^PASS ' "$out/kernel.log" || true)))
    fail=$((fail + $(grep -c '^FAIL ' "$out/kernel.log" || true)))
    grep -q '^==> kernel:' "$out/kernel.log" || { report "kernel (driver crashed)" bad; tail -20 "$out/kernel.log"; }
  fi
fi

echo "==> $pass passed, $fail failed"
[ "$fail" -eq 0 ]
