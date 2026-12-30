"""Drives `basalt kernel` over its stdin/stdout protocol, as a notebook would.

Usage: python3 tests/integration/kernel.py <basalt binary>
Prints PASS/FAIL lines; exits non-zero on any failure. Standard library only.
"""

import hashlib
import http.server
import json
import os
import re
import signal
import tempfile
import threading
import resource
import subprocess
import sys
import time


class Kernel:
    def __init__(self, binary, *args, stderr=subprocess.PIPE, env=None):
        self.p = subprocess.Popen(
            [binary, "kernel", *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            env=env,
        )

    def send(self, **req):
        self.p.stdin.write((json.dumps(req) + "\n").encode())
        self.p.stdin.flush()

    def reply(self):
        """Reads frames until a status: returns (data bytes, status dict).

        The bytes of each finished result, split at its `result` frame, are kept
        on `self.results` as (frame, bytes), `load` frames on `self.loads` and
        `change` frames on `self.changes`."""
        data = b""
        self.results = []
        self.loads = []
        self.changes = []
        pending = b""
        while True:
            line = self.p.stdout.readline()
            if not line:
                raise EOFError("kernel closed stdout")
            h = json.loads(line)
            if h["type"] == "data":
                chunk = self.p.stdout.read(h["len"])
                data += chunk
                pending += chunk
            elif h["type"] == "result":
                self.results.append((h, pending))
                pending = b""
            elif h["type"] == "load":
                self.loads.append(h)
            elif h["type"] == "change":
                self.changes.append(h)
            elif h["type"] == "status":
                return data, h

    def run(self, script, **kw):
        self.send(op="run", script=script, **kw)
        return self.reply()

    def close(self):
        self.send(op="close")
        self.reply()
        self.p.stdin.close()
        return self.p.wait(timeout=10)


passed = failed = 0


def report(name, ok, detail=""):
    global passed, failed
    if ok:
        passed += 1
        print(f"PASS kernel: {name}")
    else:
        failed += 1
        print(f"FAIL kernel: {name} {detail}")


def rows(data):
    return [json.loads(l) for l in data.decode().splitlines() if l]


# The integration PostgreSQL (tests/integration/compose.yaml), which run.sh starts
# for this suite.
PG = "host = '127.0.0.1', port = 35432, user = 'postgres', password = 'it', database = 'it'"


def asked(report):
    """(catalog round trips, session cache nodes) of one EXPLAIN ANALYZE report."""
    trips = sum(1 for l in report.splitlines() if l.endswith(" lookup") or l.endswith(", schema probe"))
    return trips, report.count("catalog cache (#")


class Explained:
    """A kernel whose stderr goes to a file, read back one EXPLAIN ANALYZE at a time."""

    def __init__(self, binary, *args):
        self.path = os.path.join(tempfile.mkdtemp(), "stderr.log")
        with open(self.path, "w") as err:
            self.k = Kernel(binary, "--format", "json", "-j", "1", *args, stderr=err)
        self.pos = 0

    def explain(self, script):
        """The status of running `script` and the (round trips, cache nodes) of its report."""
        _, st = self.k.run(script)
        with open(self.path) as f:
            f.seek(self.pos)
            text = f.read()
            self.pos = f.tell()
        reports = text.split("Summary\n")[1:]
        return st, asked(reports[-1]) if reports else (None, None)


def catalog_cache(binary):
    decl = (f"CREATE CONNECTION kc TYPE postgres OPTIONS ({PG}, join_pushdown = false);\n"
            f"CREATE CONNECTION kj TYPE postgres OPTIONS ({PG});")
    q = "SELECT a.name, b.v FROM {c}.it_kcache_a a JOIN {c}.it_kcache_b b ON a.id = b.id WHERE a.name = 'n7';"
    e = Explained(binary)
    k = e.k
    _, st = k.run(decl + "\nLOAD INTO kc.it_kcache_a REPLACE AS SELECT range AS id, 'n' || CAST(range AS VARCHAR) AS name FROM RANGE(40);\n"
                  "LOAD INTO kc.it_kcache_b REPLACE AS SELECT range AS id, range * 2 AS v FROM RANGE(40);")
    report("catalog cache: the tables load", st["ok"], st)

    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    st2, two = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    report("catalog cache: a join asks its tables' catalogs once; run again it asks nothing and says what it took from the session",
           st1["ok"] and st2["ok"] and one[0] >= 3 and one[1] == 0 and two == (0, 2), (st1, one, two))
    data, st = k.run(q.format(c="kc"))
    report("catalog cache: a query planned on what the session kept answers as before",
           st["ok"] and rows(data) == [{"name": "n7", "v": 14}], (data, st))
    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kj"))
    st2, two = e.explain("EXPLAIN ANALYZE " + q.format(c="kj"))
    report("catalog cache: a pushed-down join's probe of its one query is kept too, by its SQL",
           st1["ok"] and st2["ok"] and one[0] >= 1 and two == (0, 3), (st1, one, two))

    _, st = k.run("LOAD INTO kc.it_kcache_b REPLACE AS SELECT range AS id, range * 3 AS v FROM RANGE(40);")
    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    data, st2 = k.run(q.format(c="kc"))
    report("catalog cache: a LOAD into one of the tables drops what the session kept of its database, asked anew by the next run",
           st["ok"] and st1["ok"] and one[0] >= 3 and one[1] == 0 and rows(data) == [{"name": "n7", "v": 21}], (st, one, data, st2))

    k.run("CALL execute_on('kc', $$SELECT 1$$);")
    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    report("catalog cache: execute_on drops what the session kept of its database", st1["ok"] and one[0] >= 3 and one[1] == 0, (st1, one))

    k.run("SELECT COUNT(*) AS n FROM kc.query('SELECT 1 AS x');")
    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    report("catalog cache: a query read drops what the session kept of its database", st1["ok"] and one[0] >= 3 and one[1] == 0, (st1, one))

    changed = subprocess.run([binary, "run", "-q", "-c", decl + "\nCALL execute_on('kc', $$ALTER TABLE it_kcache_b ALTER COLUMN v TYPE text USING 'w' || v$$);"],
                             capture_output=True, text=True)
    data, st = k.run(q.format(c="kc"))
    data2, st2 = k.run(q.format(c="kc"))
    msg = (st.get("error") or {}).get("msg", "")
    report("catalog cache: a table changed behind the session fails the read saying so, and the next run reads it anew",
           changed.returncode == 0 and not st["ok"] and "changed after its columns were read" in msg and "`v`" in msg
           and st2["ok"] and rows(data2) == [{"name": "n7", "v": "w21"}], (changed.stderr, st, data2, st2))

    k.send(op="reset", id="cr")
    k.reply()
    k.run(decl)
    st1, one = e.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    report("catalog cache: reset forgets what the session kept", st1["ok"] and one[0] >= 3 and one[1] == 0, (st1, one))

    t = Explained(binary, "--catalog-ttl", "1")
    t.k.run(decl)
    st1, one = t.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    st2, two = t.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    time.sleep(1.2)
    st3, three = t.explain("EXPLAIN ANALYZE " + q.format(c="kc"))
    report("catalog cache: an answer older than --catalog-ttl is asked again",
           st1["ok"] and st3["ok"] and one[0] >= 3 and two == (0, 2) and three[0] >= 3 and three[1] == 0, (one, two, three))
    t.k.close()

    _, st = k.run("CALL execute_on('kc', $$DROP TABLE it_kcache_a, it_kcache_b$$);")
    report("catalog cache: the tables are dropped", st["ok"], st)
    k.close()


def table_lets(binary):
    """`LET t = TABLE (...)` in a session: held across scripts, replaced, forgotten."""
    k = Kernel(binary, "--format", "json", "-j", "1")
    d = tempfile.mkdtemp()
    src = os.path.join(d, "src.csv")
    with open(src, "w") as f:
        f.write("id,grp\n" + "".join(f"{i},g{i % 3}\n" for i in range(30)))
    _, st = k.run(f"-- training rows\nLET t = TABLE (SELECT id, grp FROM '{src}' WHERE id >= 6);", id="tl1")
    report("table LET: a cell declares it, marked a table with the rows it holds",
           st["ok"] and st.get("declared") == [{"kind": "let", "name": "t", "table": True, "rows": 24}], st)
    data, st = k.run(f"LOAD INTO '{d}/train.csv' AS SELECT * FROM t;\nSELECT count(*) AS n FROM t;", id="tl2")
    with open(os.path.join(d, "train.csv")) as f:
        saved = f.read().count("\n")
    report("table LET: a later cell reads the rows held, its query not run again",
           st["ok"] and rows(data) == [{"n": 24}] and st.get("rows_read") == 0 and saved == 25, (data, st))

    q = "SELECT grp FROM t WHERE id > 0"
    k.send(op="hover", id="th", script=q, pos=q.index(" t ") + 1)
    _, st = k.reply()
    h = st.get("hover") or {}
    report("table LET: hover shows its columns and the rows the session holds",
           h.get("kind") == "let" and h.get("type") == "table" and h.get("rows") == 24 and h.get("doc") == "training rows"
           and [(c["name"], c["type"]) for c in h.get("columns") or []] == [("id", "int"), ("grp", "string")], st)
    k.send(op="definition", id="td", script=q, pos=q.index(" t ") + 1)
    _, st = k.reply()
    report("table LET: definition is where the cell that declared it named it",
           st.get("definition") == {"file": "session", "line": 2, "col": 5, "end_line": 2, "end_col": 6, "id": "tl1"}, st)
    k.send(op="complete", id="tc", script="SELECT * FROM t", pos=15)
    _, st = k.reply()
    items = (st.get("complete") or {}).get("items", [])
    k.send(op="complete", id="tc2", script="SELECT g FROM t", pos=8)
    _, st2 = k.reply()
    cols = [(i["text"], i["kind"]) for i in (st2.get("complete") or {}).get("items", [])]
    k.send(op="complete", id="tc3", script="SELECT $", pos=8)
    _, st3 = k.reply()
    report("table LET: complete offers it as a table, its rows beside it, and its columns, never as `$t`",
           {"text": "t", "kind": "table", "detail": "table LET, 24 rows"} in items and ("grp", "column") in cols
           and all(i["text"] != "$t" for i in (st3.get("complete") or {}).get("items", [])), (st, st2, st3))
    k.send(op="check", id="tk", script="SELECT nope FROM t;\nSELECT $t AS v;")
    _, st = k.reply()
    msgs = [(x["line"], x["msg"]) for x in st.get("diagnostics") or []]
    report("table LET: check types a read of it by the columns held, and refuses `$t`",
           st["ok"] and len(msgs) == 2 and msgs[0] == (1, "unknown field `nope`") and msgs[1][0] == 2
           and "`$t` names table LET `t`" in msgs[1][1], st)
    k.send(op="format", id="tf", script="select grp   from t;")
    _, st = k.reply()
    report("table LET: format reads it as the session's table", st["ok"] and st.get("formatted"), st)

    _, st = k.run("LET t = TABLE (SELECT 1 AS a);", id="tl3")
    data, st2 = k.run("SELECT * FROM t;")
    report("table LET: declared anew, it holds the new query's rows in place of the old",
           st.get("declared") == [{"kind": "let", "name": "t", "table": True, "rows": 1}] and rows(data) == [{"a": 1}], (st, data, st2))
    _, st = k.run("LET t = 5;")
    data, st2 = k.run("SELECT $t AS v;")
    _, st3 = k.run("SELECT * FROM t;")
    report("table LET: a scalar LET of the name replaces it, as one LET replaces another",
           st["ok"] and rows(data) == [{"v": 5}] and not st3["ok"] and "unknown source `t`" in st3["error"]["msg"], (st, data, st3))
    _, st = k.run("LET t = TABLE (SELECT 2 AS b);")
    data, st2 = k.run("SELECT * FROM t;")
    _, st3 = k.run("SELECT $t AS v;")
    report("table LET: and a table LET replaces a scalar one",
           rows(data) == [{"b": 2}] and not st3["ok"] and "`FROM t`" in st3["error"]["msg"], (data, st3))
    _, st = k.run("LET u = TABLE (SELECT 'no' AS x FROM nope);")
    _, st2 = k.run("SELECT * FROM u;")
    report("table LET: one whose declaration does not stand is neither declared nor held",
           not st["ok"] and not st2["ok"], (st, st2))
    data, st = k.run(f"LET t = TABLE (SELECT nope FROM '{src}');\nSELECT * FROM t;")
    _, st2 = k.run(f"LET t = TABLE (SELECT nope FROM '{src}');")
    data3, st3 = k.run("SELECT * FROM t;")
    report("table LET: declared anew by a query that fails, the cell fails saying why, never reading the rows held, which the session keeps",
           not st["ok"] and "unknown field `nope`" in st["error"]["msg"] and not data
           and not st2["ok"] and "unknown field `nope`" in st2["error"]["msg"]
           and rows(data3) == [{"b": 2}], (st, data, st2, st3))
    data, st = k.run("LET t = TABLE (WITH w AS (SELECT 5 AS n) SELECT n FROM w); SELECT * FROM t;")
    data2, st2 = k.run("SELECT * FROM t;")
    _, st3 = k.run("LET x = (WITH w AS (SELECT 6 AS n) SELECT n FROM w);")
    data4, _ = k.run("SELECT $x AS v;")
    report("table LET: one whose query holds a WITH is declared and held, and so is a scalar LET's",
           st.get("declared") == [{"kind": "let", "name": "t", "table": True, "rows": 1}] and rows(data) == [{"n": 5}]
           and rows(data2) == [{"n": 5}] and st3.get("declared") == [{"kind": "let", "name": "x"}] and rows(data4) == [{"v": 6}],
           (st, data2, st3, data4))

    k.send(op="reset", id="tr")
    _, st = k.reply()
    _, st2 = k.run("SELECT * FROM t;")
    report("table LET: reset lets the held rows go", st["ok"] and not st2["ok"] and "unknown source `t`" in st2["error"]["msg"], st2)
    k.close()


def scan_cache(binary, lanes):
    """`--scan-cache`: a file or lake read held across scripts, checked by version."""
    tag = f"scan cache -j {lanes}"
    k = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "256MB")
    o = Kernel(binary, "--format", "json", "-j", lanes)
    d = tempfile.mkdtemp()
    src = os.path.join(d, "src.csv")
    with open(src, "w") as f:
        f.write("id,grp,amt,note\n" + "".join(f"{i},g{i % 7},{i % 101}.5,n{i % 13}\n" for i in range(200000)))
    pq = os.path.join(d, "t.parquet")
    _, st = o.run(f"LOAD INTO '{pq}' AS SELECT * FROM '{src}';")
    report(f"{tag}: the parquet file is written", st["ok"], st)

    q = (f"PARAM lo INT DEFAULT 0; PARAM hi INT DEFAULT 0;\n"
         f"SELECT grp, sum(amt) AS s, count(*) AS n FROM '{pq}' WHERE id BETWEEN $lo AND $hi GROUP BY grp ORDER BY grp;")

    def both(script, **kw):
        got, st = k.run(script, **kw)
        want, ost = o.run(script, **kw)
        return rows(got), st, rows(want), ost

    got, st, want, _ = both(q, params={"lo": 0, "hi": 199999})
    c = st.get("scan_cache") or {}
    report(f"{tag}: a first read is held, its rows as a plain read gives them",
           st["ok"] and got == want and len(got) == 7 and c.get("misses") == 1 and c.get("hits") == 0 and c.get("entries") == 1, (st, got[:2], want[:2]))
    got, st, want, _ = both(q, params={"lo": 5000, "hi": 7000})
    c = st.get("scan_cache") or {}
    report(f"{tag}: a later read with other PARAM values is served from memory, filtered by them",
           st["ok"] and got == want and c.get("hits") == 1 and c.get("misses") == 0 and st.get("rows_read") == 0, (st, got[:2], want[:2]))

    wide = f"SELECT note, count(*) AS n FROM '{pq}' WHERE id % 4000 < 50 GROUP BY note ORDER BY note;"
    got, st, want, _ = both(wide)
    c = st.get("scan_cache") or {}
    report(f"{tag}: a read of a column the entry lacks reads both sets into one entry",
           st["ok"] and got == want and c.get("misses") == 1 and c.get("entries") == 1, (st, got[:2], want[:2]))
    got, st, want, _ = both(q, params={"lo": 1, "hi": 3})
    c = st.get("scan_cache") or {}
    report(f"{tag}: the wider entry serves the narrower read", st["ok"] and got == want and c.get("hits") == 1, (st, got, want))

    star = f"SELECT * FROM '{pq}' WHERE id IN (3, 4) ORDER BY id;"
    got, st, want, _ = both(star)
    report(f"{tag}: SELECT * reads every column, each one as a plain read gives it",
           st["ok"] and got == want and len(got) == 2 and list(got[0]) == ["id", "grp", "amt", "note"], (st, got, want))

    join = (f"SELECT a.grp, count(*) AS n FROM '{pq}' a JOIN '{pq}' b ON a.id = b.id + 1 "
            f"WHERE a.id < 1000 GROUP BY a.grp ORDER BY a.grp;")
    both(join)
    got, st, want, _ = both(join)
    report(f"{tag}: a file joined to itself reads as a plain join does", st["ok"] and got == want and len(got) == 7, (st, got, want))

    with open(src, "w") as f:
        f.write("id,grp,amt,note\n" + "".join(f"{i},h{i % 3},{i % 11}.5,m{i % 5}\n" for i in range(1000)))
    _, st = o.run(f"LOAD INTO '{pq}' AS SELECT * FROM '{src}';")
    got, st, want, _ = both(q, params={"lo": 10, "hi": 90000})
    c = st.get("scan_cache") or {}
    report(f"{tag}: a file rewritten is read anew, never its old rows",
           st["ok"] and got == want and [r["grp"] for r in got] == ["h0", "h1", "h2"] and c.get("misses") == 1 and c.get("hits") == 0, (st, got, want))

    csv_q = f"SELECT grp, count(*) AS n FROM '{src}' WHERE amt > 3 GROUP BY grp ORDER BY grp;"
    both(csv_q)
    got, st, want, _ = both(csv_q)
    c = st.get("scan_cache") or {}
    report(f"{tag}: a CSV read is held too", st["ok"] and got == want and c.get("hits") == 1, (st, got, want))

    lake = os.path.join(d, "lake/")
    _, st = o.run(f"LOAD INTO '{lake}' WITH (format = 'delta') AS SELECT * FROM '{src}' WHERE id < 100;")
    lq = f"SELECT count(*) AS n, sum(id) AS s FROM '{lake}' WHERE grp <> 'zz';"
    both(lq)
    got, st, want, _ = both(lq)
    c = st.get("scan_cache") or {}
    report(f"{tag}: a Delta table's read is held for its version", st["ok"] and got == want and got == [{"n": 100, "s": 4950}] and c.get("hits") == 1, (st, got))
    _, st = o.run(f"INSERT INTO '{lake}' SELECT * FROM '{src}' WHERE id BETWEEN 100 AND 104;")
    got, st, want, _ = both(lq)
    c = st.get("scan_cache") or {}
    report(f"{tag}: a Delta commit is read at its new version", st["ok"] and got == want and got == [{"n": 105, "s": 5460}] and c.get("misses") == 1, (st, got, want))

    n_of = f"SELECT count(*) AS n, sum(id) AS s FROM '{lake}' WHERE grp <> 'zz';"
    for what, change, n in (("UPDATE", f"UPDATE '{lake}' SET grp = 'zz' WHERE id < 3;", 102), ("DELETE", f"DELETE FROM '{lake}' WHERE id < 10;", 95), ("CALL", f"CALL delta_restore('{lake}', 1);", 105)):
        got, st = k.run(f"{n_of} {change} {n_of}")
        report(f"{tag}: a script that reads a held Delta table, changes it by {what} and reads it again sees the change", st["ok"] and [x["n"] for x in rows(k.results[-1][1])] == [n], (st, got))
        k.run(n_of)

    log = os.path.join(d, "explain.log")
    with open(log, "w") as err:
        ek = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "256MB", stderr=err)
    ek.run(lq)
    _, st = ek.run(f"EXPLAIN ANALYZE {lq}")
    ek.close()
    with open(log) as f:
        text = f.read()
    report(f"{tag}: EXPLAIN ANALYZE names a read the cache serves", st["ok"] and "scan cache hit" in text, text[-800:])

    k.send(op="reset", id="sr")
    k.reply()
    _, st = k.run(lq)
    c = st.get("scan_cache") or {}
    report(f"{tag}: reset empties the cache", st["ok"] and c.get("misses") == 1 and c.get("entries") == 1, st)
    k.close()

    small = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "4KB")
    got, st = small.run(q, params={"lo": 10, "hi": 90000})
    want, _ = o.run(q, params={"lo": 10, "hi": 90000})
    c = st.get("scan_cache") or {}
    report(f"{tag}: a read past the budget is read as before and not held",
           st["ok"] and rows(got) == rows(want) and c.get("entries") == 0 and c.get("bytes") == 0, (st, got))
    small.close()
    _, st = o.run("SELECT 1 AS v;")
    report(f"{tag}: without the flag the status has no scan_cache", st["ok"] and "scan_cache" not in st, st)
    o.close()


def scan_cache_selective(binary, lanes):
    """`--scan-cache` under filters that skip row groups: such reads go past the cache
    until they add up to a whole one, and one that cannot fit is not tried."""
    tag = f"scan cache -j {lanes}"
    o = Kernel(binary, "--format", "json", "-j", lanes)
    d = tempfile.mkdtemp()
    pq = os.path.join(d, "t.parquet")
    make = (f"LOAD INTO '{pq}' AS SELECT range AS id, 'k' || lpad(CAST(range AS VARCHAR), 8, '0') AS k, "
            f"range % 97 AS v, 'text number ' || CAST(range AS VARCHAR) AS t FROM RANGE(1000000);")
    _, st = o.run(make)
    _, st2 = o.run(f"SELECT count(*) AS n, sum(id) AS s FROM '{pq}';")
    groups = st2["cost"]["row_groups_read"]
    report(f"{tag}: a sorted file of many row groups is written", st["ok"] and groups >= 8, (st, st2))

    def counts(st):
        c = st.get("scan_cache") or {}
        return c.get("misses"), c.get("hits"), c.get("entries")

    one = "k00123456"
    shapes = {
        "a WHERE": f"SELECT id, v FROM '{pq}' WHERE k = '{one}';",
        "an IN list": f"SELECT id, v FROM '{pq}' WHERE k IN ('{one}', 'k00123999');",
        "a PARAM": f"PARAM k0 STRING DEFAULT '{one}';\nSELECT id, v FROM '{pq}' WHERE k = $k0;",
        "a WHERE past a join": f"SELECT p.id, b.w FROM '{pq}' p JOIN (VALUES ('{one}', 1), ('zz', 2)) b(k, w) ON b.k = p.k WHERE p.k = '{one}';",
        "a WHERE on a joined side": f"SELECT p.id, b.w FROM (VALUES ('{one}', 1), ('zz', 2)) b(k, w) JOIN '{pq}' p ON b.k = p.k WHERE p.k = '{one}';",
        "a CTE's WHERE": f"WITH c AS (SELECT id, k FROM '{pq}' WHERE k = '{one}') SELECT id FROM c;",
        "a WHERE on a CTE": f"WITH c AS (SELECT id, k FROM '{pq}') SELECT id FROM c WHERE k = '{one}';",
        "a windowed CTE's WHERE": f"WITH c AS (SELECT id, row_number() OVER (ORDER BY id) AS r FROM '{pq}' WHERE k = '{one}') SELECT id, r FROM c WHERE r = 1;",
        "a WHERE under a windowed CTE of a CTE": f"WITH b AS (SELECT id, k FROM '{pq}'), c AS (SELECT id, sum(id) OVER () AS s FROM b WHERE k = '{one}') SELECT id, s FROM c WHERE s > 0;",
        "the WHERE of a windowed CTE under a joined one": f"WITH c AS (SELECT id, k, sum(id) OVER () AS s FROM '{pq}' WHERE k = '{one}'), e AS (SELECT id, k FROM c WHERE s > 0) SELECT e.id, b.w FROM (VALUES ('{one}', 1), ('zz', 2)) b(k, w) JOIN e ON e.k = b.k;",
    }
    for name, script in shapes.items():
        k = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "256MB")
        got, st = k.run(script)
        want, _ = o.run(script)
        report(f"{tag}: {name} that skips row groups reads past the cache",
               st["ok"] and rows(got) == rows(want) and len(rows(got)) >= 1 and counts(st) == (0, 0, 0)
               and st["cost"]["row_groups_read"] == 1, (st, rows(got), rows(want)))
        k.close()

    k = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "256MB")
    ran, same = [], True
    for i in range(2 * groups):
        script = f"SELECT id, v FROM '{pq}' WHERE k = 'k{(i * 100003) % 1000000:08d}';"
        got, st = k.run(script)
        want, _ = o.run(script)
        same = same and st["ok"] and rows(got) == rows(want) and len(rows(got)) == 1
        ran.append(counts(st)[:2])
    first = ran.index((1, 0)) if (1, 0) in ran else -1
    report(f"{tag}: reads let past fill the cache once they add up to a whole one, and the rest are served by it",
           same and groups - 3 <= first <= groups + 1 and ran[:first] == [(0, 0)] * first and ran[first + 1:] == [(0, 1)] * (2 * groups - first - 1), (groups, ran))

    _, st = o.run(make.replace("range % 97", "range % 89"))
    script = f"SELECT id, v FROM '{pq}' WHERE k = '{one}';"
    got, st = k.run(script)
    want, _ = o.run(script)
    report(f"{tag}: a filtered read of the file rewritten goes past its old rows",
           st["ok"] and rows(got) == rows(want) == [{"id": 123456, "v": 123456 % 89}] and counts(st) == (0, 0, 0), (st, rows(got), rows(want)))
    script = f"SELECT count(*) AS n, sum(v) AS s FROM '{pq}';"
    got, st = k.run(script)
    want, _ = o.run(script)
    report(f"{tag}: a read no filter narrows is held at once", rows(got) == rows(want) and counts(st) == (1, 0, 1), (st, rows(got), rows(want)))
    k.close()

    small = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "12MB")
    wide = f"SELECT count(DISTINCT t) AS n, max(k) AS m, sum(id) AS s FROM '{pq}';"
    got, st = small.run(wide)
    want, ost = o.run(wide)
    narrow = f"SELECT sum(v) AS s FROM '{pq}';"
    got2, st2 = small.run(narrow)
    want2, _ = o.run(narrow)
    report(f"{tag}: columns the footer shows cannot fit are read once, not tried, and others of the file are still held",
           st["ok"] and rows(got) == rows(want) and counts(st) == (0, 0, 0) and st["cost"]["row_groups_read"] == groups
           and st["cost"]["bytes_read"] <= ost["cost"]["bytes_read"] * 1.1
           and rows(got2) == rows(want2) and counts(st2) == (1, 0, 1), (st, ost, st2))
    small.close()
    o.close()


class Store:
    """An S3 endpoint over folder `root`: HEAD and ranged GET, each answer with an ETag
    of the object as it stands. `log` has the method of every request."""

    def __init__(self, root):
        self.log = log = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def log_message(self, *a):
                pass

            def do_HEAD(self):
                self.answer(False)

            def do_GET(self):
                self.answer(True)

            def answer(self, body):
                log.append(self.command)
                with open(os.path.join(root, os.path.basename(self.path)), "rb") as f:
                    data = f.read()
                m = re.match(r"bytes=(\d*)-(\d*)$", self.headers.get("Range") or "")
                a, b = 0, len(data) - 1
                if m:
                    a, b = (int(m[1]), int(m[2])) if m[1] else (max(0, len(data) - int(m[2])), b)
                self.send_response(206 if m else 200)
                if m:
                    self.send_header("Content-Range", f"bytes {a}-{b}/{len(data)}")
                self.send_header("Content-Length", str(b - a + 1))
                self.send_header("ETag", '"' + hashlib.md5(data).hexdigest() + '"')
                self.end_headers()
                if body:
                    self.wfile.write(data[a:b + 1])

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.env = dict(os.environ, AWS_ENDPOINT_URL=f"http://127.0.0.1:{self.server.server_port}",
                        AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="y", AWS_REGION="auto")

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def scan_cache_requests(binary, lanes):
    """`--scan-cache` over an object store asks for an object's ETag by itself only when
    it holds the object, and a read's own requests bring it otherwise."""
    tag = f"scan cache -j {lanes} over a store"
    d = tempfile.mkdtemp()
    o = Kernel(binary, "--format", "json", "-j", lanes)

    def write(by):
        _, st = o.run(f"LOAD INTO '{d}/t.parquet' AS SELECT range AS id, range * {by} % 4294967296 AS v FROM RANGE(1000000);")
        return st["ok"]

    def want(script):
        return rows(o.run(script.replace("s3://data/", d + "/"))[0])

    wrote = write(2654435761)
    store = Store(d)
    k = Kernel(binary, "--format", "json", "-j", lanes, "--scan-cache", "256MB", env=store.env)

    def read(script):
        store.log.clear()
        got, st = k.run(script)
        c = st.get("scan_cache") or {}
        return rows(got) == want(script), store.log.count("HEAD"), store.log.count("GET"), c.get("misses"), c.get("hits")

    one = "SELECT v FROM 's3://data/t.parquet' WHERE id = 123456;"
    past = [read(one) for _ in range(2)]
    report(f"{tag}: a read that goes past the cache sends no HEAD, the first time or later",
           wrote and all(r[0] and r[1] == 0 and r[2] >= 1 and r[3:] == (0, 0) for r in past), past)
    whole = "SELECT count(*) AS n, sum(v) AS s FROM 's3://data/t.parquet';"
    miss, hit = read(whole), read(whole)
    report(f"{tag}: a read held anew sends no HEAD, one served by the cache nothing else",
           miss[0] and miss[1] == 0 and miss[3:] == (1, 0) and hit == (True, 1, 0, 0, 1), (miss, hit))
    wrote = write(2654435769)
    anew, again = read(whole), read(whole)
    report(f"{tag}: an object written again is read anew, then held",
           wrote and anew[0] and anew[1] == 1 and anew[3:] == (1, 0) and again == (True, 1, 0, 0, 1), (anew, again))
    k.close()
    o.close()
    store.close()


def scan_cache_remote(binary, base):
    """`--scan-cache` over an object store: a blob checked by its ETag, a Delta table by its log."""
    tag = f"scan cache {base.split(':')[0]}"
    k = Kernel(binary, "--format", "json", "-j", "4", "--scan-cache", "256MB")
    o = Kernel(binary, "--format", "json", "-j", "4")
    blob = base + "sc.parquet"
    _, st = o.run(f"LOAD INTO '{blob}' AS SELECT range AS id, range % 5 AS g, 'text ' || CAST(range AS VARCHAR) AS t FROM range(50000);")
    report(f"{tag}: the blob is written", st["ok"], st)
    q = f"PARAM m INT DEFAULT 0;\nSELECT g, count(*) AS n FROM '{blob}' WHERE id >= $m GROUP BY g ORDER BY g;"

    def both(script, **kw):
        got, st = k.run(script, **kw)
        want, _ = o.run(script, **kw)
        return rows(got), st, rows(want)

    got, st, want = both(q, params={"m": 10})
    got2, st2, want2 = both(q, params={"m": 40000})
    c1, c2 = st.get("scan_cache") or {}, st2.get("scan_cache") or {}
    report(f"{tag}: a blob read is held, then served for other PARAM values",
           st["ok"] and st2["ok"] and got == want and got2 == want2 and c1.get("misses") == 1 and c2.get("hits") == 1, (st, st2))
    report(f"{tag}: a Parquet blob is held in the columns the query takes, as its footer names them", 0 < c1.get("bytes", 0) < 1000000, st)
    _, st = o.run(f"LOAD INTO '{blob}' AS SELECT range AS id, 7 AS g FROM range(30);")
    got, st, want = both(q, params={"m": 0})
    c = st.get("scan_cache") or {}
    report(f"{tag}: a blob written again has a new ETag and is read anew",
           st["ok"] and got == want and got == [{"g": 7, "n": 30}] and c.get("misses") == 1, (st, got))
    lake = base + "sc_lake/"
    _, st = o.run(f"LOAD INTO '{lake}' WITH (format = 'delta') AS SELECT range AS id FROM range(100);")
    lq = f"SELECT count(*) AS n, sum(id) AS s FROM '{lake}' WHERE id >= 0;"
    both(lq)
    got, st, want = both(lq)
    c = st.get("scan_cache") or {}
    report(f"{tag}: a Delta table on the store is held for its version", st["ok"] and got == want == [{"n": 100, "s": 4950}] and c.get("hits") == 1, (st, got))
    _, st = o.run(f"INSERT INTO '{lake}' SELECT range + 100 AS id FROM range(5);")
    got, st, want = both(lq)
    c = st.get("scan_cache") or {}
    report(f"{tag}: its next commit is read anew", st["ok"] and got == want == [{"n": 105, "s": 5460}] and c.get("misses") == 1, (st, got))
    k.close()
    o.close()


def store_remote(binary, base):
    """`--store` over an object store: one kernel refreshes the copies of materialized views,
    the others read them in the source's place, sandboxed or not, while they change."""
    tag = f"store {base.split(':')[0]}"
    d = tempfile.mkdtemp()
    store = os.path.join(d, "store")
    one, many = base + "mv/one.parquet", base + "mv/years/"
    decl = (f"CREATE MATERIALIZED VIEW one REFRESH EVERY 1 MINUTE AS SELECT * FROM '{one}';\n"
            f"CREATE MATERIALIZED VIEW years REFRESH EVERY 1 MINUTE AS SELECT * FROM '{many}';\n")
    refresh = "REFRESH MATERIALIZED VIEW one, years;"
    o = Kernel(binary, "--format", "json", "-j", "4")
    k = Kernel(binary, "--format", "json", "-j", "4", "--store", store)
    w = Kernel(binary, "--format", "json", "--store", store, "--store-write")
    standby = Kernel(binary, "--format", "json", "--store", store, "--store-write")

    def write(n):
        ok = True
        for path, y in ((one, 0), (many + "2024.parquet", 2024), (many + "2025.parquet", 2025)):
            ok = o.run(f"LOAD INTO '{path}' AS SELECT range AS id, {n} AS v, {y} AS y FROM range({250000 + n});")[1]["ok"] and ok
        return ok

    def outcomes(kernel):
        got, st = kernel.run(refresh)
        return [x["outcome"] for x in rows(got)], st

    report(f"{tag}: the sources are written", write(1))
    qs = [f"SELECT v, count(*) AS n, sum(id) AS s FROM '{one}' GROUP BY v;", f"SELECT y, v, count(*) AS n FROM '{many}' GROUP BY y, v ORDER BY y;",
          f"SELECT max(id) AS m FROM '{many}2025.parquet' WHERE id % 1000 = 7;"]
    want = [rows(o.run(q)[0]) for q in qs]
    _, st = w.run(decl)
    _, st2 = standby.run(decl)
    first, st3 = outcomes(w)
    report(f"{tag}: the first refresh copies a file and a folder", st["ok"] and st2["ok"] and first == ["copied", "copied"], (first, st3))
    got = [k.run(q) for q in qs]
    report(f"{tag}: a kernel that knows no view reads the copies, the rows the source gives",
           [rows(g) for g, _ in got] == want and all(s.get("store") == {"copy": 1, "source": 0} for _, s in got), got)
    a, b = k.run(f"SELECT * FROM '{many}1999.parquet';")[1], o.run(f"SELECT * FROM '{many}1999.parquet';")[1]
    report(f"{tag}: a file the copied folder lacks is missing, as in the store", not a["ok"] and a["error"]["msg"] == b["error"]["msg"], (a, b))
    again, _ = outcomes(w)
    report(f"{tag}: a refresh with nothing new copies nothing", again == ["unchanged", "unchanged"], again)
    write(2)
    old = rows(k.run(qs[0])[0])
    changed, _ = outcomes(w)
    new = rows(k.run(qs[0])[0])
    report(f"{tag}: a new version is read once a refresh has copied it", old == want[0] and changed == ["copied", "copied"] and new == rows(o.run(qs[0])[0]) and new != old, (old, changed, new))

    pre = os.path.join(d, "prelude.sql")
    with open(pre, "w") as f:
        f.write(decl)
    box = Kernel(binary, "--format", "json", "--store", store, "--sandbox", pre)
    seen, stop, bad = set(), threading.Event(), []

    def reads(kernel, q):
        while not stop.is_set():
            got, st = kernel.run(q)
            if not st["ok"]:
                bad.append(st)
                return
            r = rows(got)
            if len({x["v"] for x in r}) != 1 or any(x["n"] != 250000 + x["v"] for x in r):
                bad.append(r)
            seen.add(r[0]["v"])

    ts = [threading.Thread(target=reads, args=(k, qs[1])), threading.Thread(target=reads, args=(box, "SELECT y, v, count(*) AS n FROM years GROUP BY y, v ORDER BY y;"))]
    for t in ts:
        t.start()
    for n in range(3, 9):
        write(n)
        outcomes(w)
    stop.set()
    for t in ts:
        t.join()
    report(f"{tag}: scripts read one whole version each while it is replaced, a sandboxed kernel's too, started before", not bad and len(seen) > 1, (bad[:2], seen))
    waits, _ = outcomes(standby)
    w.p.kill()
    w.p.wait()
    taken, _ = outcomes(standby)
    report(f"{tag}: a second refresher is told the store is busy, and takes over once the first is killed", waits == ["busy", "busy"] and taken == ["unchanged", "unchanged"], (waits, taken))

    lake = base + "mv/lake/"
    o.run(f"LOAD INTO '{lake}' WITH (format = 'delta') REPLACE AS SELECT range AS id, 1 AS v FROM range(100);")
    copied = rows(standby.run(f"CREATE MATERIALIZED VIEW lake REFRESH EVERY 1 MINUTE AS SELECT * FROM '{lake}'; REFRESH MATERIALIZED VIEW lake;")[0])
    for path, end in ((one, ""), (lake, " WHERE id < 50")):
        o.run(f"UPDATE '{path}' SET v = 20{end};")
        q = f"SELECT v, count(*) AS n, sum(id) AS s FROM '{path}' GROUP BY v ORDER BY v;"
        before = k.run(q)[1]
        got, st = k.run(f"UPDATE '{path}' SET v = 30 WHERE id < 10; DELETE FROM '{path}' WHERE id = 11; {q}")
        after, _ = k.run(q)
        held = rows(o.run(q)[0])
        report(f"{tag}: a script changes {'a Delta table' if end else 'a file'} another changed since its copy, and reads what it wrote, as the next does",
               copied[0]["outcome"] == "copied" and before.get("store") == {"copy": 1, "source": 0} and st["ok"] and rows(got) == rows(after) == held and {x["v"] for x in held} >= {20, 30},
               (copied, before, st, rows(got), rows(after), held))
    for x in (o, k, standby, box):
        x.close()


def store_catalog(binary, catalog, table, folder):
    """`--store` holding a copy of a catalog table's folder: by its catalog name the
    table is read, and written, as its catalog says it is now."""
    d = tempfile.mkdtemp()
    store = os.path.join(d, "store")
    o = Kernel(binary, "--format", "json")
    w = Kernel(binary, "--format", "json", "--store", store, "--store-write")

    def write(v):
        return o.run(f"{catalog} LOAD INTO {table} AS SELECT range AS id, {v} AS v FROM range(100);")[1]

    made = write(1)
    got, st = w.run(f"CREATE MATERIALIZED VIEW t REFRESH EVERY 1 MINUTE AS SELECT * FROM '{folder}'; REFRESH MATERIALIZED VIEW t;")
    copied = rows(got) if st["ok"] else st
    write(2)
    q = "SELECT v, count(*) AS n FROM {} GROUP BY v ORDER BY v;"
    k = Kernel(binary, "--format", "json", "--store", store)
    path, st = k.run(q.format(f"'{folder}'"))
    report("store iceberg: the folder's copy answers for its path", made["ok"] and st["ok"] and rows(path) == [{"v": 1, "n": 100}] and st.get("store") == {"copy": 1, "source": 0}, (made, copied, st, path))
    now, st = k.run(f"{catalog} {q.format(table)}")
    report("store iceberg: a catalog's table is read as the catalog has it, though its folder's copy is older", st["ok"] and rows(now) == [{"v": 1, "n": 100}, {"v": 2, "n": 100}], (st, now))
    k.close()
    k = Kernel(binary, "--format", "json", "--store", store)
    now, st = k.run(f"{catalog} UPDATE {table} SET v = 3 WHERE id < 10; {q.format(table)}")
    report("store iceberg: and so it is written", st["ok"] and rows(now) == [{"v": 1, "n": 90}, {"v": 2, "n": 90}, {"v": 3, "n": 20}], (st, now))
    for x in (o, w, k):
        x.close()


def cost(binary):
    """Every run's status carries its `cost`: CPU time, bytes read, bytes of output and
    the row groups Parquet reads read and skipped."""
    k = Kernel(binary, "--format", "csv", "-j", "4")
    d = tempfile.mkdtemp()
    src = os.path.join(d, "c.csv")
    with open(src, "w") as f:
        f.write("id,grp,amt\n" + "".join(f"{i},g{i % 7},{i % 101}\n" for i in range(300000)))
    pq = os.path.join(d, "c.parquet")
    w = subprocess.run([binary, "run", "-q", "-j", "1", "-c", f"LOAD INTO '{pq}' AS SELECT * FROM '{src}';"], capture_output=True, text=True)
    report("cost: the parquet file is written, a row group per 100,000 rows", w.returncode == 0, w.stderr)
    data, st = k.run(f"SELECT grp, sum(amt) AS s FROM '{src}' GROUP BY grp ORDER BY grp;")
    c = st.get("cost") or {}
    report("cost: a CSV read counts the file read, the output its data frames carry, and CPU time",
           st["ok"] and c.get("bytes_read", 0) >= os.path.getsize(src) and c.get("bytes_out") == len(data) and c.get("cpu_ms", -1) >= 0, c)
    data, st = k.run(f"SELECT count(*) AS n, sum(amt) AS s FROM '{pq}' WHERE id < 1000;")
    c = st.get("cost") or {}
    report("cost: a Parquet read counts its row groups read and skipped, and reads less than the file",
           st["ok"] and c.get("row_groups_read") == 1 and c.get("row_groups_skipped") == 2 and 0 < c.get("bytes_read", 0) < os.path.getsize(pq), c)
    data, st = k.run("SELECT 1 AS x;")
    c = st.get("cost") or {}
    report("cost: a run that reads nothing reads next to nothing", st["ok"] and c.get("bytes_read", 1 << 30) < 64 * 1024 and c.get("bytes_out") == len(data), c)
    _, st = k.run(f"SELECT * FROM '{os.path.join(d, 'missing.csv')}';")
    report("cost: a failed run's status carries its cost too", not st["ok"] and "cost" in st, st)
    k.close()


def result_columns(binary):
    """A `result` frame names its columns and their types, as DESCRIBE does."""
    k = Kernel(binary, "--format", "json", "-j", "1")
    q = "SELECT CAST(1.5 AS DECIMAL(10,2)) AS d, DATE '2026-01-02' AS t, 'x' AS s, 1 AS s"
    _, st = k.run(f"{q};")
    got = k.results[0][0].get("columns")
    want = [{"name": "d", "type": "decimal(10,2)"}, {"name": "t", "type": "date"}, {"name": "s", "type": "string"}, {"name": "s", "type": "int"}]
    report("result columns: names and types in select order, a repeated name kept", st["ok"] and got == want, (got, st))
    report("result columns: the status's results leave them out", all("columns" not in r for r in st["results"]), st)
    data, st = k.run(f"DESCRIBE {q};")
    report("result columns: the types are the ones DESCRIBE prints", [(r["column"], r["type"]) for r in rows(data)] == [(c["name"], c["type"]) for c in want], data)
    _, st = k.run(f"SELECT * FROM ({q.replace(', 1 AS s', '')}) x WHERE 1 = 0;")
    h = k.results[0][0]
    report("result columns: a result of no rows has them too", st["ok"] and h["rows"] == 0 and h.get("columns") == want[:3], (h, st))
    names = [f"a_rather_long_column_name_{i}" for i in range(300)]
    _, st = k.run("SELECT " + ", ".join(f"{i} AS {n}" for i, n in enumerate(names)) + ";")
    got = [c["name"] for c in (k.results[0][0].get("columns") or [])] if k.results else None
    report("result columns: a wide result's frame is whole", st["ok"] and got == names, (len(got or []), st["ok"]))
    for fmt in ["arrow", "csv", "tsv", "table", "parquet", "xlsx"]:
        _, st = k.run("SELECT 1 AS a, 'x' AS b;", format=fmt)
        got = k.results[0][0].get("columns") if k.results else None
        report(f"result columns: the same in {fmt}", st["ok"] and got == [{"name": "a", "type": "int"}, {"name": "b", "type": "string"}], (got, st))
    _, st = k.run("EXPLAIN SELECT 1 AS a;", format="arrow")
    got = k.results[0][0].get("columns") if k.results else None
    report("result columns: an Arrow EXPLAIN's one column", st["ok"] and got == [{"name": "plan", "type": "string"}], (got, st))
    k.close()


def sandbox(binary):
    """`--sandbox prelude.sql`: requests read only what the prelude serves."""
    d = tempfile.mkdtemp()
    src = os.path.join(d, "o.csv")
    with open(src, "w") as f:
        f.write("id,grp,amt\n" + "".join(f"{i},g{i % 3},{i % 50}\n" for i in range(3000)))
    pq = os.path.join(d, "o.parquet")
    w = subprocess.run([binary, "run", "-q", "-j", "1", "-c", f"LOAD INTO '{pq}' AS SELECT * FROM '{src}';"], capture_output=True, text=True)
    report("sandbox: its data is written", w.returncode == 0, w.stderr)
    prelude = os.path.join(d, "prelude.sql")
    with open(prelude, "w") as f:
        f.write(f"-- the tables this kernel serves\n"
                f"CREATE VIEW orders AS SELECT id, grp, amt FROM '{pq}';\n"
                f"CREATE FUNCTION in_group(g STRING) RETURNS TABLE AS SELECT * FROM '{pq}' WHERE grp = $g;\n"
                f"LET groups = TABLE (SELECT DISTINCT grp FROM '{src}');\n")
    k = Kernel(binary, "--format", "json", "-j", "2", "--sandbox", prelude)
    data, st = k.run("SELECT count(*) AS n, sum(amt) AS s FROM orders WHERE amt >= $least;", params={"least": 40})
    report("sandbox: a view is read, a request's param typed by its JSON value", st["ok"] and rows(data) == [{"n": 600, "s": 26700}], (st, data))
    data, st = k.run("SELECT count(*) AS n FROM in_group('g1');")
    report("sandbox: a prelude table function is called", st["ok"] and rows(data) == [{"n": 1000}], (st, data))
    data, st = k.run("WITH big AS (SELECT * FROM orders WHERE amt > 45) SELECT g.grp, count(*) AS n FROM groups g JOIN big b ON g.grp = b.grp GROUP BY g.grp ORDER BY g.grp;")
    report("sandbox: a table LET joins a CTE of a view", st["ok"] and [r["grp"] for r in rows(data)] == ["g0", "g1", "g2"], (st, data))
    for name, script, want in [
        ("a file path", f"SELECT * FROM '{src}';", "reads no file or URL; query one of the tables this kernel serves: orders, in_group, groups"),
        ("a URL", "SELECT * FROM 'http://127.0.0.1:1/x.csv';", "reads no file or URL"),
        ("a path hidden in a CTE", f"WITH x AS (SELECT * FROM '{src}') SELECT * FROM x;", "reads no file or URL"),
        ("env()", "SELECT env('HOME') AS h;", "`env()` reaches outside the query"),
        ("a declaration", "CREATE VIEW mine AS SELECT * FROM orders;", "a request declares nothing"),
        ("a PARAM", "PARAM p INT DEFAULT 1;\nSELECT $p AS p;", "a request declares nothing"),
        ("a write", f"LOAD INTO '{os.path.join(d, 'out.csv')}' AS SELECT * FROM orders;", "a request only reads"),
        ("an include", f"@include '{prelude}';\nSELECT 1 AS a;", "`@include` is refused"),
    ]:
        _, st = k.run(script)
        msg = (st.get("error") or {}).get("msg", "")
        report(f"sandbox: {name} is refused, naming the rule", not st["ok"] and want in msg, st)
    _, st = k.run("SELECT * FROM mine;")
    report("sandbox: a refused declaration never reaches the session", not st["ok"] and not os.path.exists(os.path.join(d, "out.csv")), st)
    k.send(op="check", id="c1", script="SELECT 1 AS a;\nSELECT * FROM orders o JOIN 'x.csv' b ON o.id = b.id;")
    _, st = k.reply()
    diags = st.get("diagnostics") or []
    report("sandbox: check reports the refusal where the request wrote it", len(diags) == 1 and diags[0].get("line") == 2 and "reads no file" in diags[0].get("msg", ""), st)
    k.send(op="check", id="c2", script="SELECT * FROM orders WHERE amt > $least;", params={"least": 1})
    _, st = k.reply()
    report("sandbox: check accepts what may run", st.get("diagnostics") == [], st)
    for op in ["hover", "complete", "definition", "reset"]:
        k.send(op=op, id=op, script="SELECT * FROM orders;", pos=15)
        _, st = k.reply()
        report(f"sandbox: `{op}` is refused", not st["ok"] and "sandbox:" in (st.get("error") or {}).get("msg", ""), st)
    _, st = k.run("SELECT 1 AS a;", params={"bad name": 1})
    report("sandbox: a param whose name is no identifier is refused", not st["ok"], st)
    k.close()
    for name, text, want in [
        ("a PARAM", "PARAM x INT DEFAULT 1;\n", "a sandbox prelude only declares"),
        ("a query", "SELECT 1 AS a;\n", "a sandbox prelude only declares"),
        ("an include", f"@include '{prelude}';\n", "is one file"),
        ("a broken view", "CREATE VIEW v AS SELECT * FROM nope;\n", "line 1"),
        ("a file a caller names", "CREATE VIEW v AS SELECT 1 AS a;\nCREATE FUNCTION h(p STRING) RETURNS TABLE AS SELECT * FROM lines($p);\n",
         "line 2, column 46: sandbox: `lines()` in a prelude reads a file written in the call"),
    ]:
        bad = os.path.join(d, "bad.sql")
        with open(bad, "w") as f:
            f.write(text)
        p = subprocess.run([binary, "kernel", "--sandbox", bad], input="", capture_output=True, text=True, timeout=30)
        report(f"sandbox: a prelude with {name} stops the kernel, saying why", p.returncode == 2 and want in p.stderr, (p.returncode, p.stderr))


def sandbox_files(binary):
    """`--sandbox` on Linux: the kernel opens only the files its prelude reads and
    writes only in its own spill folder."""
    if not sys.platform.startswith("linux"):
        return
    d = tempfile.mkdtemp()
    parts = os.path.join(d, "parts")
    os.mkdir(parts)
    one = os.path.join(d, "one.csv")
    with open(one, "w") as f:
        f.write("a\n1\n2\n")
    with open(os.path.join(parts, "p1.csv"), "w") as f:
        f.write("a\n10\n")
    with open(os.path.join(d, "other.csv"), "w") as f:
        f.write("a\n5\n")
    prelude = os.path.join(d, "prelude.sql")
    with open(prelude, "w") as f:
        f.write(f"CREATE VIEW one AS SELECT * FROM '{one}';\nCREATE VIEW parts AS SELECT * FROM '{parts}/*.csv';\n")
    k = Kernel(binary, "--format", "json", "-j", "1", "--op-memory", "1MB", "--sandbox", prelude)
    data, st = k.run("SELECT sum(a) AS s FROM one;")
    report("sandbox files: a view over a file the prelude names is read", st["ok"] and rows(data) == [{"s": 3}], st)
    with open(f"/proc/{k.p.pid}/status") as f:
        status = f.read()
    report("sandbox files: the kernel runs with no_new_privs, as Landlock asks", "NoNewPrivs:\t1" in status, status)
    with open(os.path.join(parts, "p2.csv"), "w") as f:
        f.write("a\n20\n")
    data, st = k.run("SELECT sum(a) AS s FROM parts;")
    report("sandbox files: a file that appears in a pattern's folder is read", st["ok"] and rows(data) == [{"s": 30}], st)
    with open(one + ".new", "w") as f:
        f.write("a\n9\n")
    os.replace(one + ".new", one)
    _, st = k.run("SELECT * FROM one;")
    report("sandbox files: a file replaced by a rename is another file, which the kernel may not open",
           not st["ok"] and "AccessDenied" in st["error"]["msg"], st)
    data, st = k.run("SELECT x, h FROM (SELECT r.range AS x, md5(CAST(r.range AS STRING)) AS h FROM range(100000) r) s ORDER BY h;", max_rows=1)
    spill = os.environ.get("TMPDIR", "/tmp").rstrip("/") + f"/basalt-sandbox-{os.getuid()}"
    mode = os.stat(spill).st_mode & 0o777 if os.path.isdir(spill) else None
    report("sandbox files: a sort past --op-memory spills in the kernel's own folder, private to its user",
           st["ok"] and len(rows(data)) == 1 and mode == 0o700, (st, mode))
    k.close()
    missing = os.path.join(d, "missing.sql")
    with open(missing, "w") as f:
        f.write(f"CREATE VIEW one AS SELECT * FROM '{one}';\nCREATE VIEW gone AS SELECT * FROM '{os.path.join(d, 'nowhere', 'x.csv')}';\n")
    p = subprocess.run([binary, "kernel", "--sandbox", missing], input="", capture_output=True, text=True, timeout=30)
    report("sandbox files: a prelude file that does not exist stops the kernel at its line",
           p.returncode == 2 and ", line 2, column" in p.stderr and "does not exist" in p.stderr, (p.returncode, p.stderr))


def memory_limits(binary):
    """A run's `op_memory` and `spill_cap` are its own, never above the kernel's flags."""
    k = Kernel(binary, "--format", "json", "-j", "1", "--op-memory", "64MB", "--spill-cap", "1GB")
    _, st = k.run("SELECT 1 AS x;", op_memory="128MB")
    report("memory limits: a request asking more operator memory than the kernel's flag is refused, naming both",
           not st["ok"] and st["error"]["msg"].startswith("`op_memory` 128 MB is above this kernel's --op-memory 64 MB"), st)
    _, st = k.run("SELECT 1 AS x;", spill_cap=2 << 30)
    report("memory limits: a request asking more spill than the kernel's flag is refused, naming both",
           not st["ok"] and st["error"]["msg"].startswith("`spill_cap` 2 GB is above this kernel's --spill-cap 1 GB"), st)
    _, st = k.run("SELECT 1 AS x;", op_memory="lots")
    report("memory limits: a size that does not parse is refused", not st["ok"] and "byte count or a size" in st["error"]["msg"], st)
    sort = "SELECT x FROM (SELECT range * 7919 % 400000 AS x FROM RANGE(400000)) ORDER BY x;"
    _, st = k.run(sort, op_memory="1MB", spill_cap="4KB", max_rows=1)
    report("memory limits: a sort held to the request's 1 MB spills, and past its 4 KB spill cap fails",
           not st["ok"] and "--spill-cap" in st["error"]["msg"], st)
    data, st = k.run(sort, max_rows=1)
    report("memory limits: the same sort under the kernel's own flags runs", st["ok"] and rows(data) == [{"x": 0}], (data, st))
    k.close()


def byte_cap(binary):
    """`max_bytes` stops a result at the last row that keeps its output within that many
    bytes, as `max_rows` stops it by rows; `--max-bytes` sets it for every run."""
    endless = "SELECT range FROM RANGE(100000000000);"
    k = Kernel(binary, "--format", "csv", "-j", "4")
    data, st = k.run(endless, max_bytes=1000)
    n = st["results"][0]["rows"] if st.get("results") else -1
    report("max_bytes: an endless CSV result keeps the rows that fit in 1000 bytes, and says it was cut",
           st["ok"] and st.get("truncated") is True and k.results[0][0]["truncated"] is True
           and len(data) <= 1000 < len(data) + len(f"{n}\n") and len(data.splitlines()) == n + 1, (len(data), st))
    for fmt, slack in (("json", 0), ("arrow", 512)):
        t0 = time.time()
        data, st = k.run(endless, format=fmt, max_bytes=1000)
        report(f"max_bytes: an endless {fmt} result stops within 1000 bytes and says it was cut",
               st["ok"] and st.get("truncated") is True and k.results and k.results[0][0]["truncated"] is True
               and 0 < len(data) <= 1000 + slack and st["results"][0]["rows"] > 0 and time.time() - t0 < 10, (len(data), st))
    uneven = "SELECT CASE WHEN range % 7 = 3 THEN repeat('x', 60) ELSE CAST(range AS STRING) END AS s FROM RANGE(60000);"
    whole, _ = k.run(uneven)
    cuts = [(m, k.run(uneven, max_bytes=m)[0]) for m in range(100, 400, 7)]
    holed = [(m, d[-60:]) for m, d in cuts if not whole.startswith(d)]
    report("max_bytes: a cut result is the first rows, no later row that still fits after one that did not", not holed, holed[:2])
    data, st = k.run("SELECT range FROM RANGE(3);", max_bytes="1KB")
    report("max_bytes: a result that fits is whole and not cut", st["ok"] and st.get("truncated") is False and data == b"range\n0\n1\n2\n", (data, st))
    data, st = k.run("SELECT range FROM RANGE(3);", max_bytes=0)
    report("max_bytes: 0 keeps no row of a result", st["ok"] and st.get("truncated") is True and data == b"range\n", (data, st))
    _, st = k.run("SELECT 1 AS x;", format="table", max_bytes=1000)
    report("max_bytes: a table result, laid out when it closes, is refused before running",
           not st["ok"] and "laid out whole when it closes" in st["error"]["msg"], st)
    k.close()

    k = Kernel(binary, "--format", "json", "-j", "1", "--max-bytes", "2KB")
    data, st = k.run("SELECT range FROM RANGE(50000);")
    report("--max-bytes: every run's results stop within it", st["ok"] and st.get("truncated") is True and 2000 < len(data) <= 2048, (len(data), st))
    data, st = k.run("SELECT range FROM RANGE(50000);", max_bytes="8MB")
    report("--max-bytes: a request's max_bytes overrides it", st["ok"] and st.get("truncated") is False and len(rows(data)) == 50000, st)
    k.close()
    p = subprocess.run([binary, "kernel", "--format", "parquet", "--max-bytes", "1KB"], capture_output=True, text=True, input="")
    report("--max-bytes: a kernel whose results are laid out when they close refuses it",
           p.returncode == 2 and "--max-bytes counts a result's bytes as they are written" in p.stderr, p.stderr)


def capped_reads(binary):
    """A row cap and a LIMIT end the read of a large file with the rows they want, on
    every lane count, and give the same rows at each."""
    d = tempfile.mkdtemp()
    p = os.path.join(d, "big.parquet")
    k1, k4 = (Kernel(binary, "--format", "csv", "-j", j) for j in ("1", "4"))
    _, st = k1.run(f"LOAD INTO '{p}' AS SELECT range AS id, range % 1000 AS g, 'v' || CAST(range AS STRING) AS s FROM RANGE(4000000);")
    size = os.path.getsize(p)
    for what, q, kw, few in (
        ("max_rows over a plain read", f"SELECT * FROM '{p}';", {"max_rows": 100}, True),
        ("max_rows over a filter", f"SELECT id, s FROM '{p}' WHERE g < 500;", {"max_rows": 1000}, True),
        ("max_bytes over a filter", f"SELECT id, s FROM '{p}' WHERE g < 500;", {"max_bytes": 5000}, True),
        ("LIMIT past a filter that keeps much", f"SELECT id, s FROM '{p}' WHERE g > 3 LIMIT 50 OFFSET 7;", {}, True),
        ("LIMIT past a filter that keeps little", f"SELECT id, s FROM '{p}' WHERE g = 7 LIMIT 3000;", {}, False),
        ("LIMIT of more rows than there are", f"SELECT id, s FROM '{p}' WHERE g = 7 LIMIT 5000;", {}, False),
        ("LIMIT past a join", f"SELECT a.id, b.s FROM '{p}' a JOIN (SELECT * FROM '{p}' WHERE id < 100) b ON a.g = b.id LIMIT 90;", {}, False),
    ):
        one, s1 = k1.run(q, **kw)
        four, s4 = k4.run(q, **kw)
        read = (s4.get("cost") or {}).get("bytes_read", size)
        report(f"capped reads: {what} gives the rows one lane gives" + (", reading a part of the file" if few else ""),
               st["ok"] and s1["ok"] and s4["ok"] and one == four and len(four) > 100 and s1["truncated"] == s4["truncated"] and (not few or read < size / 3), (len(one), len(four), read, size, s4))
    k1.close()
    k4.close()


def file_table(binary):
    """The table of open files is as large as it gets before the kernel has threads: grown
    later, each time holds up every lane that opens a file."""
    if not os.path.exists("/proc/self/status"):
        return
    k = Kernel(binary)
    try:
        k.run("SELECT 1 AS a;")
        with open(f"/proc/{k.p.pid}/status") as f:
            room = next(int(ln.split()[1]) for ln in f if ln.startswith("FDSize:"))
    finally:
        k.close()
    soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    want = 4096 if soft == resource.RLIM_INFINITY else min(4096, soft)
    report("room for open files from the start", room >= want, f"{room} of {want}")


def run_limits(binary):
    """`timeout_ms` and `max_scan_bytes` cancel a run past its deadline or once it has
    read that many bytes, as a `cancel` does, and its status names the limit."""
    endless = "SELECT COUNT(*) AS n FROM RANGE(100000000000);"
    k = Kernel(binary, "--format", "json", "-j", "1")
    t0 = time.time()
    _, st = k.run(endless, id="slow", timeout_ms=300)
    took = time.time() - t0
    report("timeout_ms: a run past its deadline is cancelled and its status says timeout",
           st.get("id") == "slow" and st["ok"] is False and st.get("cancelled") is True and st.get("limit") == "timeout"
           and st.get("elapsed_ms", 0) >= 300 and took < 5, (took, st))
    data, st = k.run("SELECT 1 AS v;", timeout_ms=10000)
    report("timeout_ms: a run that finishes in time is unchanged", st["ok"] and rows(data) == [{"v": 1}] and "limit" not in st, st)
    _, st = k.run("LET held = TABLE (SELECT COUNT(*) AS n FROM RANGE(100000000000));", timeout_ms=300)
    _, st2 = k.run("SELECT n FROM held;")
    report("timeout_ms: a declaration's query past its deadline is cancelled too, and its table LET is not kept",
           st.get("cancelled") is True and st.get("limit") == "timeout" and not st2["ok"], (st, st2))
    k.send(op="run", id="manual", script=endless, timeout_ms=60000)
    time.sleep(0.3)
    k.send(op="cancel", id="manual")
    _, st = k.reply()
    report("timeout_ms: a cancel before the deadline names no limit", st.get("cancelled") is True and "limit" not in st, st)

    d = tempfile.mkdtemp()
    src = os.path.join(d, "scan.csv")
    with open(src, "w") as f:
        f.write("id,grp\n" + "".join(f"{i},g{i % 5}\n" for i in range(200000)))
    size = os.path.getsize(src)
    t0 = time.time()
    _, st = k.run(f"SELECT COUNT(*) AS n FROM (SELECT id FROM '{src}' UNION ALL SELECT range AS id FROM RANGE(100000000000));",
                  max_scan_bytes=size // 2, timeout_ms=20000)
    c = st.get("cost") or {}
    report("max_scan_bytes: a run that has read past it is cancelled and its status says max_scan_bytes",
           st.get("cancelled") is True and st.get("limit") == "max_scan_bytes" and c.get("bytes_read", 0) >= size // 2 and time.time() - t0 < 10, st)
    data, st = k.run(f"SELECT COUNT(*) AS n FROM '{src}';", max_scan_bytes="1GB")
    report("max_scan_bytes: a run that reads less than it is unchanged", st["ok"] and rows(data) == [{"n": 200000}] and "limit" not in st, st)
    _, st = k.run("SELECT 1 AS v;", max_scan_bytes="lots")
    report("max_scan_bytes: a size that does not parse is refused", not st["ok"] and "`max_scan_bytes` must be" in st["error"]["msg"], st)
    data, st = k.run("SELECT 2 AS v;")
    report("run limits: the session goes on after runs they cancelled", st["ok"] and rows(data) == [{"v": 2}], st)
    k.close()


def main(binary):
    k = Kernel(binary, "--format", "json", "-j", "1")

    # Declarations persist: the connection, function and param of one script are
    # in scope for the next.
    _, st = k.run(
        "CREATE CONNECTION files TYPE http OPTIONS (base_url = 'http://127.0.0.1:1');\n"
        "CREATE FUNCTION dbl(x) AS x * 2;\n"
        "PARAM n INT DEFAULT 3;\n"
        "LET k = 10;",
        id="decl",
    )
    names = sorted(d["name"] for d in st.get("declared", []))
    report("a declaration-only script reports what it declared", st["ok"] and names == ["dbl", "files", "k", "n"], st)

    data, st = k.run("SELECT dbl($n) + $k AS v;", id="use")
    report("a later script sees earlier declarations", st["ok"] and rows(data) == [{"v": 16}], (data, st))

    data, st = k.run("SELECT dbl($n) AS v;", id="p", params={"n": 21})
    report("params bind per script", st["ok"] and rows(data) == [{"v": 42}], (data, st))
    data, _ = k.run("SELECT $n AS v;")
    report("a bound param does not leak into the next script", rows(data) == [{"v": 3}], data)
    data, st = k.run("SELECT $n AS v;", params={"m": 5})
    report("a params key no PARAM declares is refused, not run on the default",
           not st["ok"] and not data and "`params.m`" in st["error"]["msg"], (data, st))
    _, st = k.run("SELECT 1 AS v;", params={"k": 5})
    report("a params key naming a LET is refused", not st["ok"] and "is a LET" in st["error"]["msg"], st)
    _, st = k.run("PARAM fresh INT DEFAULT 1;", params={"nope": 1})
    _, st2 = k.run("SELECT $fresh AS f;")
    report("a refused params key keeps the script's declarations out of the session",
           not st["ok"] and not st2["ok"], (st, st2))

    # Several results in one script arrive in order, before the status.
    data, st = k.run("SELECT 1 AS a;\nSELECT 2 AS b;\nSELECT 3 AS c;")
    report("several results in one script", st["ok"] and rows(data) == [{"a": 1}, {"b": 2}, {"c": 3}], data)

    # Each result is closed by a `result` frame, so NDJSON rows of different
    # results never run together; its line counts in the script as sent, even
    # with declarations replayed ahead of it.
    k.run("SELECT 1 AS a;\n\n   SELECT 2 AS b;")
    got = [(h["statement"], h["kind"], h["line"], h["col"], h["rows"], rows(b)) for h, b in k.results]
    report(
        "each result is closed by a result frame with its own position",
        got == [(0, "select", 1, 1, 1, [{"a": 1}]), (1, "select", 3, 4, 1, [{"b": 2}])],
        got,
    )
    _, st = k.run("DESCRIBE SELECT 1 AS z;")
    report("the status lists the script's results", [r["kind"] for r in st.get("results", [])] == ["describe"], st)

    # A row cap keeps the first rows, stops reading, and says it cut; an
    # aggregate under it still counts every input row.
    data, st = k.run("SELECT range FROM RANGE(100000000000);", max_rows=3)
    report(
        "max_rows previews an endless source",
        st["ok"] and st.get("truncated") is True and rows(data) == [{"range": 0}, {"range": 1}, {"range": 2}]
        and k.results[0][0]["truncated"] is True,
        st,
    )
    data, st = k.run("SELECT range % 3 AS g, COUNT(*) AS n FROM RANGE(30000) GROUP BY g ORDER BY g;", max_rows=2)
    report("a capped aggregate still counts every row", rows(data) == [{"g": 0, "n": 10000}, {"g": 1, "n": 10000}], data)
    data, st = k.run("SELECT range FROM RANGE(3); SELECT range AS r FROM RANGE(2);", max_rows=3)
    report(
        "a result that fits is not truncated, and a cut does not leak into the next",
        st["ok"] and st.get("truncated") is False and len(rows(data)) == 5,
        (data, st),
    )

    # The same CTE name in two scripts: each sees its own.
    k.run("WITH t AS (SELECT 1 AS x) SELECT x FROM t;")
    data, st = k.run("WITH t AS (SELECT 2 AS x) SELECT x FROM t;")
    report("a CTE name can be reused by a later script", st["ok"] and rows(data) == [{"x": 2}], (data, st))

    # Errors are located in the script as sent, not in the replayed declarations.
    data, st = k.run("SELECT 1 AS a;\n\nSELECT nope FROM RANGE(2);", id="err")
    e = st.get("error") or {}
    report(
        "a runtime error is located in the script's own lines",
        not st["ok"] and e.get("line") == 3 and e.get("file") == "script" and "nope" in e.get("msg", ""),
        st,
    )
    report("a script with a static error runs none of its statements", rows(data) == [], data)
    _, st = k.run("SELECT range,\n       upper(nope) AS u\nFROM RANGE(3);")
    e = st.get("error") or {}
    report(
        "an unknown column is underlined exactly, on its own line",
        (e.get("line"), e.get("col"), e.get("end_line"), e.get("end_col")) == (2, 14, 2, 18),
        e,
    )
    _, st = k.run("SELECT frobnicate(1) AS x;")
    e = st.get("error") or {}
    report("an unknown function underlines its name", (e.get("col"), e.get("end_col")) == (8, 18), e)
    _, st = k.run("SELECT FROM WHERE;")
    report("a parse error fails the script, not the session", not st["ok"] and st["error"].get("line") == 1, st)
    _, st = k.run("SELECT dbl(1) AS v;")
    report("the session survives errors", st["ok"], st)

    # A redeclaration replaces the old one.
    k.run("CREATE OR REPLACE FUNCTION dbl(x) AS x * 3;")
    data, _ = k.run("SELECT dbl(2) AS v;")
    report("a redeclaration replaces the stored one", rows(data) == [{"v": 6}], data)

    # A script-level format override.
    data, st = k.run("SELECT 1 AS a, 'x' AS b;", format="csv")
    report("format overrides per script", st["ok"] and data == b"a,b\n1,x\n", data)

    # Cancel stops a running script (an aggregate that drains its input inside
    # one pull) and the session carries on.
    k.send(op="run", id="long", script="SELECT COUNT(*) AS n FROM RANGE(100000000000);")
    time.sleep(0.5)
    k.send(op="cancel", id="long")
    t0 = time.time()
    _, st = k.reply()
    report("cancel stops a running aggregate", st.get("cancelled") is True and time.time() - t0 < 5, st)
    data, st = k.run("SELECT dbl(1) AS v;")
    report("the session survives a cancel", st["ok"] and rows(data) == [{"v": 3}], (data, st))

    # A cancel naming another id leaves the running script alone.
    k.send(op="run", id="short", script="SELECT COUNT(*) AS n FROM RANGE(3000000);")
    k.send(op="cancel", id="someone-else")
    data, st = k.reply()
    report("a cancel for another id is ignored", st["ok"] and rows(data) == [{"n": 3000000}], st)

    # A long statement sends progress frames while it runs.
    k.send(op="run", id="prog", script="SELECT COUNT(*) AS n FROM RANGE(100000000000);")
    seen = None
    t0 = time.time()
    while time.time() - t0 < 10:
        h = json.loads(k.p.stdout.readline())
        if h["type"] == "progress":
            seen = h
            break
    k.send(op="cancel", id="prog")
    _, st = k.reply()
    report(
        "a long statement sends progress frames",
        seen is not None and seen["id"] == "prog" and seen["rows"] > 0 and "range" in seen["target"],
        seen,
    )

    # SIGINT cancels, never kills — even twice.
    k.send(op="run", id="long2", script="SELECT COUNT(*) AS n FROM RANGE(100000000000);")
    time.sleep(0.5)
    k.p.send_signal(signal.SIGINT)
    time.sleep(0.1)
    k.p.send_signal(signal.SIGINT)
    _, st = k.reply()
    report("SIGINT cancels the running script", st.get("cancelled") is True, st)
    data, st = k.run("SELECT 1 AS v;")
    report("the process survives SIGINT", st["ok"] and rows(data) == [{"v": 1}], st)

    # Completion against the session's declarations and the cell's own.
    k.send(op="complete", id="cmp", script="CREATE FUNCTION tri(x) AS x * 3;\nSELECT tr", pos=41)
    _, st = k.reply()
    names = [(i["text"], i["kind"]) for i in (st.get("complete") or {}).get("items", [])]
    report("complete offers the cell's own function", ("tri", "function") in names, st)
    k.send(op="complete", id="cmp2", script="SELECT db")
    _, st = k.reply()
    names = [(i["text"], i["kind"]) for i in (st.get("complete") or {}).get("items", [])]
    report("complete offers a function an earlier script declared", ("dbl", "function") in names, st)

    # The catalog: every built-in, keyword and type, from the engine's own tables.
    k.send(op="catalog", id="cat")
    _, st = k.reply()
    cat = st.get("catalog") or {}
    fns = {f["name"]: f for f in cat.get("functions", [])}
    sub = fns.get("substr") or {}
    report("catalog lists functions with kind, params, return type, doc and aliases",
           st["ok"] and sub.get("kind") == "scalar" and [p["name"] for p in sub.get("params", [])] == ["s", "start", "length"]
           and sub["params"][2]["optional"] and sub.get("returns") == "string" and sub.get("doc")
           and "substring" in sub.get("aliases", []) and fns.get("count", {}).get("kind") == "aggregate"
           and fns.get("lag", {}).get("returns") is None and fns.get("lines", {}).get("kind") == "table", st if not cat else sub)
    report("catalog lists keywords and types, and carries the version",
           "select" in cat.get("keywords", []) and any(t["name"] == "bigint" and t["is"] == "int" for t in cat.get("types", []))
           and cat.get("version"), {k2: cat.get(k2) for k2 in ("version", "types")})

    # Hover and definition, against the session, the script's own names and its includes.
    _, st = k.run("-- doubles a number\nCREATE FUNCTION twice(x) AS x * 2;", id="decl1")
    k.send(op="hover", id="h1", script="SELECT twice(2) AS v", pos=8)
    _, st = k.reply()
    h = st.get("hover") or {}
    report("hover shows a session function's signature, body and comment",
           h.get("kind") == "function" and h.get("signature") == "twice(x)" and h.get("body") == "x * 2"
           and h.get("doc") == "doubles a number" and (h.get("start"), h.get("end")) == (7, 12), st)
    k.send(op="definition", id="d1", script="SELECT twice(2) AS v", pos=8)
    _, st = k.reply()
    report("definition of a session name is where the script that declared it put it",
           st.get("definition") == {"file": "session", "line": 2, "col": 17, "end_line": 2, "end_col": 22, "id": "decl1"}, st)
    own = "CREATE FUNCTION twice(x) AS x + x;\nSELECT twice(2) AS v"
    k.send(op="hover", id="h2", script=own, pos=own.index("twice(2)") + 1)
    _, st = k.reply()
    k.send(op="definition", id="d2", script=own, pos=own.index("twice(2)") + 1)
    _, st2 = k.reply()
    report("a script's own declaration shadows the session's, in hover and definition",
           (st.get("hover") or {}).get("body") == "x + x"
           and st2.get("definition") == {"file": "script", "line": 1, "col": 17, "end_line": 1, "end_col": 22}, (st, st2))
    libdir = tempfile.mkdtemp()
    lib = os.path.join(libdir, "fin.sql")
    with open(lib, "w") as f:
        f.write("-- money helpers\nEXPORT FUNCTION half(x) AS x / 2;\n")
    inc = f"@include '{lib}' AS fin;\nSELECT fin.half(4) AS v"
    k.send(op="hover", id="h3", script=inc, pos=inc.index("half(4)") + 1)
    _, st = k.reply()
    k.send(op="definition", id="d3", script=inc, pos=inc.index("fin.half") + 1)
    _, st2 = k.reply()
    report("a library's export through @include: its hover, and its definition in the included file",
           (st.get("hover") or {}).get("signature") == "fin.half(x)"
           and st2.get("definition") == {"file": lib, "line": 2, "col": 17, "end_line": 2, "end_col": 21}, (st, st2))
    k.send(op="complete", id="c3", script=f"@include '{lib}' AS fin;\nSELECT fin.ha")
    _, st = k.reply()
    report("complete offers a library's functions after its alias",
           any(i["text"] == "fin.half" for i in (st.get("complete") or {}).get("items", [])), st)
    wide = "SELECT 'é😀' AS a; CREATE FUNCTION f9(x) AS x;\nSELECT 'é😀', f9(1) AS v"
    at16 = len(wide[:wide.rindex("f9(1)")].encode("utf-16-le")) // 2 + 1
    k.send(op="hover", id="h4", script=wide, pos=at16, utf16=True)
    _, st = k.reply()
    k.send(op="definition", id="d4", script=wide, pos=at16, utf16=True)
    _, st2 = k.reply()
    h = st.get("hover") or {}
    report("hover and definition count UTF-16 units past text that is not ASCII",
           (h.get("start"), h.get("end")) == (at16 - 1, at16 + 1)
           and st2.get("definition") == {"file": "script", "line": 1, "col": 36, "end_line": 1, "end_col": 38}, (st, st2))
    k.send(op="hover", id="h5", script="SELECT 1  + 2 AS v", pos=9)
    _, st = k.reply()
    k.send(op="definition", id="d5", script="SELECT upper('a') AS v", pos=8)
    _, st2 = k.reply()
    report("a cursor on nothing, and a built-in's definition, answer null",
           st["ok"] and "hover" in st and st["hover"] is None and st2["ok"] and st2.get("definition", 0) is None, (st, st2))
    k.send(op="hover", id="h6", script="SELECT upper('a') AS v", pos=8)
    _, st = k.reply()
    h = st.get("hover") or {}
    report("hover on a built-in shows its catalog entry",
           h.get("builtin") == "scalar" and h.get("signature") == "upper(s)" and h.get("type") == "string" and h.get("doc"), st)

    # While a script runs, the requests that only read the session are answered at once.
    k.send(op="run", id="long", script="WITH a AS (SELECT * FROM range(20000)), b AS (SELECT * FROM range(20000)) "
           "SELECT count(DISTINCT a.range * 100000 + b.range) AS n FROM a CROSS JOIN b;")
    time.sleep(0.3)
    t0 = time.time()
    k.send(op="hover", id="hv", script="SELECT twice(1) AS v", pos=8)
    k.send(op="check", id="ck", script="SELECT nope FROM range(1);")
    got = {}
    while len(got) < 2:
        h = json.loads(k.p.stdout.readline())
        if h["type"] == "data":
            k.p.stdout.read(h["len"])
        elif h["type"] == "status":
            got[h["id"]] = h
    quick = time.time() - t0
    k.send(op="cancel", id="long")
    _, st = k.reply()
    report("while a script runs, hover and check answer at once, and the script still cancels",
           "long" not in got and (got.get("hv", {}).get("hover") or {}).get("name") == "twice"
           and len(got.get("ck", {}).get("diagnostics") or []) == 1 and quick < 2
           and st.get("id") == "long" and st.get("cancelled") is True, (got, st, quick))
    _, st = k.run("SELECT 1 AS v;")
    report("the session goes on after a cancelled run with side requests", st["ok"], st)
    k.p.stdin.write((json.dumps({"op": "run", "id": "long2", "script": "WITH a AS (SELECT * FROM range(20000)), b AS (SELECT * FROM range(20000)) "
                                 "SELECT count(DISTINCT a.range * 100000 + b.range) AS n FROM a CROSS JOIN b;"}) + "\n"
                     + json.dumps({"op": "hover", "id": "hv2", "script": "SELECT twice(1) AS v", "pos": 8}) + "\n").encode())
    k.p.stdin.flush()
    first = None
    while first is None:
        h = json.loads(k.p.stdout.readline())
        if h["type"] == "data":
            k.p.stdout.read(h["len"])
        elif h["type"] == "status":
            first = h
    k.send(op="cancel", id="long2")
    _, st = k.reply()
    report("a hover sent the instant after a run answers before it, not after", first.get("id") == "hv2" and st.get("id") == "long2", (first, st))
    letfile = "-- the answer\nLET answer = 41 + 1;\nSELECT $answer AS a;"
    k.run(letfile)
    k.send(op="hover", id="hl", script=letfile, pos=letfile.index("$answer") + 2)
    _, st = k.reply()
    hl = st.get("hover") or {}
    report("hover on a file's own LET shows the value the session holds once the file ran",
           hl.get("kind") == "let" and hl.get("value") == 42 and hl.get("type") == "int", st)

    # A cancel sent with its run, before the main loop starts it, still stops it.
    def run_and_cancel(kk, rid, cancel_id, extra=None):
        lines = [json.dumps({"op": "run", "id": rid, "script": "SELECT sum(range % 7) AS n FROM range(100000000000);"})]
        if extra:
            lines += extra
        lines.append(json.dumps({"op": "cancel", "id": cancel_id} if cancel_id is not None else {"op": "cancel"}))
        kk.p.stdin.write(("\n".join(lines) + "\n").encode())
        kk.p.stdin.flush()
    kc = Kernel(binary, "--format", "json")
    fast = 0
    worst = 0.0
    import threading
    for i in range(20):
        rid = f"rc{i}"
        dog = threading.Timer(5, kc.p.kill)
        dog.start()
        t0 = time.time()
        run_and_cancel(kc, rid, rid)
        try:
            _, st = kc.reply()
        except EOFError:
            st = {}
        dog.cancel()
        dt = time.time() - t0
        worst = max(worst, dt)
        if st.get("id") == rid and st.get("cancelled") is True and dt < 0.1:
            fast += 1
        if kc.p.poll() is not None:
            break
    report("a cancel written with its run stops it, 20 times out of 20, each within 100 ms", fast == 20, (fast, worst))
    if kc.p.poll() is None:
        dog = threading.Timer(10, kc.p.kill)
        dog.start()
        kc.p.stdin.write((json.dumps({"op": "run", "id": "qa", "script": "SELECT sum(range % 7) AS n FROM range(100000000000);"}) + "\n"
                          + json.dumps({"op": "run", "id": "qb", "script": "SELECT 1 AS one;"}) + "\n").encode())
        kc.p.stdin.flush()
        time.sleep(0.3)
        kc.send(op="cancel", id="qb")
        _, st = kc.reply()
        report("a cancel naming a queued run drops it and answers it cancelled, with no frames, while another runs",
               st.get("id") == "qb" and st.get("cancelled") is True and not kc.results and "elapsed_ms" not in st, st)
        kc.send(op="cancel", id="nope")
        kc.send(op="cancel")
        _, st = kc.reply()
        report("a cancel naming no run does nothing, and one with no id stops the running script",
               st.get("id") == "qa" and st.get("cancelled") is True, st)
        run_and_cancel(kc, "qc", None)
        _, st = kc.reply()
        report("a cancel with no id written with its run stops it before it starts", st.get("id") == "qc" and st.get("cancelled") is True, st)
        data, st = kc.run("SELECT 2 AS two;")
        dog.cancel()
        report("the kernel runs on after cancels of every kind", st["ok"] and rows(data) == [{"two": 2}], st)
    kc.close()

    # Columns count UTF-16 units under utf16, in errors as in hover.
    bad = "SELECT 'é😀' AS a, nope FROM range(1);"
    _, st = k.run(bad, utf16=True)
    k.send(op="check", id="ck16", script=bad, utf16=True)
    _, st2 = k.reply()
    d = (st2.get("diagnostics") or [{}])[0]
    report("a run's error and check's diagnostics count UTF-16 columns under utf16",
           (st.get("error") or {}).get("col") == 20 and d.get("col") == 20 and d.get("end_col") == 24, (st, st2))

    # Format: only blanks change, checked against the session's declarations.
    k.send(op="format", id="f1", script="SELECT   twice(2) AS v,\n x'0A' AS b\n   FROM range(3)  ;  ")
    _, st = k.reply()
    report("format lays a script out, a session function and a touching literal kept",
           st["ok"] and st.get("formatted") == "SELECT twice(2) AS v,\n  x'0A' AS b\nFROM range(3);\n", st)
    k.send(op="format", id="f2", script="SELECT 1 AS a;\nSELECT FROM WHERE;")
    _, st = k.reply()
    e = st.get("error") or {}
    k.send(op="format", id="f3", script="SELECT  id FROM enrich;", tables=["enrich"])
    _, st2 = k.reply()
    report("format reads another cell's table named in tables, as check does",
           st2["ok"] and st2.get("formatted") == "SELECT id FROM enrich;\n", st2)
    report("format refuses a script that does not parse, saying where",
           not st["ok"] and "formatted" not in st and e.get("file") == "script" and e.get("line") == 2, st)

    # A LET keeps the value the declaring cell decided: later cells never
    # recompute now() nor re-run the query, even after its source changes.
    lf = os.path.join(tempfile.mkdtemp(), "let.csv")
    with open(lf, "w") as f:
        f.write("v\n1\n2\n")
    k.run("LET born = now();\nLET cnt = (SELECT COUNT(*) FROM '%s');\n"
          "LET vs = (SELECT array_agg(CAST(v AS INT)) FROM '%s');\nLET raw = from_base64('AQI=');" % (lf, lf))
    time.sleep(1.1)
    with open(lf, "w") as f:
        f.write("v\n1\n2\n3\n4\n")
    data, st = k.run("SELECT $cnt AS cnt, date_diff('second', CAST($born AS TIMESTAMP), now()) AS age, $vs AS vs, $raw AS raw;")
    r = rows(data)
    report("a LET holds the value its cell gave it, a list and bytes too", st["ok"] and r and r[0]["cnt"] == 2 and r[0]["age"] >= 1
           and r[0]["vs"] == [1, 2] and r[0]["raw"] == "AQI=", (data, st))
    k.run("LET vs = (SELECT array_agg(CAST(v AS INT)) FROM '%s');" % lf)
    data, st = k.run("SELECT $vs AS vs, $cnt AS cnt;")
    os.remove(lf)
    r = rows(data)
    report("a LET declared anew holds its new value; the others keep theirs", st["ok"] and r and r[0]["vs"] == [1, 2, 3, 4] and r[0]["cnt"] == 2, (data, st))
    _, st = k.run("LET bad = cardinality($vs);")
    data, st2 = k.run("SELECT $cnt AS cnt;")
    report("a declaration that does not check is refused without poisoning the session",
           not st["ok"] and st2["ok"] and rows(data) == [{"cnt": 2}], (st, data, st2))
    _, st = k.run("LET good = 7; LET fails = (SELECT CAST('x' AS INT) AS v);")
    data, st2 = k.run("SELECT $good AS g;")
    _, st3 = k.run("SELECT $fails AS f;")
    report("a LET whose run fails leaves the session, so later cells do not run it again; one before it that ran stays",
           not st["ok"] and [d["name"] for d in st.get("declared", [])] == ["good"]
           and st2["ok"] and rows(data) == [{"g": 7}] and not st3["ok"] and "unknown `$fails`" in st3["error"]["msg"], (st, data, st2, st3))

    # A fired THROW says so, so a frontend may show the script's own words; nothing else does.
    _, st = k.run("THROW '404 not_found: no order 7' WHEN 1 = 1;\nSELECT 1 AS x;")
    report("a fired THROW marks its error thrown, the message verbatim",
           not st["ok"] and st["error"].get("thrown") is True and st["error"]["msg"] == "404 not_found: no order 7"
           and st["error"]["transient"] is False, st)
    _, st = k.run("LET guard_n = (SELECT count(*) AS c FROM RANGE(3));\nTHROW 'late guard' WHEN $guard_n > 2;\nSELECT 1 AS x;")
    report("a THROW decided when reached is marked too",
           not st["ok"] and st["error"].get("thrown") is True and st["error"]["msg"] == "late guard", st)
    _, st = k.run("SELECT CAST('x' AS INT) AS v;")
    report("an error that is not a THROW carries no thrown field", not st["ok"] and "thrown" not in st["error"], st)
    _, st = k.run("FOR EACH ROW OF (SELECT 1 AS n) AS (n)\n  THROW 'inner guard';\nEND FOR;")
    report("a THROW whose message a FOR EACH rewrote is not marked",
           not st["ok"] and "inner guard" in st["error"]["msg"] and st["error"]["msg"] != "inner guard"
           and "thrown" not in st["error"], st)

    # UTF-16 offsets for a JavaScript editor: an emoji is two units, four bytes.
    k.send(op="complete", id="u16", script="SELECT '😀' AS x, dbl(1) AS y ORDER BY d", pos=40, utf16=True)
    _, st = k.reply()
    c = st.get("complete") or {}
    report("complete speaks UTF-16 offsets when asked", c.get("start") == 39 and c.get("end") == 40 and any(i["text"] == "dbl" for i in c.get("items", [])), st)

    # Each LOAD reports as it finishes, and the status carries them with the totals.
    ld = tempfile.mkdtemp()
    with open(os.path.join(ld, "names.csv"), "w") as f:
        f.write("n\na\nb\nc\n")
    os.mkdir(os.path.join(ld, "a"))
    os.mkdir(os.path.join(ld, "c"))
    for name in ("b", "none"):  # a file where a folder would go: the load cannot make it
        open(os.path.join(ld, name), "w").close()
    _, st = k.run(f"LOAD INTO '{ld}/one.csv' AS SELECT range AS v FROM RANGE(7);\n"
                  f"LOAD INTO '{ld}/none/x.csv' AS SELECT 1 AS v;")
    fr = k.loads
    report("a load frame per LOAD, a failed one before writing too",
           [f["ok"] for f in fr] == [True, False] and fr[0]["rows_written"] == 7 and fr[0]["rows_read"] == 7
           and fr[0]["target"] == f"{ld}/one.csv" and fr[1]["line"] == 2 and "NotDir" in fr[1]["reason"]
           and fr[1]["transient"] is False, fr)
    report("the status lists the loads with the run's totals, failed run included",
           not st["ok"] and st.get("loads") == [{k2: v for k2, v in f.items() if k2 not in ("type", "id")} for f in fr]
           and st.get("loads_ok") == 1 and st.get("loads_failed") == 1 and st.get("rows_loaded") == 7, st)
    _, st = k.run(f"FOR EACH ROW OF ('{ld}/names.csv') AS (n) PARALLEL ON ERROR CONTINUE\n"
                  f"  LOAD INTO IDENTIFIER('{ld}/' || $n || '/x.csv') AS SELECT range AS v FROM RANGE(4);\nEND FOR;")
    fr = sorted(k.loads, key=lambda f: f["loop_row"])
    report("a for-each row's load says which row, and a failed row does not stop the rest",
           [f["ok"] for f in fr] == [True, False, True] and all(f["loop_rows"] == 3 and f["loop_total"] == 3 for f in fr)
           and fr[1]["target"] == f"{ld}/b/x.csv" and st.get("loads_ok") == 2 and st.get("loads_failed") == 1, (k.loads, st))
    report("a load run one at a time counts its own rows read", all(f["rows_read"] == (4 if f["ok"] else 0) for f in fr), fr)
    kj = Kernel(binary, "-j", "3")
    _, st = kj.run(f"FOR EACH ROW OF ('{ld}/names.csv') AS (n) PARALLEL ON ERROR CONTINUE\n"
                   f"  LOAD INTO IDENTIFIER('{ld}/' || $n || '/x.csv') AS SELECT range AS v FROM RANGE(4);\nEND FOR;")
    report("loads side by side each count their own rows read",
           len(kj.loads) == 3 and all(f["rows_read"] == (4 if f["ok"] else 0) for f in kj.loads) and st.get("rows_read") == 8, (kj.loads, st))
    kj.close()
    _, st = k.run("SELECT 1 AS x;")
    report("a run without loads says so", st.get("loads") == [] and st.get("loads_ok") == 0 and not k.loads, st)

    # Each DELETE and UPDATE reports the rows it changed, a file's and a database's.
    with open(os.path.join(ld, "dml.csv"), "w") as f:
        f.write("id,qty\n1,5\n2,7\n3,9\n")
    _, st = k.run(f"DELETE FROM '{ld}/dml.csv' WHERE id = 42;\nDELETE FROM '{ld}/dml.csv' WHERE id = 1;\n"
                  f"UPDATE '{ld}/dml.csv' SET qty = 0 WHERE id >= 2;")
    report("a change frame per DELETE and UPDATE on a file, the rows each changed",
           [(c["kind"], c["rows"], c["line"]) for c in k.changes] == [("delete", 0, 1), ("delete", 1, 2), ("update", 2, 3)]
           and st.get("changes") == [{k2: v for k2, v in c.items() if k2 not in ("type", "id")} for c in k.changes]
           and st.get("rows_changed") == 3 and st.get("rows_loaded") == 0, (k.changes, st))
    _, st = k.run(f"CREATE CONNECTION kd TYPE postgres OPTIONS ({PG});\n"
                  "CALL execute_on('kd', $$DROP TABLE IF EXISTS it_kdml; CREATE TABLE it_kdml (id int, qty int); INSERT INTO it_kdml VALUES (1, 5), (2, 7), (3, 9)$$);\n"
                  "DELETE FROM kd.it_kdml WHERE id = 3;\nUPDATE kd.it_kdml SET qty = 1 WHERE id <= 2;")
    report("a database's DELETE and UPDATE report the rows it says they changed",
           st["ok"] and [(c["kind"], c.get("rows"), c["target"]) for c in k.changes] == [("delete", 1, "kd.it_kdml"), ("update", 2, "kd.it_kdml")]
           and st.get("rows_changed") == 3, (k.changes, st))
    k.run("CALL execute_on('kd', $$DROP TABLE it_kdml$$);")
    _, st = k.run(f"SELECT count(*) AS n FROM '{ld}/dml.csv';")
    report("a run with no DELETE or UPDATE lists no changes", st.get("changes") == [] and st.get("rows_changed") == 0 and not k.changes, st)

    # A result shown as Parquet or Excel is the file LOAD INTO would write, whole.
    for fmt, magic in (("parquet", b"PAR1"), ("xlsx", b"PK\x03\x04")):
        data, st = k.run("SELECT range AS id, 'r' || range AS name FROM RANGE(3);", format=fmt)
        path = os.path.join(ld, f"shown.{fmt}")
        with open(path, "wb") as f:
            f.write(data)
        back = subprocess.run([binary, "run", "-q", "--format", "csv", "-c", f"SELECT * FROM '{path}';"], capture_output=True, text=True)
        report(f"a result shown as {fmt} is a whole {fmt} file of its rows",
               st["ok"] and data.startswith(magic) and len(k.results) == 1 and k.results[0][0]["rows"] == 3
               and back.stdout == "id,name\n0,r0\n1,r1\n2,r2\n", (st, data[:8], back.stdout, back.stderr))

    # `check` reads a cell against the session and the tables other cells hold,
    # lists every problem, and changes nothing.
    k.run("PARAM since DATE DEFAULT '2024-01-01';\nCREATE FUNCTION dbl(v) AS v * 2;")
    k.send(op="check", id="ck", script="SELECT id, dbl(amt) AS a FROM enrich WHERE day >= $since;\n"
           "SELECT nope FROM enrich;\nSELECT 1 +;\nPARAM fresh INT DEFAULT 1;",
           tables=[{"name": "enrich", "columns": [{"name": "id", "type": "int"},
                                                   {"name": "amt", "type": "decimal(10,2)"},
                                                   {"name": "day", "type": "date"}]}])
    _, st = k.reply()
    diags = st.get("diagnostics")
    report("check lists every problem in a cell, placed in the cell",
           st["ok"] and [(d["file"], d["line"]) for d in diags or []] == [("script", 2), ("script", 3)]
           and "`nope`" in diags[0]["msg"], st)
    k.send(op="check", id="ck2", script="SELECT anything FROM enrich;", tables=["enrich"])
    _, st = k.reply()
    report("check takes a table by name alone, its columns unresolved", st.get("diagnostics") == [], st)
    k.send(op="check", id="ck4", script="SELECT $since AS s;", params={"sinse": "2026-01-01"})
    _, st = k.reply()
    report("check lists a params key no PARAM declares",
           st["ok"] and [d["msg"] for d in st.get("diagnostics") or []] == ["`params.sinse`: neither the script nor the session declares a PARAM `sinse`"], st)
    _, st = k.run("SELECT $fresh AS f;")
    report("check leaves the session as it was", not st["ok"] and "fresh" in st["error"]["msg"], st)
    k.send(op="check", id="ck3", script="SELECT 1 AS x;", tables=[{"name": "t", "columns": [{"name": "x", "type": "nope"}]}])
    _, st = k.reply()
    report("check refuses a column type it does not know", not st["ok"] and "type" in st["error"]["msg"], st)

    # A script of declarations that do not check says why, and keeps none of them.
    _, st = k.run("CREATE FUNCTION lost(x) AS x;\nPARAM q INT DEFAULT 1;\nPARAM q INT DEFAULT 2;", id="dup")
    _, st2 = k.run("SELECT lost(1) AS v;", id="dup2")
    report("a declaration-only script that does not check reports why and keeps nothing",
           not st["ok"] and "duplicate PARAM" in st["error"]["msg"] and not st2["ok"], (st, st2))

    # A comment above a declaration does not hide it: sent again, it replaces itself.
    script = "-- helper\nCREATE FUNCTION norm(s STRING) AS trim(s);\nSELECT norm(' a ') AS v;"
    _, st = k.run(script, id="cm1")
    data, st2 = k.run(script, id="cm2")
    report("a commented declaration sent again replaces itself", st["ok"] and st2["ok"] and rows(data) == [{"v": "a"}], (st, st2))

    # Reset forgets every declaration.
    k.send(op="reset", id="r")
    _, st = k.reply()
    _, st2 = k.run("SELECT dbl(1) AS v;")
    report("reset forgets declarations", st["ok"] and not st2["ok"], st2)

    # A malformed request is answered, not fatal.
    k.p.stdin.write(b"this is not json\n")
    k.p.stdin.flush()
    _, st = k.reply()
    report("a malformed request gets an error status", not st["ok"], st)

    # A script larger than the read buffer arrives whole.
    big = "SELECT " + ", ".join(f"{i} AS c{i}" for i in range(12000)) + ";"
    data, st = k.run(big)
    report("a script larger than 64 KiB arrives whole", st["ok"] and len(rows(data)[0]) == 12000, st)

    code = k.close()
    report("close exits 0", code == 0, code)

    table_lets(binary)
    catalog_cache(binary)
    scan_cache(binary, "1")
    scan_cache(binary, "4")
    scan_cache_selective(binary, "1")
    scan_cache_selective(binary, "4")
    scan_cache_requests(binary, "1")
    scan_cache_requests(binary, "4")
    cost(binary)
    result_columns(binary)
    sandbox(binary)
    sandbox_files(binary)
    memory_limits(binary)
    byte_cap(binary)
    capped_reads(binary)
    run_limits(binary)
    file_table(binary)

    print(f"==> kernel: {passed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    if len(sys.argv) > 3 and sys.argv[2] == "--scan-remote":
        scan_cache_remote(sys.argv[1], sys.argv[3])
        store_remote(sys.argv[1], sys.argv[3])
        sys.exit(1 if failed else 0)
    if len(sys.argv) > 5 and sys.argv[2] == "--store-catalog":
        store_catalog(sys.argv[1], *sys.argv[3:6])
        sys.exit(1 if failed else 0)
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else os.path.join("zig-out", "bin", "basalt")))
