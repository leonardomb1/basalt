"""basalt against DuckDB, ClickHouse Local, Polars and DataFusion: startup, query
time and memory, on TPC-H data generated here.

Every engine runs as a process, one per query and repetition, so all are measured
the same way: the process's wall time, its peak resident memory (from the kernel
when it exits) and its average resident memory (sampled from /proc every
millisecond while it runs). An engine's startup is the same measurement of a
`SELECT 1`; a query's time is its wall time less that. DuckDB and ClickHouse run
as their CLIs, as basalt does; Polars and DataFusion, which have none, as a small
Python process that imports the library, registers the tables and runs the query.
Engines take turns on each repetition, so warm caches and heat favour none.

    uv run --with duckdb --with polars --with datafusion --with pyarrow \\
        python bench/bench.py gen --sf 1
    uv run ... python bench/bench.py check
    uv run ... python bench/bench.py run -n 3

`gen` writes the data outside the repository (`--data`, default
~/.local/share/basalt-bench/data/sf<N>, as `parquet/`, `csv/` and `ndjson/`); `check` compares every engine's answers
with DuckDB's at a small scale; `run` times them and writes bench/results/.
"""

import argparse
import csv
import datetime
import io
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
HOME = os.path.expanduser("~/.local/share/basalt-bench")
TABLES = ["lineitem", "orders", "customer", "part", "partsupp", "supplier", "nation", "region"]
ENGINES = ["basalt", "duckdb", "clickhouse", "polars", "datafusion"]
# The lake suite: these analytical queries again, over the tables as Iceberg and as
# Delta tables `gen` writes beside the Parquet files.
LAKE_QUERIES = ["tpch_q01", "tpch_q03", "tpch_q05", "tpch_q06", "tpch_q18"]
LAKE_FORMATS = ["iceberg", "delta"]

# The database suite's servers, by default the integration tests' containers
# (`tests/integration/docker-compose.yml`); each setting from BENCH_<DB>_<KEY>,
# e.g. BENCH_PG_HOST.
DB_DEFAULTS = {
    "pg": {"host": "127.0.0.1", "port": "35432", "user": "postgres", "password": "it", "db": "it"},
    "my": {"host": "127.0.0.1", "port": "33306", "user": "root", "password": "it", "db": "it"},
    "ms": {"host": "127.0.0.1", "port": "31433", "user": "sa", "password": "It_Passw0rd1", "db": "master"},
}


def db_settings():
    """`{pg_host}`-style placeholders for the database suite, and `{basalt_conns}`,
    the CREATE CONNECTIONs a basalt statement names them by."""
    out = {}
    for db, keys in DB_DEFAULTS.items():
        for k, v in keys.items():
            out[f"{db}_{k}"] = os.environ.get(f"BENCH_{db.upper()}_{k.upper()}", v)
    out["basalt_conns"] = (
        "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '{pg_host}', port = {pg_port}, user = '{pg_user}', password = '{pg_password}', database = '{pg_db}'); "
        "CREATE CONNECTION my TYPE mysql OPTIONS (host = '{my_host}', port = {my_port}, user = '{my_user}', password = '{my_password}', database = '{my_db}'); "
        "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '{ms_host}', port = {ms_port}, user = '{ms_user}', password = '{ms_password}', database = '{ms_db}', tls = 'insecure'); "
    ).format(**out)
    return out
# The scale factor of the data, for TPC-H Q11, whose threshold is 0.0001 divided by it.
SCALE = 1.0
PAGE_KB = os.sysconf("SC_PAGE_SIZE") // 1024


def tasks():
    """The analytical queries (bench/analytics/*.sql, with per-engine overrides
    `<name>.<engine>.sql`) and the movement tasks (bench/movement.json)."""
    out = []
    folder = os.path.join(ROOT, "analytics")
    for f in sorted(os.listdir(folder)):
        m = re.fullmatch(r"([a-z0-9_]+)\.sql", f)
        if not m:
            continue
        name = m.group(1)
        base = open(os.path.join(folder, f)).read()
        per = {}
        for e in ENGINES:
            o = os.path.join(folder, f"{name}.{e}.sql")
            per[e] = open(o).read() if os.path.exists(o) else base
        out.append({"suite": "analytics", "name": name, "per": per})
    for name, per in json.load(open(os.path.join(ROOT, "movement.json"))).items():
        out.append({"suite": "movement", "name": name, "per": per})
    for fmt in LAKE_FORMATS:
        for t in [x for x in out if x["suite"] == "analytics" and x["name"] in LAKE_QUERIES]:
            per = dict(t["per"])
            if fmt == "iceberg":
                per["datafusion"] = ""
            out.append({"suite": "lake", "name": f"{fmt}_{t['name']}", "per": per, "fmt": fmt})
    for name, t in json.load(open(os.path.join(ROOT, "database.json"))).items():
        out.append({"suite": "database", "name": name, "per": t["engines"], "setup": t.get("setup", ""), "count": t.get("count", ""), "expect": t["expect"]})
    return out


def table_ref(engine, table, data, fmt=None):
    """How engine `engine` names table `table` of the data in `data`: its Parquet
    file, or with `fmt` its Iceberg or Delta table."""
    if fmt:
        path = os.path.join(data, fmt, table)
        if fmt == "iceberg":
            return {"basalt": f"'{path}/'", "duckdb": f"iceberg_scan('{path}')", "clickhouse": f"icebergLocal('{path}')"}.get(engine, table)
        return {"basalt": f"'{path}/'", "duckdb": f"delta_scan('{path}')", "clickhouse": f"deltaLakeLocal('{path}')"}.get(engine, table)
    path = os.path.join(data, "parquet", f"{table}.parquet")
    return {
        "basalt": f"'{path}'",
        "duckdb": f"read_parquet('{path}')",
        "clickhouse": f"file('{path}', Parquet)",
    }.get(engine, table)


def render(engine, text, data, out, fmt=None):
    """`text` with its `{table}`, `{data}`, `{out}` and database placeholders filled in."""
    dbs = db_settings()
    def sub(m):
        key = m.group(1)
        if key == "data":
            return data
        if key == "out":
            return out
        if key == "fraction":
            return f"{0.0001 / SCALE:.10f}"
        if key in TABLES:
            return table_ref(engine, key, data, fmt)
        return dbs.get(key, m.group(0))
    return re.sub(r"\{([a-z_]+)\}", sub, text)


def basalt_sql(tools, text, data, out):
    """`text` run by basalt with its placeholders filled in, untimed: a database task's
    setup or count. Its printed CSV, or the run's error."""
    p = subprocess.run([tools["basalt"], "run", "-q", "--format", "csv", "-c", render("basalt", text, data, out)], capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"basalt failed: {p.stderr.strip()[-400:]}")
    return p.stdout


def prepare(t, tools, data, out):
    """A database task's setup, its target table emptied, before each timed run."""
    if t.get("setup"):
        basalt_sql(tools, t["setup"], data, out)


def moved_rows(t, tools, data, out):
    """The rows a movement or database task wrote: its target table's count, else
    its output file's."""
    if t.get("count"):
        return int(basalt_sql(tools, t["count"], data, out).strip().splitlines()[-1])
    import duckdb
    files = [os.path.join(out, f) for f in os.listdir(out) if not f.endswith(".sqlite")]
    if files and os.path.isdir(files[0]):
        return int(basalt_sql(tools, f"SELECT count(*) AS n FROM '{files[0]}/';", data, out).strip().splitlines()[-1])
    return duckdb.connect().execute(f"SELECT count(*) FROM '{files[0]}'").fetchall()[0][0] if files else -1


def wanted(args, t):
    """Whether a run or check takes task `t`: a database task only with --db."""
    return (not args.filter or args.filter in t["name"]) and (t["suite"] != "database" or args.db)


def command(engine, text, data, out, threads, tools, check):
    """The process that runs `text` on `engine`, with its environment; under
    `check` it prints the result as CSV with a header."""
    env = dict(os.environ)
    for k in ["AI_AGENT", "CLAUDECODE"]:
        env.pop(k, None)
    if engine == "basalt":
        cmd = [tools["basalt"], "run", "-j", str(threads)]
        if check:
            cmd += ["--format", "csv"]
        return cmd + ["-c", text], env
    if engine == "duckdb":
        cmd = [tools["duckdb"], "-batch"] + (["-csv"] if check else [])
        return cmd + ["-c", f"SET threads = {threads};", "-c", text], env
    if engine == "clickhouse":
        q = text.rstrip().rstrip(";")
        if check and not q.upper().startswith("INSERT"):
            q += " FORMAT CSVWithNames"
        return [tools["clickhouse"], "local", "--max_threads", str(threads), "--query", q], env
    env["POLARS_MAX_THREADS"] = str(threads)
    return [sys.executable, os.path.abspath(__file__), "child", engine, data, str(threads), "1" if check else "0", text], env


def iceberg_metadata(path):
    """The newest metadata file of the Iceberg table at `path`."""
    hint = open(os.path.join(path, "metadata", "version-hint.text")).read().strip()
    return os.path.join(path, "metadata", f"v{hint}.metadata.json")


def child(engine, data, threads, check, text):
    """Runs `text` on Polars or DataFusion in this process: a query is collected
    whole; a statement starting with `py:` is Python, run with `data`, `out` and
    `pl` (Polars) or `ctx` (a DataFusion session) bound."""
    if engine == "polars":
        import polars as pl
        if text.startswith("py:"):
            exec(text[3:], {"pl": pl, "data": data, "out": os.environ.get("BENCH_OUT", "")})
            return
        fmt = os.environ.get("BENCH_FMT", "")
        if fmt == "iceberg":
            ctx = pl.SQLContext({t: pl.scan_iceberg(iceberg_metadata(os.path.join(data, "iceberg", t))) for t in TABLES})
        elif fmt == "delta":
            ctx = pl.SQLContext({t: pl.scan_delta(os.path.join(data, "delta", t)) for t in TABLES})
        else:
            ctx = pl.SQLContext({t: pl.scan_parquet(os.path.join(data, "parquet", f"{t}.parquet")) for t in TABLES if os.path.exists(os.path.join(data, "parquet", f"{t}.parquet"))})
        df = ctx.execute(text.rstrip().rstrip(";")).collect()
        if check:
            df.write_csv(sys.stdout)
        return
    from datafusion import SessionConfig, SessionContext
    ctx = SessionContext(SessionConfig().with_target_partitions(threads))
    if text.startswith("py:"):
        exec(text[3:], {"ctx": ctx, "data": data, "out": os.environ.get("BENCH_OUT", "")})
        return
    if os.environ.get("BENCH_FMT") == "delta":
        from deltalake import DeltaTable
        for t in TABLES:
            ctx.register_dataset(t, DeltaTable(os.path.join(data, "delta", t)).to_pyarrow_dataset())
    else:
        for t in TABLES:
            p = os.path.join(data, "parquet", f"{t}.parquet")
            if os.path.exists(p):
                ctx.register_parquet(t, p)
    df = ctx.sql(text.rstrip().rstrip(";"))
    batches = df.collect()
    if check:
        import pyarrow as pa
        import pyarrow.csv as pcsv
        table = pa.Table.from_batches(batches, schema=df.schema())
        cols = [c.cast(pa.string()) if str(c.type) == "string_view" else c for c in table.columns]
        pcsv.write_csv(pa.table(cols, names=table.column_names), sys.stdout.buffer)


class Run:
    """One process's wall time (s), CPU time (user and system, s), minor page
    faults, peak and average resident memory (MB), the number of memory samples,
    its exit code and what it printed."""

    def __init__(self, wall, cpu, faults, peak, avg, samples, code, out, err):
        self.wall, self.cpu, self.faults = wall, cpu, faults
        self.peak, self.avg, self.samples = peak, avg, samples
        self.code, self.out, self.err = code, out, err


def measure(cmd, env, capture, sample=True, limit=0):
    """Runs `cmd`, sampling its resident memory every millisecond until it exits;
    without `sample` it only waits, so the measuring wakes nothing beside it. A
    sampled run is killed past `limit` seconds, 0 for none.
    ClickHouse runs in `/`: it reads a lake table only below its user_files_path,
    which is its working directory."""
    so = tempfile.TemporaryFile() if capture else subprocess.DEVNULL
    se = tempfile.TemporaryFile()
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, stdout=so, stderr=se, env=env, cwd="/" if "clickhouse" in os.path.basename(cmd[0]) else None)
    statm = f"/proc/{p.pid}/statm"
    total = 0
    n = 0
    late = False
    while True:
        pid, status, ru = os.wait4(p.pid, 0 if not sample else os.WNOHANG)
        if pid != 0:
            break
        try:
            with open(statm) as f:
                total += int(f.read().split()[1]) * PAGE_KB
                n += 1
        except (OSError, ValueError, IndexError):
            pass
        if limit and not late and time.perf_counter() - t0 > limit:
            late = True
            p.kill()
        time.sleep(0.001)
    wall = time.perf_counter() - t0
    p.returncode = os.waitstatus_to_exitcode(status)
    out = b""
    if capture:
        so.seek(0)
        out = so.read()
    se.seek(0)
    err = f"stopped after {limit} s" if late else se.read().decode(errors="replace")
    cpu = ru.ru_utime + ru.ru_stime
    return Run(wall, cpu, ru.ru_minflt, ru.ru_maxrss / 1024, (total / n / 1024) if n else ru.ru_maxrss / 1024, n, p.returncode, out, err)


def version(engine, tools):
    """The engine's version, as it reports it."""
    try:
        if engine == "basalt":
            return subprocess.run([tools["basalt"], "version"], capture_output=True, text=True).stdout.split()[-1]
        if engine == "duckdb":
            return subprocess.run([tools["duckdb"], "--version"], capture_output=True, text=True).stdout.split()[0]
        if engine == "clickhouse":
            return subprocess.run([tools["clickhouse"], "local", "--version"], capture_output=True, text=True).stdout.split()[3]
        mod = __import__(engine)
        return mod.__version__
    except Exception:
        return "?"


def find_tools(args):
    """The engines' programs: flags first, then PATH, then the bench's own folder."""
    def pick(flag, name, fallback):
        if flag:
            return flag
        return shutil.which(name) or fallback
    return {
        "basalt": pick(args.basalt, "basalt", os.path.join(os.path.dirname(ROOT), "zig-out", "bin", "basalt")),
        "duckdb": pick(args.duckdb, "duckdb", "duckdb"),
        "clickhouse": pick(args.clickhouse, "clickhouse", os.path.join(HOME, "bin", "clickhouse")),
    }


def data_dir(args, sf):
    return args.data or os.path.join(HOME, "data", f"sf{sf:g}")


def data_of(args, t, d):
    """The data task `t` runs on: `d`, or for a database task `--db-data` when given."""
    return args.db_data if t["suite"] == "database" and args.db_data else d


def gen(args):
    """TPC-H at `--sf` from DuckDB's generator, laid out as `parquet/` (every
    table), `csv/` (`lineitem` as CSV and gzipped CSV) and `ndjson/` (`lineitem`),
    the movement tasks' sources. What is already there is kept. With `--db`, the
    database suite's source table `bench_orders` is loaded into each server by basalt."""
    if args.sf >= 10 and not args.big:
        sys.exit(f"SF{args.sf:g} writes about {args.sf:g} GB per copy of lineitem; pass --big to go ahead")
    import duckdb
    d = data_dir(args, args.sf)
    for sub in ["parquet", "csv", "ndjson"]:
        os.makedirs(os.path.join(d, sub), exist_ok=True)
    con = duckdb.connect()
    pq = os.path.join(d, "parquet")
    if not all(os.path.exists(os.path.join(pq, f"{t}.parquet")) for t in TABLES):
        con.execute("INSTALL tpch; LOAD tpch;")
        con.execute(f"CALL dbgen(sf = {args.sf})")
        for t in TABLES:
            con.execute(f"COPY {t} TO '{pq}/{t}.parquet' (FORMAT parquet)")
    src = f"read_parquet('{pq}/lineitem.parquet')"
    wants = [
        ("csv/lineitem.csv", "(HEADER)"),
        ("csv/lineitem.csv.gz", "(HEADER, COMPRESSION gzip)"),
        ("ndjson/lineitem.ndjson", "(FORMAT json)"),
    ]
    for rel, opts in wants:
        path = os.path.join(d, rel)
        if not os.path.exists(path):
            con.execute(f"COPY (SELECT * FROM {src}) TO '{path}' {opts}")
    if not args.no_lake:
        tools = find_tools(args)
        for fmt in LAKE_FORMATS:
            for t in TABLES:
                if not os.path.exists(os.path.join(d, fmt, t)):
                    basalt_sql(tools, f"LOAD INTO '{d}/{fmt}/{t}/' WITH (format = '{fmt}') AS SELECT * FROM '{pq}/{t}.parquet';", d, d)
    if args.db:
        orders = f"'{pq}/orders.parquet'"
        basalt_sql(find_tools(args), "{basalt_conns} " + " ".join(f"LOAD INTO {db}.bench_orders REPLACE AS SELECT * FROM {orders};" for db in DB_DEFAULTS), d, d)
    print(f"ready: {d}")


def canon(text):
    """CSV text as rows of cells, the header row dropped: a number as a float,
    a NULL as each engine spells it (`NULL`, `\\N` or nothing) as nothing, the rest
    trimmed text. A blank line is a row of one NULL."""
    out = []
    for r in list(csv.reader(io.StringIO(text)))[1:]:
        cells = []
        for c in r or [""]:
            c = c.strip()
            if c in ("NULL", "\\N"):
                c = ""
            try:
                cells.append(float(c))
            except ValueError:
                cells.append(c)
        out.append(cells)
    return out


def same(a, b):
    """Whether two answers agree: numbers within a relative 1e-4 (an average of
    decimals keeps six places in one engine and is a float in another), the
    rest exactly."""
    if not isinstance(a, list) or not isinstance(b, list):
        return a == b
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False
        for x, y in zip(ra, rb):
            if isinstance(x, float) and isinstance(y, float):
                if abs(x - y) > 1e-4 * max(abs(x), abs(y), 1e-9):
                    return False
            elif x != y:
                return False
    return True


def tied(a, b):
    """Whether two answers hold the same rows, each that is out of place put with a row
    it has a value in common with: ties the query's ORDER BY leaves open."""
    if not isinstance(a, list) or not isinstance(b, list) or len(a) != len(b):
        return False
    key = lambda row: [f"{c:.6g}" if isinstance(c, float) else c for c in row]
    return same(sorted(a, key=key), sorted(b, key=key)) and all(any(same([[x]], [[y]]) for x, y in zip(ra, rb)) for ra, rb in zip(a, b))


def check(args):
    """Every engine's answer to every analytical query, at `--sf` (default 0.01),
    against DuckDB's, and every movement task's output row count against its
    source's."""
    global SCALE
    sf = args.sf if args.sf != 1 else 0.01
    SCALE = sf
    d = data_dir(args, sf)
    if not os.path.exists(os.path.join(d, "parquet", "lineitem.parquet")):
        sys.exit(f"no data in {d}: run `gen --sf {sf:g}` first")
    tools = find_tools(args)
    engines = [e for e in ENGINES if not args.engine or e in args.engine]
    bad = 0
    out = tempfile.mkdtemp(prefix="basalt-bench-")
    import duckdb
    for t in tasks():
        if not wanted(args, t):
            continue
        want = None
        if t["suite"] == "movement" and not t["per"].get("duckdb"):
            want = duckdb.connect().execute(f"SELECT count(*) FROM '{d}/parquet/lineitem.parquet'").fetchall()[0][0]
        if t["suite"] == "database":
            want = duckdb.connect().execute(f"SELECT count(*) FROM '{d}/parquet/{t['expect']}.parquet'").fetchall()[0][0]
        for e in ["duckdb"] + [x for x in engines if x != "duckdb"]:
            shutil.rmtree(out, ignore_errors=True)
            os.makedirs(out)
            text = render(e, t["per"].get(e, ""), d, out, t.get("fmt"))
            if not text:
                continue
            prepare(t, tools, d, out)
            cmd, env = command(e, text, d, out, 4, tools, t["suite"] in ("analytics", "lake"))
            env["BENCH_OUT"] = out
            env["BENCH_FMT"] = t.get("fmt") or ""
            r = measure(cmd, env, True)
            if r.code != 0:
                print(f"{t['name']} {e}: failed: {r.err.strip().splitlines()[-1] if r.err.strip() else r.code}")
                bad += 1
                continue
            if t["suite"] not in ("analytics", "lake"):
                got = moved_rows(t, tools, d, out)
            else:
                got = canon(r.out.decode(errors="replace"))
            if e == "duckdb" and t["suite"] != "database" and want is None:
                want = got
                continue
            ok = same(got, want)
            ties = not ok and tied(got, want)
            bad += 0 if ok or ties else 1
            print(f"{t['name']} {e}: {'ok' if ok else 'ok, ties in another order' if ties else 'DIFFERS'}")
            if not ok and args.verbose:
                print("  want", want[:5] if isinstance(want, list) else want)
                print("  got ", got[:5] if isinstance(got, list) else got)
    shutil.rmtree(out, ignore_errors=True)
    sys.exit(1 if bad else 0)


def run(args):
    """Startup, then every task on every engine, `-n` times each, engines taking
    turns, one that fails or passes `--timeout` tried no more; the best wall time, its
    memory, and a table in bench/results/ unless
    the run was narrowed, so a probe of one task never overwrites the day's run."""
    d = data_dir(args, args.sf)
    if not os.path.exists(os.path.join(d, "parquet", "lineitem.parquet")):
        sys.exit(f"no data in {d}: run `gen --sf {args.sf:g}` first")
    tools = find_tools(args)
    engines = [e for e in ENGINES if not args.engine or e in args.engine]
    threads = args.threads or os.cpu_count()
    out = tempfile.mkdtemp(prefix="basalt-bench-")
    startup = {}
    for e in engines:
        best = None
        for _ in range(max(args.n, 3)):
            cmd, env = command(e, "SELECT 1", d, out, threads, tools, False)
            r = measure(cmd, env, False)
            if best is None or r.wall < best.wall:
                best = r
        startup[e] = best
        print(f"startup {e}: {best.wall * 1000:.0f} ms, {best.peak:.0f} MB peak", flush=True)
    results = []
    for t in tasks():
        if not wanted(args, t):
            continue
        best = {}
        on = data_of(args, t, d)
        for _ in range(args.n):
            for e in engines:
                text = t["per"].get(e, "")
                if not text or (e in best and best[e].code != 0):
                    continue
                shutil.rmtree(out, ignore_errors=True)
                os.makedirs(out)
                prepare(t, tools, on, out)
                cmd, env = command(e, render(e, text, on, out, t.get("fmt")), on, out, threads, tools, False)
                env["BENCH_OUT"] = out
                env["BENCH_FMT"] = t.get("fmt") or ""
                r = measure(cmd, env, False, limit=args.timeout)
                if r.code != 0:
                    print(f"{t['name']} {e} failed: {(r.err.strip().splitlines() or [r.code])[-1]}"[:300], flush=True)
                    best[e] = r
                    continue
                if e not in best or best[e].code != 0 or r.wall < best[e].wall:
                    best[e] = r
        results.append((t, best))
        line = "  ".join(f"{e} {fmt_time(best[e], startup[e])}" for e in engines if e in best)
        print(f"{t['suite']}/{t['name']}: {line}", flush=True)
    shutil.rmtree(out, ignore_errors=True)
    if args.filter or args.engine:
        print("a narrowed run (--filter, --engine) writes no results file")
        return
    write_results(args, d, threads, tools, engines, startup, results)


def fmt_time(r, s):
    if r.code != 0:
        return "failed"
    q = max(r.wall - s.wall, 0)
    return f"{q * 1000:.0f} ms" if q < 10 else f"{q:.1f} s"


def overall(rows, engines, startup):
    """For each engine, over the tasks of `rows` all of `engines` finished: how many it
    was fastest at, the geometric mean of its time over the fastest one's, and its
    times added up in seconds. A query under a millisecond counts as one."""
    def took(b, e):
        return max(b[e].wall - startup[e].wall, 0.001)
    done = [b for _, b in rows if all(e in b and b[e].code == 0 for e in engines)]
    out = {}
    for e in engines:
        ratios = [took(b, e) / min(took(b, x) for x in engines) for b in done]
        out[e] = (sum(x == 1 for x in ratios), math.exp(sum(map(math.log, ratios)) / max(len(ratios), 1)), sum(took(b, e) for b in done))
    return len(done), out


def fmt_mem(r):
    if r.code != 0:
        return "—"
    return f"{r.peak:.0f} / {r.avg:.0f}"


def write_results(args, d, threads, tools, engines, startup, results):
    """bench/results/<date>-<cpu>.md: the machine, the versions, startup, and a
    time table and a memory table per suite."""
    cpu = "?"
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    now = datetime.date.today().isoformat()
    lines = [
        f"# {now}: SF{args.sf:g}, {threads} threads, best of {args.n}",
        "",
        f"Machine: {cpu}, {platform.system()} {platform.release()}. Data: TPC-H SF{args.sf:g} as Parquet (`bench.py gen`)"
        + (f", the database suite's from {os.path.basename(args.db_data.rstrip('/'))}." if args.db_data else "."),
        "",
        "Versions: " + ", ".join(f"{e} {version(e, tools)}" for e in engines) + ".",
        "",
        "Every engine runs as a process; a query's time is its wall time less the engine's",
        "startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average",
        "(sampled every millisecond); Polars and DataFusion include Python and the library.",
        "",
        "## Startup",
        "",
        "| engine | wall | peak memory (MB) |",
        "|---|---|---|",
    ]
    for e in engines:
        lines.append(f"| {e} | {startup[e].wall * 1000:.0f} ms | {startup[e].peak:.0f} |")
    parts = {
        "The 22 TPC-H queries": [(t, b) for t, b in results if t["suite"] == "analytics" and t["name"].startswith("tpch_")],
        "The other analytical queries": [(t, b) for t, b in results if t["suite"] == "analytics" and not t["name"].startswith("tpch_")],
    }
    lines += ["", "## Overall", "", "Over the queries every engine finished: the geometric mean of an engine's time over the", "fastest engine's on each, how many it was the fastest at, and its times added up.", ""]
    for title, rows in parts.items():
        n, of = overall(rows, engines, startup)
        lines += [f"{title} ({n} of {len(rows)} finished by all):", "", "| | " + " | ".join(engines) + " |", "|---|" + "---|" * len(engines)]
        lines.append("| times the fastest | " + " | ".join(f"{of[e][1]:.2f}" for e in engines) + " |")
        lines.append("| fastest at | " + " | ".join(str(of[e][0]) for e in engines) + " |")
        lines += ["| in all | " + " | ".join(f"{of[e][2]:.2f} s" for e in engines) + " |", ""]
    for suite in ["analytics", "lake", "movement", "database"]:
        rows = [(t, b) for t, b in results if t["suite"] == suite]
        if not rows:
            continue
        lines += ["", f"## {suite.capitalize()}: time", "", "| task | " + " | ".join(engines) + " |", "|---|" + "---|" * len(engines)]
        for t, b in rows:
            lines.append(f"| {t['name']} | " + " | ".join(fmt_time(b[e], startup[e]) if e in b else "n/a" for e in engines) + " |")
        lines += ["", f"## {suite.capitalize()}: memory, peak / average MB", "", "| task | " + " | ".join(engines) + " |", "|---|" + "---|" * len(engines)]
        for t, b in rows:
            lines.append(f"| {t['name']} | " + " | ".join(fmt_mem(b[e]) if e in b else "n/a" for e in engines) + " |")
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    slug = re.sub(r"[^a-z0-9]+", "-", cpu.lower()).strip("-")[:40]
    path = os.path.join(ROOT, "results", f"{now}-{slug}.md")
    open(path, "w").write("\n".join(lines) + "\n")
    print(f"wrote {path}")


def median(xs):
    ys = sorted(xs)
    n = len(ys)
    return ys[n // 2] if n % 2 else (ys[n // 2 - 1] + ys[n // 2]) / 2


def ratio_ci(a, b, rounds=2000):
    """The ratio of `b`'s median to `a`'s, with a 95% bootstrap interval."""
    import random
    rng = random.Random(7)
    rs = []
    for _ in range(rounds):
        ra = [rng.choice(a) for _ in a]
        rb = [rng.choice(b) for _ in b]
        rs.append(median(rb) / median(ra))
    rs.sort()
    return median(b) / median(a), rs[int(0.025 * rounds)], rs[int(0.975 * rounds)]


def basalt_tasks(args):
    """The tasks ab and scale run: `--suite` all is analytics and movement, as the
    database suite needs its servers up and is named alone."""
    picked = ["analytics", "movement"] if args.suite == "all" else [args.suite]
    return [t for t in tasks() if (not args.filter or args.filter in t["name"]) and t["suite"] in picked]


def ab(args):
    """Two basalt binaries, `--a` and `--b` (the same one for the noise floor),
    on every task, `-n` runs each in the order A B B A ..., so drift favours
    neither: the median wall and CPU time of each, the ratio of B's median wall
    time to A's with a 95% bootstrap interval, and whether it leaves the noise."""
    d = data_dir(args, args.sf)
    threads = args.threads or os.cpu_count()
    out = tempfile.mkdtemp(prefix="basalt-bench-")
    bins = {"A": args.a, "B": args.b or args.a}
    print(f"A = {bins['A']}\nB = {bins['B']}\n{threads} threads, {args.n} runs each, SF{args.sf:g}\n")
    print(f"{'task':22} {'A wall':>8} {'B wall':>8} {'B/A':>6} {'95% interval':>15} {'A cpu':>8} {'B cpu':>8} {'A flt':>8} {'B flt':>8}")
    for t in basalt_tasks(args):
        runs = {"A": [], "B": []}
        order = ["A", "B", "B", "A"]
        for k in range(args.n * 2 + 2):
            who = order[k % 4]
            text = render("basalt", t["per"]["basalt"], d, out)
            shutil.rmtree(out, ignore_errors=True)
            os.makedirs(out)
            prepare(t, {"basalt": bins[who]}, d, out)
            cmd, env = command("basalt", text, d, out, threads, {"basalt": bins[who]}, False)
            r = measure(cmd, env, False, sample=False)
            if r.code != 0:
                sys.exit(f"{t['name']} failed on {who}: {r.err.strip()[-300:]}")
            if k >= 2:
                runs[who].append(r)
        wa = [r.wall for r in runs["A"]]
        wb = [r.wall for r in runs["B"]]
        q, lo, hi = ratio_ci(wa, wb)
        verdict = "within noise" if lo <= 1 <= hi else ("B faster" if hi < 1 else "B slower")
        print(f"{t['name']:22} {median(wa) * 1000:7.0f}ms {median(wb) * 1000:7.0f}ms {q:6.3f} [{lo:.3f}, {hi:.3f}] {median([r.cpu for r in runs['A']]) * 1000:7.0f}ms {median([r.cpu for r in runs['B']]) * 1000:7.0f}ms {median([r.faults for r in runs['A']]):8.0f} {median([r.faults for r in runs['B']]):8.0f}  {verdict}", flush=True)
    shutil.rmtree(out, ignore_errors=True)


def scale(args):
    """One basalt binary on every task at each of `--threads-list`: median wall
    time, its speedup over the first, and total CPU time against the first's (1.0
    is no work added by running wider)."""
    d = data_dir(args, args.sf)
    counts = [int(x) for x in args.threads_list.split(",")]
    out = tempfile.mkdtemp(prefix="basalt-bench-")
    tools = {"basalt": args.basalt or find_tools(args)["basalt"]}
    print(f"{tools['basalt']}, {args.n} runs each, SF{args.sf:g}; per thread count: wall ms, speedup, CPU ms, CPU / CPU at {counts[0]}\n")
    for t in basalt_tasks(args):
        base = None
        cells = []
        for j in counts:
            rs = []
            for k in range(args.n + 1):
                text = render("basalt", t["per"]["basalt"], d, out)
                shutil.rmtree(out, ignore_errors=True)
                os.makedirs(out)
                prepare(t, tools, d, out)
                cmd, env = command("basalt", text, d, out, j, tools, False)
                r = measure(cmd, env, False, sample=False)
                if r.code != 0:
                    sys.exit(f"{t['name']} failed at {j} threads: {r.err.strip()[-300:]}")
                if k > 0:
                    rs.append(r)
            w = median([r.wall for r in rs])
            c = median([r.cpu for r in rs])
            if base is None:
                base = (w, c)
            cells.append(f"{j}: {w * 1000:.0f} {base[0] / w:.1f}x {c * 1000:.0f} {c / base[1]:.1f}")
        print(f"{t['name']:22} " + "  |  ".join(cells), flush=True)
    shutil.rmtree(out, ignore_errors=True)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        child(sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5] == "1", sys.argv[6])
        return
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("cmd", choices=["gen", "check", "run", "ab", "scale"])
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--big", action="store_true", help="allow SF10 and above")
    ap.add_argument("--data", default="", help="the data folder (default ~/.local/share/basalt-bench/data/sf<N>)")
    ap.add_argument("--db-data", default="", help="run: the data folder of the database suite, when not --data's")
    ap.add_argument("--timeout", type=int, default=600, help="run: the seconds past which a process is stopped")
    ap.add_argument("-n", type=int, default=3, help="repetitions; the best counts")
    ap.add_argument("--threads", type=int, default=0, help="threads for every engine (default: all cores)")
    ap.add_argument("--engine", action="append", default=[], choices=ENGINES)
    ap.add_argument("--filter", default="", help="only tasks whose name holds this")
    ap.add_argument("--basalt", default="")
    ap.add_argument("--duckdb", default="")
    ap.add_argument("--clickhouse", default="")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--a", default="", help="ab: the baseline basalt")
    ap.add_argument("--b", default="", help="ab: the candidate (default: --a, the noise floor)")
    ap.add_argument("--suite", default="analytics", choices=["analytics", "movement", "database", "all"], help="ab and scale: which tasks (all: analytics and movement)")
    ap.add_argument("--no-lake", action="store_true", help="gen: skip the Iceberg and Delta copies of the tables")
    ap.add_argument("--db", action="store_true", help="gen: load the database suite's source into its servers; check and run: take the database suite too")
    ap.add_argument("--threads-list", default="1,2,4,8,16", help="scale: the thread counts")
    args = ap.parse_args()
    global SCALE
    SCALE = args.sf
    {"gen": gen, "check": check, "run": run, "ab": ab, "scale": scale}[args.cmd](args)


if __name__ == "__main__":
    main()
