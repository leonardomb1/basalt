"""Whole-chunk PLAIN pages against pyarrow's own reading of them.

Usage: python tests/integration/parquet_pages.py <basalt> <scratch dir>
Columns of 8-byte numbers (DOUBLE, INT64, microsecond timestamps) and some that
are not (millisecond timestamps, INT32), required and optional, with nulls and
without, each row group's column one data page (v1 and v2) under snappy, zstd
and no codec, plus pages a page size cuts in several. basalt reads each file and
writes it as Arrow IPC; every cell must equal pyarrow's. Exits non-zero on any
mismatch.
"""
import sys, random, subprocess, datetime as dt
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.ipc as ipc
random.seed(11)
B, S = sys.argv[1], sys.argv[2]
N = 30000
base = dt.datetime(2020, 1, 1)
def col(gen, nulls):
    return [None if nulls and random.random() < 0.1 else gen(i) for i in range(N)]
for nulls in (False, True):
    data = {
        'id': list(range(N)),
        'd': col(lambda i: random.uniform(-1e6, 1e6), nulls),
        'big': col(lambda i: random.randint(-2**62, 2**62), nulls),
        'ts': col(lambda i: base + dt.timedelta(microseconds=random.randint(0, 10**14)), nulls),
        'ms': col(lambda i: base + dt.timedelta(milliseconds=random.randint(0, 10**11)), nulls),
        'small': col(lambda i: random.randint(-2**31, 2**31 - 1), nulls),
    }
    schema = pa.schema([
        pa.field('id', pa.int64(), nullable=False),
        pa.field('d', pa.float64()),
        pa.field('big', pa.int64(), nullable=True),
        pa.field('req', pa.float64(), nullable=False),
        pa.field('ts', pa.timestamp('us')),
        pa.field('ms', pa.timestamp('ms')),
        pa.field('small', pa.int32()),
    ])
    data['req'] = [float(i) * 0.5 for i in range(N)]
    t = pa.Table.from_pydict({f.name: data[f.name] for f in schema}, schema=schema)
    for version in ('1.0', '2.0'):
        for codec in ('snappy', 'zstd', 'none'):
            for page in ('whole', 'cut'):
                name = f"{S}/pages_{'nulls' if nulls else 'dense'}_{version}_{codec}_{page}"
                pq.write_table(t, name + '.parquet', compression=codec, data_page_version=version,
                               row_group_size=10000, use_dictionary=False,
                               data_page_size=(1 << 30) if page == 'whole' else 16 << 10)
                r = subprocess.run([B, 'run', '-q', '-j', '4', '-c',
                                    f"LOAD INTO '{name}.arrow' AS SELECT * FROM '{name}.parquet' ORDER BY id;"],
                                   capture_output=True, text=True)
                if r.returncode != 0:
                    print('FAIL', name, r.stderr.strip()[:300])
                    sys.exit(1)
                got = ipc.open_file(name + '.arrow').read_all()
                want = pq.read_table(name + '.parquet')
                for f in want.schema:
                    w = want.column(f.name).to_pylist()
                    g = got.column(f.name).to_pylist()
                    if w != g:
                        bad = next(i for i, (a, b) in enumerate(zip(w, g)) if a != b)
                        print('FAIL', name, f.name, 'row', bad, w[bad], g[bad])
                        sys.exit(1)
print('ok')
