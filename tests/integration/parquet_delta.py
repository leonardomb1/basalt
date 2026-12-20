"""The DELTA-encoded pages basalt writes, against pyarrow's reading of them.

Usage: python tests/integration/parquet_delta.py <basalt> <scratch dir>
basalt writes integers, dates, decimals, timestamps, text (sorted keys, random hex,
empty, non-ASCII, NULL) and bytes as Parquet, by default and with
`encodings = 'plain'`, and rewrites nested columns from a file pyarrow writes. Each
file's chunks must take the encodings expected, and every cell pyarrow reads must
equal basalt's own reading (written as Arrow IPC) or, for nested columns, the
source's. Exits non-zero on any mismatch.
"""
import sys, subprocess, collections
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.ipc as ipc

B, S = sys.argv[1], sys.argv[2]
N = 150001
FLAT = f"""SELECT range AS id,
  xxhash64(CAST(range AS STRING)) AS h,
  CASE WHEN range % 7 = 0 THEN NULL ELSE range * 1000 + xxhash64(CAST(range AS STRING)) % 1000 END AS clustered,
  CASE WHEN range % 2 = 0 THEN 9223372036854775807 ELSE -9223372036854775807 - 1 END AS swing,
  date_add('day', CAST(xxhash64('d' || CAST(range AS STRING)) % 20000 AS INT), DATE '1970-01-01') AS d,
  CAST(CAST(xxhash64('p' || CAST(range AS STRING)) % 99999999 AS DECIMAL(9,0)) / 100 AS DECIMAL(9,2)) AS dec9,
  CAST(CAST(xxhash64('q' || CAST(range AS STRING)) % 999999999999999999 AS DECIMAL(18,0)) / 10000 AS DECIMAL(18,4)) AS dec18,
  to_timestamp(1000000000 + range * 1.234567) AS ts,
  md5(CAST(range AS STRING)) AS hex,
  'https://example.com/catalog/item-' || lpad(CAST(range AS STRING), 9, '0') AS url,
  CASE WHEN range % 5 = 0 THEN '' WHEN range % 11 = 0 THEN NULL ELSE 'ação ' || substr(md5(CAST(range AS STRING)), 1, CAST(range % 17 AS INT)) || ' 日本語' END AS txt,
  from_base64(to_base64(md5('b' || CAST(range AS STRING)))) AS b
FROM range({N})"""
AUTO = {'id': 'DELTA_BINARY_PACKED', 'h': 'PLAIN', 'clustered': 'DELTA_BINARY_PACKED', 'swing': 'RLE_DICTIONARY',
        'd': 'DELTA_BINARY_PACKED', 'dec9': 'DELTA_BINARY_PACKED', 'dec18': 'DELTA_BINARY_PACKED', 'ts': 'DELTA_BINARY_PACKED',
        'hex': 'DELTA_LENGTH_BYTE_ARRAY', 'url': 'DELTA_BYTE_ARRAY', 'txt': 'DELTA_LENGTH_BYTE_ARRAY', 'b': 'DELTA_LENGTH_BYTE_ARRAY',
        'nums.list.element': 'DELTA_BINARY_PACKED', 'tags.list.element': 'DELTA_BYTE_ARRAY', 'doc.n': 'DELTA_BINARY_PACKED'}
bad = 0


def fail(*what):
    global bad
    print('FAIL', *what)
    bad += 1


def basalt(sql):
    r = subprocess.run([B, 'run', '-q', '-j', '1', '-c', sql], capture_output=True, text=True)
    if r.returncode != 0:
        print('FAIL', sql[:120], r.stderr.strip()[:300])
        sys.exit(1)


def encodings(path):
    md = pq.ParquetFile(path).metadata
    out = collections.defaultdict(set)
    for g in range(md.num_row_groups):
        for j in range(md.num_columns):
            c = md.row_group(g).column(j)
            out[c.path_in_schema].update(c.encodings)
    return out


def cells(col):
    vals = col.to_pylist()
    return [dict(v) if isinstance(v, list) and pa.types.is_map(col.type) else v for v in vals]


def compare(name, want, got):
    for n in want.column_names:
        w, g = want.column(n), got.column(n)
        try:
            if g.cast(w.type).equals(w):
                continue
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
            pass
        wl, gl = cells(w), cells(g)
        if wl != gl:
            i = next((i for i, (x, y) in enumerate(zip(wl, gl)) if x != y), min(len(wl), len(gl)))
            fail(name, n, 'row', i, wl[i] if i < len(wl) else None, gl[i] if i < len(gl) else None)


for opt in ('', " WITH (encodings = 'plain')"):
    name = f"{S}/delta_{'plain' if opt else 'auto'}"
    basalt(f"LOAD INTO '{name}.parquet'{opt} AS {FLAT};")
    basalt(f"LOAD INTO '{name}.arrow' AS SELECT * FROM '{name}.parquet';")
    for col, e in encodings(name + '.parquet').items():
        if opt and not e <= {'PLAIN', 'RLE_DICTIONARY'}:
            fail(name, col, 'takes', sorted(e), "under encodings = 'plain'")
        if not opt and AUTO[col] not in e:
            fail(name, col, 'takes', sorted(e), 'not', AUTO[col])
    want = pq.read_table(name + '.parquet')
    if want.num_rows != N:
        fail(name, want.num_rows, 'rows')
    compare(name, want, ipc.open_file(name + '.arrow').read_all())

n = 60000
src = pa.table({
    'id': pa.array(range(n), pa.int64()),
    'nums': pa.array([None if i % 13 == 0 else [i * 10 + k for k in range(i % 5)] for i in range(n)], pa.list_(pa.int64())),
    'tags': pa.array([None if i % 17 == 0 else ['tag-%06d' % (i + k) if k % 3 else None for k in range(i % 4)] for i in range(n)], pa.list_(pa.string())),
    'doc': pa.array([None if i % 19 == 0 else {'n': (i * 7919) % 2**40 - 2**39, 'name': 'nome-%d-ç' % (i // 3)} for i in range(n)],
                    pa.struct([('n', pa.int64()), ('name', pa.string())])),
    'm': pa.array([None if i % 23 == 0 else [('k%d' % (i % 50), i), ('z', -i)] for i in range(n)], pa.map_(pa.string(), pa.int64())),
})
pq.write_table(src, f'{S}/delta_nested_src.parquet', row_group_size=25000)
basalt(f"LOAD INTO '{S}/delta_nested.parquet' AS SELECT * FROM '{S}/delta_nested_src.parquet';")
for col, e in encodings(f'{S}/delta_nested.parquet').items():
    if col in AUTO and AUTO[col] not in e:
        fail('nested', col, 'takes', sorted(e), 'not', AUTO[col])
compare('nested', src, pq.read_table(f'{S}/delta_nested.parquet'))
sys.exit(1 if bad else 0)
