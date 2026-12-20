"""WHERE over dictionary-coded string chunks against the same rows written PLAIN.

Usage: python tests/integration/parquet_dict_filter.py <basalt> <scratch dir>
pyarrow writes one table three ways: dictionary pages, a dictionary page so small
that each chunk falls back to PLAIN pages part way, and no dictionary. Its string
columns hold nulls, empty and non-ASCII strings and LIKE's own characters. basalt
answers each predicate over the dictionary files at -j 1 and -j 4, and every
answer must be the one it gives over the PLAIN file, row for row. Exits non-zero
on any mismatch.
"""
import sys, random, subprocess
import pyarrow as pa, pyarrow.parquet as pq
random.seed(23)
B, S = sys.argv[1], sys.argv[2]
N = 40000
pool = [None, '', 'a', 'ab', 'abc', 'b', '%', '_', 'a%c', 'a_c', '\\', 'a\\b', 'é', 'ÉA', '日本',
        'google.com', 'x.google.y', 'zz', 'a ', ' a']
t = pa.table({
    'id': pa.array(range(N), pa.int64()),
    's': pa.array([random.choice(pool) for _ in range(N)], pa.string()),
    'u': pa.array([None if i % 37 == 0 else f'u{random.randint(0, 3000)}-{"x" * (i % 5)}' for i in range(N)], pa.string()),
    'g': pa.array([['p', 'q', 'é'][i % 3] for i in range(N)], pa.string()),
})
files = {}
for name, kw in (('dict', {}), ('fallback', {'dictionary_pagesize_limit': 2048}), ('plain', {'use_dictionary': False})):
    for version in ('1.0', '2.0'):
        path = f'{S}/dictf_{name}_{version}.parquet'
        pq.write_table(t, path, row_group_size=7000, data_page_size=8 << 10, data_page_version=version, **kw)
        files[(name, version)] = path

preds = [
    "s = 'a'", "s <> ''", "s IN ('a', 'é', '', 'zz')", "s NOT IN ('a', 'b', '%')",
    "s LIKE '%a%'", "s LIKE 'a_c' OR s LIKE '%\\%'", "s LIKE '_'", "s NOT LIKE '%google%'",
    "s IS NULL OR s ILIKE 'é%'", "s IS NOT NULL AND s < 'b'", "s BETWEEN 'a' AND 'b'",
    "NOT (s = 'zz' OR s IS NULL)", "u LIKE 'u1%'", "u >= 'u2' AND u NOT LIKE '%xx%'",
    "u IN ('u1-', 'u10-x', 'u2999-xxxx') OR u IS NULL", "s LIKE 'a%' OR u = 'u3-'",
    "s <> '' AND u LIKE '%-xxx'",
]
shapes = [
    "SELECT id, s, u FROM '{f}' WHERE {p} ORDER BY id",
    "SELECT g, count(*) AS c, min(u) AS lo, max(s) AS hi FROM '{f}' WHERE {p} GROUP BY g ORDER BY g",
]

def answer(path, sql, j):
    out = f'{S}/dictf_out.csv'
    r = subprocess.run([B, 'run', '-q', '-j', str(j), '-c', f"LOAD INTO '{out}' AS {sql.format(f=path)};"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        print('FAIL', path, sql, r.stderr.strip()[:300])
        sys.exit(1)
    with open(out, encoding='utf-8') as fh:
        return fh.read()

for version in ('1.0', '2.0'):
    for p in preds:
        for shape in shapes:
            sql = shape.replace('{p}', p)
            want = answer(files[('plain', version)], sql, 1)
            for name in ('dict', 'fallback'):
                for j in (1, 4):
                    got = answer(files[(name, version)], sql, j)
                    if got != want:
                        print('FAIL', name, version, f'-j {j}', sql)
                        sys.exit(1)
print('ok')
