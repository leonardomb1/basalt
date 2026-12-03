# WebAssembly

`zig build wasm` builds `basalt.wasm`, the engine for a browser, Node, Bun, Deno or
any embedded V8 or JavaScriptCore, and `wasm/basalt.mjs`, the module that runs it.
They are installed under `zig-out/bin/` and `zig-out/wasm/`, and each release
attaches both. The module needs no dependency: only the WebAssembly API and
`crypto.getRandomValues`. `node tests/wasm/smoke.mjs` runs the build's smoke test,
as CI does.

```js
import { Basalt } from "./basalt.mjs";

const db = await Basalt.load(await fetch("basalt.wasm"));
db.writeFile("sales.csv", "region,amount\nnorth,10\nsouth,7\nnorth,5\n");
const csv = db.query("SELECT region, sum(amount) AS total FROM 'sales.csv' GROUP BY region ORDER BY region;");
// region,total\nnorth,15\nsouth,7\n
```

`Basalt.load` takes the module's bytes, a `Response`, or a URL to fetch.
`writeFile(path, data)` puts text or bytes in the engine's in-memory filesystem,
making the path's folders. A script reads and writes these files by their paths, as
`basalt run` reads the disk, so a `LOAD INTO 'out.parquet'` leaves a file that
`readFile("out.parquet")` returns. `files()` lists them and `removeFile` drops one.

`query(script, { format })` runs a script and returns what it prints: text for
`csv` (the default), `json`, `tsv` and `table`, and bytes for `arrow` (an Arrow IPC
stream). A script may hold several statements, including LETs and loads. A
failure throws an `Error` whose message is basalt's own, with its line and column
for a parse error.

## What the build holds

The language, the planner and the engine are the same as the command line's:
joins (ASOF included), windows, aggregates, regex and fuzzy matching; CSV (gzip
too), JSON, NDJSON, Parquet, Arrow, Avro, XML and Excel files and Delta tables, read
and written. The desk check's queries over TPC-H give the native build's answers,
and the build runs in Chromium, Firefox and WebKit, Node, Deno and Bun.

Left out, and an error naming the network if a script reaches for them:

- databases (PostgreSQL, MySQL, SQL Server, StarRocks, Doris) and every connection;
- HTTP, S3, Azure, GCS, SFTP, FTP and SMB paths;
- environment variables: `env()` reads nothing.

The engine runs on one thread and holds its data in the module's memory, at most
4 GB on wasm32; a sort, join or aggregate does not spill to disk. It runs about
twice as slow as the native build on one thread.

## How the code keeps one source

`src/base/platform.zig` holds what the target can do as constants known when
compiling (`threads`, `net`, `mmap`, `posix_fs`). A branch on a constant that is
false is never analyzed, so the native build compiles exactly as before and the
wasm build leaves out the network, the threads and the disk:

- `platform.spawn`, `platform.Atomic`, `platform.gpa`, `platform.getenv` and
  `platform.syncFile` stand where the code called `std.Thread.spawn`,
  `std.atomic.Value(u64)`, `std.heap.smp_allocator`, `std.posix.getenv` and
  `File.sync`, and are those calls in the native build;
- a union field typed `platform.Net(T)` is `noreturn` without the network, so the
  compiler skips every switch prong on it (`format/bytes.zig`, `format/stream.zig`);
- the entry points that open a connection return `error.NetworkNotBuiltIn` first
  (`net/conn.zig`, `store/remotefs.zig`, `runtime/connect.zig`, ...), so nothing
  past them is compiled in.

`src/wasm.zig` is the module's entry, beside `src/main.zig`.
