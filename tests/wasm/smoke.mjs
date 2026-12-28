// The wasm build's smoke test: basalt.wasm through wasm/basalt.mjs as a host would
// load it, over the in-memory filesystem. Run with Node, Bun or Deno:
//   node tests/wasm/smoke.mjs zig-out/bin/basalt.wasm zig-out/wasm/basalt.mjs
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";

const [wasmPath = "zig-out/bin/basalt.wasm", gluePath = "zig-out/wasm/basalt.mjs"] = process.argv.slice(2);
const { Basalt } = await import(pathToFileURL(resolve(gluePath)).href);
const db = await Basalt.load(await readFile(wasmPath));

let failed = 0;
function check(name, got, want) {
  if (got === want) {
    console.log(`ok   ${name}`);
  } else {
    failed++;
    console.log(`FAIL ${name}\n  got:  ${JSON.stringify(got)}\n  want: ${JSON.stringify(want)}`);
  }
}
function throws(name, fn, pattern) {
  try {
    fn();
    check(name, "no error", `an error matching ${pattern}`);
  } catch (e) {
    check(name, pattern.test(e.message), true);
  }
}

const rows = ["id,region,amount"];
const want = { east: [0, 0], north: [0, 0], south: [0, 0] };
let over90 = 0;
for (let i = 0; i < 5000; i++) {
  const region = ["north", "south", "east"][i % 3];
  const amount = i % 97;
  rows.push(`${i},${region},${amount}`);
  want[region][0]++;
  want[region][1] += amount;
  if (amount > 90) over90++;
}
db.writeFile("data/sales.csv", rows.join("\n") + "\n");

check(
  "group by over csv",
  db.query("SELECT region, count(*) AS n, sum(amount) AS total FROM 'data/sales.csv' GROUP BY region ORDER BY region;"),
  "region,n,total\n" + Object.entries(want).map(([r, [n, t]]) => `${r},${n},${t}\n`).join(""),
);

check(
  "order by with limit",
  db.query("SELECT id, amount FROM 'data/sales.csv' ORDER BY amount DESC, id LIMIT 3;"),
  "id,amount\n96,96\n193,96\n290,96\n",
);

db.query("LOAD INTO 'data/z.parquet' WITH (compression = 'zstd') AS SELECT range AS id, 'n' || CAST(range % 700 AS VARCHAR) AS s FROM RANGE(50000);");
check(
  "zstd parquet read back",
  db.query("SELECT sum(id) AS t, count(DISTINCT s) AS d FROM 'data/z.parquet';"),
  "t,d\n1249975000,700\n",
);
db.query("LOAD INTO 'data/hot.parquet' AS SELECT * FROM 'data/sales.csv' WHERE amount > 90;");
check("parquet written", db.files().includes("data/hot.parquet"), true);
check(
  "parquet read back",
  db.query("SELECT count(*) AS n, min(amount) AS lo FROM 'data/hot.parquet';"),
  `n,lo\n${over90},91\n`,
);

check(
  "json format",
  db.query("SELECT 1 AS a, 'x' AS b;", { format: "json" }).trim(),
  '{"a":1,"b":"x"}',
);

const arrow = db.query("SELECT id FROM 'data/sales.csv' LIMIT 10;", { format: "arrow" });
check("arrow stream is bytes", arrow instanceof Uint8Array && arrow.length > 0, true);

throws("parse error carries its position", () => db.query("SELEC 1;"), /1:\d+/);
const chain = ["c0 AS (SELECT id FROM 'data/sales.csv')"];
for (let i = 1; i < 8000; i++) chain.push(`c${i} AS (SELECT id FROM c${i - 1} WHERE id >= 0)`);
throws("a query deeper than the stack is refused", () => db.query(`WITH ${chain.join(",\n")}\nSELECT count(*) AS n FROM c7999;`), /nests too deep/);
check("the session runs on after it", db.query("SELECT 1 AS a;"), "a\n1\n");
throws("network is left out", () => db.query("SELECT * FROM 'https://example.com/a.csv';"), /Network/);

db.query("LET top = (SELECT max(amount) AS m FROM 'data/sales.csv');");
db.query("CREATE FUNCTION twice(x) AS x * 2;");
check("a LET and a function stay for the next call", db.query("SELECT twice($top) AS t;"), "t\n192\n");
db.query("LET hot = TABLE (SELECT id FROM 'data/sales.csv' WHERE amount > 90);");
check("a table LET's rows are held", db.query("SELECT count(*) AS n FROM hot;"), `n\n${over90}\n`);
db.query("PARAM since INT DEFAULT 0;");
check("params bind for one call", db.query("SELECT $since AS s;", { params: { since: 7 } }), "s\n7\n");
check("a param's default holds without one", db.query("SELECT $since AS s;"), "s\n0\n");
throws("an unknown param is refused", () => db.query("SELECT 1 AS a;", { params: { nope: 1 } }), /nope/);
check("explain prints a plan", /scan/.test(db.explain("SELECT id FROM 'data/sales.csv' WHERE amount > 3;")), true);
check("explain analyze reports rows", /5,?000/.test(db.explain("SELECT id FROM 'data/sales.csv';", { analyze: true })), true);
const diags = db.check("SELECT nope FROM 'data/sales.csv';");
check("check lists a problem with its position", diags.length === 1 && diags[0].line === 1 && /nope/.test(diags[0].message ?? diags[0].msg), true);
check("check knows the session", db.check("SELECT twice($top) AS t;").length, 0);
check("hover names a function", db.hover("SELECT twice(1);", 8)?.kind, "function");
check("complete offers names", db.complete("SELECT tw", 9).items.some((i) => i.text === "twice"), true);
check("format lays out a script", typeof db.format("select   1 as a;"), "string");
check("catalog lists built-ins", JSON.stringify(db.catalog()).includes("jaro_similarity"), true);
db.reset();
throws("reset forgets the session", () => db.query("SELECT twice(1) AS t;"), /twice/);
db.writeFile("lib/kit.sql", "EXPORT FUNCTION half(x) AS x / 2;\n");
check("an @include reads the in-memory files", db.query("@include 'lib/../lib/kit.sql' AS kit;\nSELECT kit.half(10) AS h;"), "h\n5\n");
db.mkdir("made/here");
db.query("LOAD INTO 'made/here/x.csv' AS SELECT 1 AS a;");
db.query("LOAD INTO 'new/deep/x.csv' AS SELECT 1 AS a;");
check("a LOAD makes its folders", db.files().filter((f) => f.endsWith("x.csv")).sort().join(","), "made/here/x.csv,new/deep/x.csv");

if (failed) {
  console.log(`${failed} failed`);
  process.exit(1);
}
console.log("all passed");
