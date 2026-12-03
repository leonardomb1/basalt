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
throws("network is left out", () => db.query("SELECT * FROM 'https://example.com/a.csv';"), /Network/);

if (failed) {
  console.log(`${failed} failed`);
  process.exit(1);
}
console.log("all passed");
