// The playground demo, run by tools/demo/playground.sh in Playwright's image: the
// book served from /book, a query typed into the Playground page's editor and run,
// then a load and a read of what it wrote, recorded as video into /out.
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { extname, join } from "node:path";
import { createRequire } from "node:module";

const { chromium } = createRequire("/tmp/pw/")("playwright-core");
const types = { ".html": "text/html", ".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css", ".wasm": "application/wasm", ".json": "application/json", ".svg": "image/svg+xml", ".woff2": "font/woff2" };
const server = createServer(async (req, res) => {
  const p = decodeURIComponent(new URL(req.url, "http://x").pathname);
  try {
    const body = await readFile(join("/book", p.endsWith("/") ? p + "index.html" : p));
    res.writeHead(200, { "content-type": types[extname(p)] || "application/octet-stream" });
    res.end(body);
  } catch {
    res.writeHead(404);
    res.end();
  }
}).listen(8099);

const size = { width: 900, height: 640 };
const browser = await chromium.launch();
const context = await browser.newContext({ viewport: size, recordVideo: { dir: "/out", size }, colorScheme: "dark" });
await context.addInitScript(() => { try { localStorage.setItem("mdbook-sidebar", "hidden"); } catch (_) { } });
const page = await context.newPage();
await page.goto("http://localhost:8099/playground.html");
await page.evaluate(() => document.querySelector("#pg-editor").scrollIntoView({ block: "start" }));
const editor = page.locator("#pg-editor textarea");
const run = page.locator("#pg-editor .pg-run");
const done = () => page.waitForFunction(() => { const o = document.querySelector("#pg-editor .pg-out"); return o && !o.hidden && !/^(loading|running)/.test(o.textContent); });

async function type(text) {
  await editor.fill("");
  await editor.focus();
  await page.keyboard.type(text, { delay: 14 });
  await page.waitForTimeout(500);
}

await page.waitForTimeout(800);
await type("SELECT c.region, round(sum(o.qty * p.price), 2) AS revenue\nFROM 'orders.csv' o\nJOIN 'customers.json' c ON c.id = o.customer_id\nJOIN 'products.csv' p ON p.sku = o.sku\nGROUP BY c.region\nORDER BY revenue DESC;");
await run.click();
await done();
await page.waitForTimeout(2500);
await type("LOAD INTO 'lake/sales/' WITH (format = 'delta') AS\nSELECT * FROM 'orders.csv' WHERE status <> 'refunded';\n\nSELECT version, operation FROM table_history('lake/sales/');\nSELECT status, count(*) AS orders FROM 'lake/sales/' GROUP BY status;");
await run.click();
await done();
await page.waitForTimeout(3500);
await context.close();
await browser.close();
server.close();
