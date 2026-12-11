# Playground

basalt runs right here, in your browser: the same engine as the command line,
built for WebAssembly, from the latest release. Nothing leaves the page. Write a
script, press **Run** (or Ctrl+Enter), and the rows come back as `basalt run`
prints them.

Three sample files are already there: `orders.csv`, `customers.json` and
`products.csv`, a small coffee shop's orders. A `LOAD INTO` writes a file you can
read back, and **Share link** puts the script in the page's address.

<div id="pg-editor">
<div class="pg-side">
<textarea spellcheck="false">-- Revenue by region and category, paid orders only.
SELECT c.region,
       p.category,
       count(*)                      AS orders,
       round(sum(o.qty * p.price), 2) AS revenue
FROM 'orders.csv'     o
JOIN 'customers.json' c ON c.id  = o.customer_id
JOIN 'products.csv'   p ON p.sku = o.sku
WHERE o.status &lt;&gt; 'refunded'
GROUP BY c.region, p.category
ORDER BY revenue DESC;</textarea>
<div class="pg-files" title="Files in the engine's memory"></div>
</div>
<div class="pg-bar">
<button type="button" class="pg-button pg-run">▶ Run</button>
<button type="button" class="pg-button pg-reset">↺ Reset</button>
<button type="button" class="pg-button pg-share">Share link</button>
</div>
<div class="pg-out" hidden></div>
</div>

What the browser build leaves out (databases, network paths, threads) is in
[WebAssembly](tools/wasm.md). The [tutorial](tutorial/index.md) walks through the
language with examples that run here too.
