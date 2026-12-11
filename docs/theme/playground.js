// basalt in the page: every ```sql,basalt block of the book gets a Run button
// and becomes editable, and the Playground page's editor runs what is typed in it.
// The engine is the latest release's basalt.wasm, fetched once a run asks for it;
// the book's sample files (playground/data/) are written into its in-memory
// filesystem first. A page keeps one session, so a block reads what an earlier
// block of the page loaded or declared; Reset starts it afresh.
(function () {
  "use strict";

  const root = typeof path_to_root === "string" ? path_to_root : "";
  const base = root + "playground/";
  const samples = ["orders.csv", "customers.json", "products.csv"];
  let engine = null;

  function load(status) {
    if (!engine) {
      engine = (async () => {
        status("loading basalt.wasm (about 5 MB, once)…");
        const { Basalt } = await import(new URL(base + "basalt.mjs", document.baseURI).href);
        const db = await Basalt.load(new URL(base + "basalt.wasm", document.baseURI).href);
        await seed(db);
        return db;
      })();
      engine.catch(() => { engine = null; });
    }
    return engine;
  }

  async function seed(db) {
    for (const f of samples) {
      const r = await fetch(base + "data/" + f);
      if (r.ok) db.writeFile(f, new Uint8Array(await r.arrayBuffer()));
    }
  }

  async function reset(status) {
    const db = await load(status);
    db.reset();
    for (const f of db.files()) db.removeFile(f);
    await seed(db);
  }

  function run(db, script) {
    const t0 = performance.now();
    const text = db.query(script, { format: "table" }).replace(/(\(\d[\d,]* rows?\))\n(?=\S)/g, "$1\n\n");
    const ms = Math.max(1, Math.round(performance.now() - t0));
    return { text: text.trimEnd() || "(done: nothing printed)", ms };
  }

  function show(out, res) {
    out.hidden = false;
    out.classList.toggle("pg-error", !!res.error);
    out.textContent = res.error ? res.error : res.text;
    if (!res.error) {
      const note = document.createElement("span");
      note.className = "pg-note";
      note.textContent = "\n" + res.ms + " ms in your browser";
      out.appendChild(note);
    }
  }

  async function execute(script, out, button) {
    const label = button.textContent;
    button.disabled = true;
    const status = (s) => { out.hidden = false; out.classList.remove("pg-error"); out.textContent = s; };
    try {
      const db = await load(status);
      status("running…");
      await new Promise((r) => setTimeout(r));
      show(out, run(db, script));
    } catch (e) {
      const where = e.line ? ` (line ${e.line}, column ${e.col})` : "";
      show(out, { error: (e.message || String(e)) + where });
    } finally {
      button.disabled = false;
      button.textContent = label;
    }
  }

  function button(text, title) {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "pg-button";
    b.textContent = text;
    b.title = title;
    return b;
  }

  function blocks() {
    for (const code of document.querySelectorAll("code.basalt")) {
      const pre = code.parentElement;
      if (pre.dataset.pg) continue;
      pre.dataset.pg = "1";
      pre.classList.add("pg-block");
      code.setAttribute("contenteditable", "plaintext-only");
      code.setAttribute("spellcheck", "false");
      const bar = document.createElement("div");
      bar.className = "pg-bar";
      const go = button("▶ Run", "Run in your browser (Ctrl+Enter)");
      const again = button("↺ Reset", "Forget this page's tables and files and reload the samples");
      bar.append(go, again);
      const out = document.createElement("div");
      out.className = "pg-out";
      out.hidden = true;
      pre.after(bar, out);
      const fire = () => execute(code.innerText, out, go);
      go.addEventListener("click", fire);
      code.addEventListener("keydown", (e) => {
        e.stopPropagation();
        if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); fire(); }
      });
      again.addEventListener("click", async () => {
        await reset((s) => { out.hidden = false; out.textContent = s; });
        out.hidden = false;
        out.classList.remove("pg-error");
        out.textContent = "session reset: the sample files are back as they were";
      });
    }
  }

  function editor() {
    const box = document.getElementById("pg-editor");
    if (!box) return;
    const input = box.querySelector("textarea");
    const out = box.querySelector(".pg-out");
    const go = box.querySelector(".pg-run");
    const files = box.querySelector(".pg-files");
    const share = box.querySelector(".pg-share");
    if (location.hash.startsWith("#q=")) {
      try { input.value = decodeURIComponent(escape(atob(location.hash.slice(3)))); } catch (_) { }
    }
    const paint = highlighter(input);
    const list = async () => {
      const db = await engine;
      if (db) files.textContent = db.files().sort().join("\n");
    };
    const fire = async () => { await execute(input.value, out, go); list(); };
    go.addEventListener("click", fire);
    input.addEventListener("keydown", (e) => {
      e.stopPropagation();
      if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); fire(); }
    });
    share.addEventListener("click", () => {
      history.replaceState(null, "", "#q=" + btoa(unescape(encodeURIComponent(input.value))));
      navigator.clipboard && navigator.clipboard.writeText(location.href);
      share.textContent = "link copied";
      setTimeout(() => { share.textContent = "Share link"; }, 1500);
    });
    box.querySelector(".pg-reset").addEventListener("click", async () => {
      await reset((s) => { out.hidden = false; out.textContent = s; });
      out.textContent = "session reset";
      list();
    });
    files.textContent = samples.join("\n");
    paint();
  }

  // The editor's SQL coloured as the book's blocks are: the textarea's text is
  // transparent over a highlighted copy of it, repainted on each edit and scrolled
  // with it.
  function highlighter(input) {
    const box = document.createElement("div");
    box.className = "pg-code";
    const pre = document.createElement("pre");
    pre.className = "pg-hl";
    pre.setAttribute("aria-hidden", "true");
    const code = document.createElement("code");
    code.className = "hljs language-sql";
    pre.appendChild(code);
    input.before(box);
    box.append(pre, input);
    const paint = () => {
      const text = input.value + "\n";
      if (window.hljs) code.innerHTML = hljs.highlight("sql", text, true).value;
      else code.textContent = text;
      pre.scrollTop = input.scrollTop;
      pre.scrollLeft = input.scrollLeft;
    };
    input.addEventListener("input", paint);
    input.addEventListener("scroll", () => { pre.scrollTop = input.scrollTop; pre.scrollLeft = input.scrollLeft; });
    return paint;
  }

  function start() { blocks(); editor(); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
