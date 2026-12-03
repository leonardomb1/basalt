// basalt in WebAssembly, for browsers, Node, Bun, Deno and any embedded V8 or
// JavaScriptCore: no dependencies, only the WebAssembly API.
//
// The engine reads and writes files through WASI; this module answers those calls
// from an in-memory filesystem (`writeFile`, `readFile`, `files`), so a script reads
// the files handed to it and leaves the ones it writes there. Standard output is the
// query result, in the format asked for. Directory fd 3 is the working directory,
// as Zig's std expects of the first preopen.
//
// The engine is a session, as `basalt kernel` is: each call is one of its JSON
// requests, and what a script declares stays for the next one until `reset`.
//
//   const db = await Basalt.load(await fetch("basalt.wasm"));
//   db.writeFile("sales.csv", "region,amount\nnorth,10\nsouth,7\n");
//   const csv = db.query("SELECT region, sum(amount) AS total FROM 'sales.csv' GROUP BY region;");

const E = { SUCCESS: 0, BADF: 8, EXIST: 20, INVAL: 28, ISDIR: 31, NOENT: 44, NOSYS: 52, NOTDIR: 54, NOTEMPTY: 55, NOTSUP: 58 };
const FT = { CHAR: 2, DIR: 3, FILE: 4 };
const O = { CREAT: 1, DIRECTORY: 2, EXCL: 4, TRUNC: 8 };
const FORMATS = ["table", "json", "csv", "tsv", "arrow"];
const enc = new TextEncoder();
const dec = new TextDecoder();

/** The canonical form of `rel` under the directory path `base`: no `.`, `..` or empty parts. */
function resolve(base, rel) {
  const parts = rel.startsWith("/") ? [] : base.split("/").filter(Boolean);
  for (const p of rel.split("/")) {
    if (p === "" || p === ".") continue;
    if (p === "..") parts.pop();
    else parts.push(p);
  }
  return parts.join("/");
}

/** A file's bytes that grow by doubling, `size` of them in use. */
class Node {
  constructor(kind, data) {
    this.kind = kind;
    this.data = data ?? new Uint8Array(0);
    this.size = this.data.length;
    this.mtime = BigInt(Date.now()) * 1000000n;
  }
  bytes() {
    return this.data.subarray(0, this.size);
  }
  reserve(n) {
    if (n <= this.data.length) return;
    const next = new Uint8Array(Math.max(n, this.data.length * 2, 4096));
    next.set(this.bytes());
    this.data = next;
  }
}

export class Basalt {
  /** Instantiates basalt.wasm from bytes, a Response, or a URL to fetch. */
  static async load(source) {
    let bytes = source;
    if (typeof source === "string" || source instanceof URL) bytes = await fetch(source);
    if (typeof Response !== "undefined" && bytes instanceof Response) bytes = await bytes.arrayBuffer();
    const db = new Basalt();
    const { instance } = await WebAssembly.instantiate(bytes, { wasi_snapshot_preview1: db.#wasi() });
    db.#x = instance.exports;
    return db;
  }

  #x;
  #fs = new Map([["", new Node("dir")]]);
  #fds = new Map();
  #nextFd = 4;
  #out = [];
  #err = [];

  /** Puts `data` (text or bytes) at `path`, making its folders. */
  writeFile(path, data) {
    const p = resolve("", path);
    const parts = p.split("/");
    for (let i = 1; i < parts.length; i++) {
      const d = parts.slice(0, i).join("/");
      if (!this.#fs.has(d)) this.#fs.set(d, new Node("dir"));
    }
    this.#fs.set(p, new Node("file", typeof data === "string" ? enc.encode(data) : new Uint8Array(data)));
  }

  /** The bytes at `path`, or undefined. */
  readFile(path) {
    const n = this.#fs.get(resolve("", path));
    return n && n.kind === "file" ? n.bytes().slice() : undefined;
  }

  /** Every file's path. */
  files() {
    return [...this.#fs].filter(([, n]) => n.kind === "file").map(([p]) => p);
  }

  /** Forgets `path`. */
  removeFile(path) {
    this.#fs.delete(resolve("", path));
  }

  /** Makes the folder `path` and the ones above it. */
  mkdir(path) {
    const parts = resolve("", path).split("/").filter(Boolean);
    for (let i = 1; i <= parts.length; i++) {
      const d = parts.slice(0, i).join("/");
      const n = this.#fs.get(d);
      if (n && n.kind !== "dir") throw new Error(`${d} is a file`);
      if (!n) this.#fs.set(d, new Node("dir"));
    }
  }

  /**
   * Runs a basalt script and returns its standard output: text for table, json,
   * csv and tsv, bytes for arrow. The connections, functions, PARAMs and LETs a
   * script declares stay for the calls after it, a table LET's rows held in memory,
   * until `reset`. `params` binds PARAMs for this call only, as `-p` does on the
   * command line. A failure throws an Error with basalt's message and its `line`
   * and `col` in the script as sent.
   */
  query(sql, { format = "csv", params, maxRows } = {}) {
    if (!FORMATS.includes(format)) throw new Error(`unknown format ${format}`);
    this.#request({ op: "run", script: sql, format, params, max_rows: maxRows });
    const out = this.#concat(this.#out);
    return format === "arrow" ? out : dec.decode(out);
  }

  /**
   * The plan `EXPLAIN` prints for the query `sql`, as text; with `analyze`, the
   * query is run and the report says what each step did. A statement's plan goes
   * to standard error, its data's place left to data, so that is what is read.
   */
  explain(sql, { params, analyze = false } = {}) {
    const out = this.query(`EXPLAIN ${analyze ? "ANALYZE " : ""}${sql}`, { format: "table", params });
    return out || dec.decode(this.#concat(this.#err));
  }

  /**
   * Every problem in `sql`, against the session, as `basalt check --format json`
   * lists them; nothing runs. `tables` names tables the script may read that the
   * session does not hold, or types them: `[{ name, columns: [{ name, type }] }]`.
   */
  check(sql, { tables } = {}) {
    return this.#request({ op: "check", script: sql, tables }).diagnostics;
  }

  /** What the name at offset `pos` of `sql` is: `{ start, end, kind, signature, type, doc }`, or null. */
  hover(sql, pos) {
    return this.#request({ op: "hover", script: sql, pos }).hover ?? null;
  }

  /** What Tab offers at offset `pos` of `sql`: `{ start, end, items: [{ text, kind }] }`. */
  complete(sql, pos) {
    return this.#request({ op: "complete", script: sql, pos }).complete;
  }

  /** Where the name at offset `pos` of `sql` is declared, or null for a built-in. */
  definition(sql, pos) {
    return this.#request({ op: "definition", script: sql, pos }).definition ?? null;
  }

  /** `sql` laid out, only its blanks changed. */
  format(sql) {
    return this.#request({ op: "format", script: sql }).formatted;
  }

  /** Every built-in function, keyword and type, as `basalt catalog --format json`. */
  catalog() {
    return this.#request({ op: "catalog" }).catalog;
  }

  /** Forgets every declaration and held table of the session. */
  reset() {
    this.#request({ op: "reset" });
  }

  /** Sends a kernel request, offsets in UTF-16 units as JavaScript counts them, and returns its status. */
  #request(req) {
    this.#out = [];
    this.#err = [];
    const src = enc.encode(JSON.stringify({ ...req, utf16: true }));
    const ptr = this.#x.alloc(src.length);
    new Uint8Array(this.#x.memory.buffer, ptr, src.length).set(src);
    const rc = this.#x.request(ptr, src.length);
    this.#x.free(ptr, src.length);
    if (rc !== 0) throw new Error("basalt ran out of memory");
    const st = JSON.parse(dec.decode(new Uint8Array(this.#x.memory.buffer, this.#x.status_ptr(), this.#x.status_len())));
    if (st.ok) return st;
    const e = st.error ?? { msg: "failed" };
    const logs = dec.decode(this.#concat(this.#err));
    const where = e.line ? `${e.line}:${e.col}: ` : "";
    const err = new Error(`${where}${e.msg}${logs ? `\n${logs}` : ""}`);
    Object.assign(err, { line: e.line, col: e.col, file: e.file, transient: e.transient });
    throw err;
  }

  #concat(chunks) {
    const all = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
    let at = 0;
    for (const c of chunks) {
      all.set(c, at);
      at += c.length;
    }
    return all;
  }

  /** The WASI preview 1 calls the engine imports, over the in-memory filesystem. */
  #wasi() {
    const mem = () => new DataView(this.#x.memory.buffer);
    const u8 = () => new Uint8Array(this.#x.memory.buffer);
    const str = (p, n) => dec.decode(u8().subarray(p, p + n));
    const dirOf = (fd) => (fd === 3 ? "" : this.#fds.get(fd)?.kind === "dir" ? this.#fds.get(fd).path : null);
    const iovs = (p, n) => {
      const v = mem();
      const out = [];
      for (let i = 0; i < n; i++) out.push([v.getUint32(p + i * 8, true), v.getUint32(p + i * 8 + 4, true)]);
      return out;
    };
    const filestat = (buf, node) => {
      const v = mem();
      for (let i = 0; i < 64; i += 8) v.setBigUint64(buf + i, 0n, true);
      v.setUint8(buf + 16, node.kind === "dir" ? FT.DIR : FT.FILE);
      v.setBigUint64(buf + 24, 1n, true);
      v.setBigUint64(buf + 32, BigInt(node.kind === "dir" ? 0 : node.size), true);
      for (const off of [40, 48, 56]) v.setBigUint64(buf + off, node.mtime, true);
      return E.SUCCESS;
    };
    const readAt = (f, list, pos) => {
      let total = 0;
      const src = f.node.bytes();
      for (const [p, n] of list) {
        const take = Math.max(0, Math.min(n, src.length - pos));
        u8().set(src.subarray(pos, pos + take), p);
        pos += take;
        total += take;
        if (take < n) break;
      }
      return total;
    };
    const writeAt = (f, list, pos) => {
      let total = 0;
      for (const [p, n] of list) {
        f.node.reserve(pos + n);
        f.node.data.set(u8().subarray(p, p + n), pos);
        pos += n;
        total += n;
        if (pos > f.node.size) f.node.size = pos;
      }
      f.node.mtime = BigInt(Date.now()) * 1000000n;
      return total;
    };
    return {
      environ_sizes_get: (count, size) => (mem().setUint32(count, 0, true), mem().setUint32(size, 0, true), E.SUCCESS),
      environ_get: () => E.SUCCESS,
      clock_time_get: (_id, _precision, out) => (mem().setBigUint64(out, BigInt(Date.now()) * 1000000n, true), E.SUCCESS),
      random_get: (p, n) => (crypto.getRandomValues(u8().subarray(p, p + n)), E.SUCCESS),
      poll_oneoff: (_in, _out, _n, nevents) => (mem().setUint32(nevents, 0, true), E.SUCCESS),
      fd_fdstat_get: (fd, buf) => {
        const v = mem();
        const kind = fd <= 2 ? FT.CHAR : dirOf(fd) !== null ? FT.DIR : this.#fds.has(fd) ? FT.FILE : null;
        if (kind === null) return E.BADF;
        v.setUint8(buf, kind);
        v.setUint16(buf + 2, 0, true);
        v.setBigUint64(buf + 8, 0xffffffffffffffffn, true);
        v.setBigUint64(buf + 16, 0xffffffffffffffffn, true);
        return E.SUCCESS;
      },
      path_open: (dirfd, _dirflags, p, n, oflags, _rb, _ri, fdflags, outFd) => {
        const base = dirOf(dirfd);
        if (base === null) return E.BADF;
        const path = resolve(base, str(p, n));
        let node = this.#fs.get(path);
        if (node && oflags & O.EXCL && oflags & O.CREAT) return E.EXIST;
        if (!node) {
          if (!(oflags & O.CREAT)) return E.NOENT;
          const parent = path.includes("/") ? path.slice(0, path.lastIndexOf("/")) : "";
          if (this.#fs.get(parent)?.kind !== "dir") return E.NOENT;
          node = new Node("file");
          this.#fs.set(path, node);
        }
        if (oflags & O.DIRECTORY && node.kind !== "dir") return E.NOTDIR;
        if (node.kind === "file" && oflags & O.TRUNC) node.size = 0;
        const fd = this.#nextFd++;
        this.#fds.set(fd, { node, path, kind: node.kind, pos: 0, append: (fdflags & 1) !== 0 });
        mem().setUint32(outFd, fd, true);
        return E.SUCCESS;
      },
      fd_close: (fd) => (this.#fds.delete(fd) ? E.SUCCESS : fd <= 3 ? E.SUCCESS : E.BADF),
      fd_read: (fd, p, n, outN) => {
        if (fd === 0) return mem().setUint32(outN, 0, true), E.SUCCESS;
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        const got = readAt(f, iovs(p, n), f.pos);
        f.pos += got;
        mem().setUint32(outN, got, true);
        return E.SUCCESS;
      },
      fd_pread: (fd, p, n, off, outN) => {
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        mem().setUint32(outN, readAt(f, iovs(p, n), Number(off)), true);
        return E.SUCCESS;
      },
      fd_write: (fd, p, n, outN) => {
        const list = iovs(p, n);
        if (fd === 1 || fd === 2) {
          let total = 0;
          for (const [q, len] of list) {
            (fd === 1 ? this.#out : this.#err).push(u8().slice(q, q + len));
            total += len;
          }
          mem().setUint32(outN, total, true);
          return E.SUCCESS;
        }
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        if (f.append) f.pos = f.node.size;
        const wrote = writeAt(f, list, f.pos);
        f.pos += wrote;
        mem().setUint32(outN, wrote, true);
        return E.SUCCESS;
      },
      fd_pwrite: (fd, p, n, off, outN) => {
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        mem().setUint32(outN, writeAt(f, iovs(p, n), Number(off)), true);
        return E.SUCCESS;
      },
      fd_seek: (fd, off, whence, out) => {
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        const base = whence === 0 ? 0 : whence === 1 ? f.pos : f.node.size;
        const at = base + Number(off);
        if (at < 0) return E.INVAL;
        f.pos = at;
        mem().setBigUint64(out, BigInt(at), true);
        return E.SUCCESS;
      },
      fd_filestat_get: (fd, buf) => {
        if (fd === 3) return filestat(buf, this.#fs.get(""));
        const f = this.#fds.get(fd);
        return f ? filestat(buf, f.node) : E.BADF;
      },
      fd_filestat_set_size: (fd, size) => {
        const f = this.#fds.get(fd);
        if (!f || f.kind !== "file") return E.BADF;
        f.node.reserve(Number(size));
        f.node.size = Number(size);
        return E.SUCCESS;
      },
      path_filestat_get: (dirfd, _flags, p, n, buf) => {
        const base = dirOf(dirfd);
        if (base === null) return E.BADF;
        const node = this.#fs.get(resolve(base, str(p, n)));
        return node ? filestat(buf, node) : E.NOENT;
      },
      fd_readdir: (fd, buf, len, cookie, outUsed) => {
        const dir = dirOf(fd);
        if (dir === null) return E.NOTDIR;
        const prefix = dir ? dir + "/" : "";
        const names = [...this.#fs.keys()].filter((k) => k !== dir && k.startsWith(prefix) && !k.slice(prefix.length).includes("/"));
        const v = mem();
        let used = 0;
        for (let i = Number(cookie); i < names.length; i++) {
          const name = enc.encode(names[i].slice(prefix.length));
          const rec = new Uint8Array(24 + name.length);
          const rv = new DataView(rec.buffer);
          rv.setBigUint64(0, BigInt(i + 1), true);
          rv.setBigUint64(8, BigInt(i + 1), true);
          rv.setUint32(16, name.length, true);
          rv.setUint8(20, this.#fs.get(names[i]).kind === "dir" ? FT.DIR : FT.FILE);
          rec.set(name, 24);
          const take = Math.min(rec.length, len - used);
          u8().set(rec.subarray(0, take), buf + used);
          used += take;
          if (used >= len) break;
        }
        v.setUint32(outUsed, used, true);
        return E.SUCCESS;
      },
      path_create_directory: (dirfd, p, n) => {
        const base = dirOf(dirfd);
        if (base === null) return E.BADF;
        const path = resolve(base, str(p, n));
        if (this.#fs.has(path)) return E.EXIST;
        const parent = path.includes("/") ? path.slice(0, path.lastIndexOf("/")) : "";
        if (this.#fs.get(parent)?.kind !== "dir") return E.NOENT;
        this.#fs.set(path, new Node("dir"));
        return E.SUCCESS;
      },
      path_remove_directory: (dirfd, p, n) => {
        const path = resolve(dirOf(dirfd) ?? "", str(p, n));
        const node = this.#fs.get(path);
        if (!node) return E.NOENT;
        if (node.kind !== "dir") return E.NOTDIR;
        if ([...this.#fs.keys()].some((k) => k.startsWith(path + "/"))) return E.NOTEMPTY;
        this.#fs.delete(path);
        return E.SUCCESS;
      },
      path_unlink_file: (dirfd, p, n) => {
        const path = resolve(dirOf(dirfd) ?? "", str(p, n));
        const node = this.#fs.get(path);
        if (!node) return E.NOENT;
        if (node.kind === "dir") return E.ISDIR;
        this.#fs.delete(path);
        return E.SUCCESS;
      },
      path_rename: (fromFd, p, n, toFd, q, m) => {
        const from = resolve(dirOf(fromFd) ?? "", str(p, n));
        const to = resolve(dirOf(toFd) ?? "", str(q, m));
        const node = this.#fs.get(from);
        if (!node) return E.NOENT;
        this.#fs.delete(from);
        this.#fs.set(to, node);
        return E.SUCCESS;
      },
      path_link: (fromFd, _flags, p, n, toFd, q, m) => {
        const node = this.#fs.get(resolve(dirOf(fromFd) ?? "", str(p, n)));
        if (!node) return E.NOENT;
        const to = resolve(dirOf(toFd) ?? "", str(q, m));
        if (this.#fs.has(to)) return E.EXIST;
        this.#fs.set(to, node);
        return E.SUCCESS;
      },
    };
  }
}
