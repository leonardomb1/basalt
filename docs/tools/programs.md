# Calling basalt from a program

basalt is a program, not a library: there is no driver to install, and any language
that can start a process can use it. There are two ways:

| | how | a call costs |
|---|---|---|
| [A process per query](#a-process-per-query) | `basalt run`, read stdout | 1 to 3 ms, and the query |
| [A session](#a-session) | `basalt kernel`, kept open, one request per query | 0.2 ms, and the query |

Start with the first. It is the shorter code, each query is on its own, and for a job
that runs now and then the milliseconds do not matter. A session pays when a program asks
many small questions, or when later queries use what earlier ones declared.

The examples read this file, `cities.csv`:

```text
id,city
1,Campinas
2,Santos
3,Jundiai
```

## A process per query

Each `query` below returns the rows, and throws with what basalt said when the query
fails.

### Python

<!-- file: once.py -->
```python
import json
import subprocess


def query(sql, **params):
    args = ["basalt", "run", "--quiet", "--format", "json", "-c", sql]
    for name, value in params.items():
        args += ["-p", f"{name}={value}"]
    run = subprocess.run(args, capture_output=True)
    if run.returncode != 0:
        raise RuntimeError(f"exit {run.returncode}: {run.stderr.decode().strip()}")
    return [json.loads(line) for line in run.stdout.splitlines()]


for row in query("PARAM min INT; SELECT id, city FROM 'cities.csv' WHERE id >= $min;", min=2):
    print(row["id"], row["city"])
```

### JavaScript

<!-- file: once.mjs -->
```js
import { execFile } from "node:child_process";
import { promisify } from "node:util";

async function query(sql, params = {}) {
  const args = ["run", "--quiet", "--format", "json", "-c", sql];
  for (const [name, value] of Object.entries(params)) args.push("-p", `${name}=${value}`);
  const { stdout } = await promisify(execFile)("basalt", args, { maxBuffer: 2 ** 30 });
  return stdout.split("\n").filter(Boolean).map((line) => JSON.parse(line));
}

const sql = "PARAM min INT; SELECT id, city FROM 'cities.csv' WHERE id >= $min;";
for (const row of await query(sql, { min: 2 })) console.log(row.id, row.city);
```

`execFile` rejects by itself when the exit code is not `0`, with the code in
`error.code` and the message in `error.stderr`. Without `maxBuffer` it stops at 1 MB.

### Java

<!-- file: Once.java -->
```java
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.FutureTask;

import static java.nio.charset.StandardCharsets.UTF_8;

class Once {
    static String query(String sql, String... params) throws Exception {
        var args = new ArrayList<>(List.of("basalt", "run", "--quiet", "--format", "csv", "-c", sql));
        for (var param : params) args.addAll(List.of("-p", param));
        var run = new ProcessBuilder(args).start();
        var errors = new FutureTask<>(() -> new String(run.getErrorStream().readAllBytes(), UTF_8));
        new Thread(errors).start();
        var rows = new String(run.getInputStream().readAllBytes(), UTF_8);
        if (run.waitFor() != 0) throw new IOException("exit " + run.exitValue() + ": " + errors.get().strip());
        return rows;
    }

    public static void main(String[] args) throws Exception {
        System.out.print(query("PARAM min INT; SELECT id, city FROM 'cities.csv' WHERE id >= $min;", "min=2"));
    }
}
```

### C#

<!-- file: Once.cs -->
```csharp
using System.Diagnostics;

static async Task<string> Query(string sql, params string[] values)
{
    var start = new ProcessStartInfo("basalt", ["run", "--quiet", "--format", "csv", "-c", sql])
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true,
    };
    foreach (var value in values)
    {
        start.ArgumentList.Add("-p");
        start.ArgumentList.Add(value);
    }
    using var run = Process.Start(start)!;
    var errors = run.StandardError.ReadToEndAsync();
    var rows = await run.StandardOutput.ReadToEndAsync();
    await run.WaitForExitAsync();
    if (run.ExitCode != 0) throw new Exception($"exit {run.ExitCode}: {(await errors).Trim()}");
    return rows;
}

Console.Write(await Query("PARAM min INT; SELECT id, city FROM 'cities.csv' WHERE id >= $min;", "min=2"));
```

### What to keep in any language

- **Pass arguments as a list**, as all four do, never as one string for a shell to
  split.
- **Pass values with `-p`**, declared by a `PARAM` in the script. A value glued into the
  SQL text lets its sender write SQL.
- **Read stdout and stderr at the same time.** A process that fills the one nobody reads
  waits for ever.
- **Look at the exit code.** `75` means the network or a server failed and the same call
  may work later; `1` means it will fail again ([Exit codes](cli.md#exit-codes)). With
  `--log-format json` the error on stderr is a JSON object, with the line and column it
  points at ([Errors](cli.md#errors-and-editors)).
- **Killing the process is a safe way to cancel.** It ends with `130` on SIGINT or
  SIGTERM, and a local file it was writing keeps its old content.
- **Send a long script on stdin**, with `-` in place of `-c` and its text. Linux takes at
  most 128 KB in one argument.

## Which format to ask for

| `--format` | for | types |
|---|---|---|
| `json` | Python, JavaScript, most services | numbers, text and null; a decimal, a date and a time come as text, so nothing is rounded |
| `csv` | the simplest reader, or passing it on | all text, a null is an empty field |
| `arrow` | data frames, large results | every column keeps its type |

`json` is one object per line, not an array. JavaScript's `JSON.parse` rounds an integer
past 2^53, so select such a column as `CAST(id AS TEXT)`. Arrow goes straight into pandas, Polars or
Arrow's own libraries, as `polars.read_ipc_stream(run.stdout)`. A script that loads and
selects nothing answers `json` with one object that counts what it read and wrote
([Output formats](cli.md#output-formats)).

## A session

`basalt kernel` reads requests on stdin, a JSON object per line, and answers on stdout
with frames: a JSON line each, and after one of type `data`, that many raw bytes of
rows. A `status` frame ends each answer.

```text
→ {"op":"run","id":"1","script":"SELECT …;","params":{"min":2}}
← {"type":"data","id":"1","len":51}
← <51 bytes>
← {"type":"result","id":"1","rows":2, …}
← {"type":"status","id":"1","ok":true, …}
```

So a client reads a line, reads `len` bytes when it is a `data` frame, and stops at
`status`. It skips the types it does not know. [Kernel protocol](kernel.md) has the rest:
time and size limits, cancelling, completion, and the sandbox for SQL from strangers.

A session keeps the connections, functions, `PARAM`s and `LET`s its scripts declare, and
its database logins, so the second query of a connection starts at once.

### Python

<!-- file: session.py -->
```python
import json
import subprocess


class Session:
    def __init__(self):
        self.proc = subprocess.Popen(
            ["basalt", "kernel", "--format", "json"], stdin=subprocess.PIPE, stdout=subprocess.PIPE
        )

    def query(self, sql, **params):
        request = {"op": "run", "id": "1", "script": sql, "params": params}
        self.proc.stdin.write(json.dumps(request).encode() + b"\n")
        self.proc.stdin.flush()
        rows = b""
        while True:
            frame = json.loads(self.proc.stdout.readline())
            if frame["type"] == "data":
                rows += self.proc.stdout.read(frame["len"])
            elif frame["type"] == "status":
                if not frame["ok"]:
                    raise RuntimeError(frame["error"]["msg"])
                return [json.loads(line) for line in rows.splitlines()]

    def close(self):
        self.proc.stdin.close()
        self.proc.wait()


session = Session()
session.query("LET cities = TABLE (SELECT * FROM 'cities.csv');")
for row in session.query("PARAM min INT; SELECT id, city FROM cities WHERE id >= $min;", min=2):
    print(row["id"], row["city"])
session.close()
```

The first script reads the file into a table that the session holds, and later ones
query it from memory.

### JavaScript

<!-- file: session.mjs -->
```js
import { spawn } from "node:child_process";

async function* frames(stdout) {
  let buffer = Buffer.alloc(0);
  let frame = null;
  for await (const chunk of stdout) {
    buffer = Buffer.concat([buffer, chunk]);
    while (true) {
      if (!frame) {
        const end = buffer.indexOf("\n");
        if (end < 0) break;
        frame = JSON.parse(buffer.subarray(0, end).toString());
        buffer = buffer.subarray(end + 1);
      }
      const length = frame.type === "data" ? frame.len : 0;
      if (buffer.length < length) break;
      yield { ...frame, bytes: buffer.subarray(0, length) };
      buffer = buffer.subarray(length);
      frame = null;
    }
  }
}

class Session {
  constructor() {
    this.proc = spawn("basalt", ["kernel", "--format", "json"], { stdio: ["pipe", "pipe", "inherit"] });
    this.frames = frames(this.proc.stdout);
  }

  async query(sql, params = {}) {
    this.proc.stdin.write(JSON.stringify({ op: "run", id: "1", script: sql, params }) + "\n");
    const rows = [];
    while (true) {
      const { value: frame, done } = await this.frames.next();
      if (done) throw new Error("basalt ended");
      if (frame.type === "data") rows.push(frame.bytes);
      if (frame.type !== "status") continue;
      if (!frame.ok) throw new Error(frame.error.msg);
      return Buffer.concat(rows).toString().split("\n").filter(Boolean).map((line) => JSON.parse(line));
    }
  }

  close() {
    this.proc.stdin.end();
  }
}

const session = new Session();
await session.query("LET cities = TABLE (SELECT * FROM 'cities.csv');");
const sql = "PARAM min INT; SELECT id, city FROM cities WHERE id >= $min;";
for (const row of await session.query(sql, { min: 2 })) console.log(row.id, row.city);
session.close();
```

`await` each `query` before the next: two at once would take each other's frames.

### Java

With [Jackson](https://github.com/FasterXML/jackson) for the JSON:

<!-- file: Session.java -->
```java
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;

class Session implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Process proc;
    private final InputStream out;

    Session() throws IOException {
        proc = new ProcessBuilder("basalt", "kernel", "--format", "csv")
            .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        out = new BufferedInputStream(proc.getInputStream());
    }

    String query(String sql, Map<String, ?> params) throws IOException {
        var request = Map.of("op", "run", "id", "1", "script", sql, "params", params);
        var in = proc.getOutputStream();
        in.write(JSON.writeValueAsBytes(request));
        in.write('\n');
        in.flush();
        var rows = new ByteArrayOutputStream();
        while (true) {
            var frame = JSON.readTree(line());
            switch (frame.get("type").asText()) {
                case "data" -> rows.write(out.readNBytes(frame.get("len").asInt()));
                case "status" -> {
                    if (!frame.get("ok").asBoolean()) throw new IOException(frame.at("/error/msg").asText());
                    return rows.toString(UTF_8);
                }
                default -> { }
            }
        }
    }

    private byte[] line() throws IOException {
        var line = new ByteArrayOutputStream();
        for (int b; (b = out.read()) != '\n'; line.write(b)) {
            if (b < 0) throw new EOFException("basalt ended");
        }
        return line.toByteArray();
    }

    public void close() throws IOException {
        proc.getOutputStream().close();
    }

    public static void main(String[] args) throws Exception {
        try (var session = new Session()) {
            session.query("LET cities = TABLE (SELECT * FROM 'cities.csv');", Map.of());
            System.out.print(session.query(
                "PARAM min INT; SELECT id, city FROM cities WHERE id >= $min;", Map.of("min", 2)));
        }
    }
}
```

### C#

<!-- file: Session.cs -->
```csharp
using System.Diagnostics;
using System.Text;
using System.Text.Json;

using var session = new Session();
session.Query("LET cities = TABLE (SELECT * FROM 'cities.csv');");
Console.Write(session.Query("PARAM min INT; SELECT id, city FROM cities WHERE id >= $min;", new { min = 2 }));

sealed class Session : IDisposable
{
    private readonly Process proc;
    private readonly Stream output;

    public Session()
    {
        proc = Process.Start(new ProcessStartInfo("basalt", ["kernel", "--format", "csv"])
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
        })!;
        output = new BufferedStream(proc.StandardOutput.BaseStream);
    }

    public string Query(string sql, object? values = null)
    {
        var request = new { op = "run", id = "1", script = sql, @params = values ?? new { } };
        proc.StandardInput.Write(JsonSerializer.Serialize(request) + "\n");
        proc.StandardInput.Flush();
        var rows = new MemoryStream();
        while (true)
        {
            using var json = JsonDocument.Parse(Line());
            var frame = json.RootElement;
            switch (frame.GetProperty("type").GetString())
            {
                case "data":
                    var bytes = new byte[frame.GetProperty("len").GetInt32()];
                    output.ReadExactly(bytes);
                    rows.Write(bytes);
                    break;
                case "status":
                    if (!frame.GetProperty("ok").GetBoolean())
                        throw new Exception(frame.GetProperty("error").GetProperty("msg").GetString());
                    return Encoding.UTF8.GetString(rows.ToArray());
            }
        }
    }

    private byte[] Line()
    {
        var line = new List<byte>();
        for (int b; (b = output.ReadByte()) != '\n'; line.Add((byte)b))
            if (b < 0) throw new EndOfStreamException("basalt ended");
        return line.ToArray();
    }

    public void Dispose()
    {
        proc.StandardInput.Close();
        proc.WaitForExit();
        proc.Dispose();
    }
}
```

## Queries at the same time

A session runs one query at a time, and that query uses every core when it is large.
For queries at the same time, open more sessions and give each fewer threads with `-j`.
An idle session takes about 2.4 MB, and starts in a millisecond.

Measured on 8 cores (16 hardware threads), a query that groups a 6-million-row Parquet file:

| sessions | queries a second | each takes |
|---|---|---|
| 1, every core | 50 | 20 ms |
| 4, `-j 2` | 66 | 60 ms |
| 8, `-j 1` | 67 | 119 ms |

More sessions answer a few more queries in all, and each one later. Small queries gain far
more, as they leave most cores idle: 4,100 a second from one session, and 20,400 from eight.

Each session has its own operator memory, 2 GB unless `--op-memory` says otherwise, so eight
of them may take eight times that.

## Without a process

JavaScript can also run basalt inside itself, in the browser, Node, Deno or Bun, as a
[WebAssembly module](wasm.md). It starts no process, and reads the files it is given rather
than databases.
