# Contributing

## Build and test

basalt is built with [Zig 0.15.2](https://ziglang.org/download/):

```console
zig build -Doptimize=ReleaseFast        # zig-out/bin/basalt
zig build test                          # unit, end-to-end and documentation tests
zig build coverage                      # line coverage of src/ (needs kcov)
zig build fuzz -Doptimize=ReleaseSafe   # every fuzz harness, 200000 mutations or 60 s each
zig build wasm && node tests/wasm/smoke.mjs   # basalt.wasm and its smoke test
zig fmt --check src tests tools build.zig
```

`tests/integration/run.sh` runs the connectors against real services in Docker.
The documentation is an [mdBook](https://rust-lang.github.io/mdBook/) in
[`docs/`](docs/); `zig build test-docs` checks every SQL example in it and in
the README.

`tools/demo/record.sh` records the terminal demos of the README and the
documentation again, from a release binary, and `tools/demo/playground.sh` the
playground's, from the latest release's `basalt.wasm`.

## Commit subjects

One line, `type(area): what changed`, lowercase, no body:

```
feat(lang): GROUP BY ALL groups by every SELECT item that is no aggregate
fix(feed): a change feed read under a CTE moves its replication slot
perf(eval): an IN list over an expression evaluates it once a batch
feat(lake)!: a Delta write needs reader protocol 3
```

The area is the part of basalt the change is about (`lang`, `eval`, `parquet`,
`azure`, `cli`, ...). The type decides where the change shows in the release
notes:

| type | release notes |
|---|---|
| `feat` | Features |
| `fix` | Fixes |
| `perf` | Performance |
| `!` before the colon, any type | Breaking, listed first |
| `docs`, `refactor`, `test`, `ci`, `build`, `style`, `chore` | left out |

A type is judged by someone running the last release: repairing something that
was never released (a build broken earlier in the same cycle) is `build` or
`refactor`, not `fix`. `tools/release_notes.py` writes the notes from the
subjects since the previous tag.

## Versions

basalt is `0.y.z`: nothing it offers is promised stable yet, so the minor number
does the work a major one does later.

- **Patch** (`0.14.36` → `0.14.37`): fixes, performance, and small features that
  only add (a function, an option, a clause), documentation.
- **Minor** (`0.14` → `0.15`): a large feature (a connector, a file format, a
  language construct big enough for its own chapter), **or** any breaking change
  (a commit with `!`), **or** a changed default that changes a result.
- **Major** (`1.0`): when the interface is declared stable, or after a rewrite of
  that size. From then on only a breaking change raises it.

The interface `1.0` will freeze: the SQL language and scripts, the CLI's flags and
output, the files basalt writes, the state it keeps between runs (change-feed
marks, stats), and the wasm API (`basalt.mjs`). Error messages are text, not
contract.

A release is a version bump in `build.zig.zon` (`chore: bump to vX.Y.Z`) and a
tag of the same name; the tag builds and publishes the release.
