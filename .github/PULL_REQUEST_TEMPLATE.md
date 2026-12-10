## What and why

<!-- The change, and the problem it solves or the issue it closes (Closes #123). -->

## Checklist

- [ ] Commit subjects are `type(area): what changed` ([CONTRIBUTING.md](../CONTRIBUTING.md)), `!` before the colon if it breaks something
- [ ] `zig build test` passes, and a test covers the change
- [ ] `zig fmt --check src tests tools build.zig` is clean
- [ ] The docs in `docs/` say what changed for a user, if anything did
- [ ] A connector change ran its suite in `tests/integration/run.sh`
