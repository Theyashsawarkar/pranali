# pranali -- notes for AI agents (same as CLAUDE.md)

One std-only Rust binary: the stdio pipe every AI agent's MCP client runs
(`pranali <tool>`) to reach that tool's daemon over a Unix socket.

- docs/PROTOCOL.md is the contract with the daemons (narada, darshan,
  sutradhar, ekatva...). Change pranali's behaviour only together with it,
  and keep every daemon's side in mind.
- Layout: `src/main.rs` arguments, startup and fallback; `src/pipe.rs` the
  event loop and the reconnect state machine (one thread owns the state,
  two readers feed it); `src/json.rs` the JSON field scan; `src/path.rs` the
  socket path and its directory check.
- Standard library only, no new dependencies. Nothing may poll: idle means
  every thread blocked (0 wakeups, see the `measure` test).
- Tests use a fake daemon in `tests/pipe.rs`, in directories under
  `target/tmp` via `PRANALI_SOCKET`. Never touch `/run/user/*` or a real
  daemon from a test.
- `make check` must pass (fmt, clippy -D warnings, tests, the site). Every
  change gets a CHANGELOG.md entry; README or CHANGELOG changes need
  `python3 scripts/build-site.py`.
