# Changelog

Newest first. Releases are tags (`vX.Y.Z`) with `version` in Cargo.toml bumped to match.

## Unreleased

- Tests keep their sockets in the system temp dir, so a deep checkout no longer makes a socket path too long for the path rules' test; CI (GitHub Actions) runs fmt, clippy, the tests, the build and the website check.
- Website: pranali joins the family list in the footer; the site builder passes ruff.
- The website's `docs/CNAME` ends with a newline again, as `scripts/build-site.py` writes it (it was re-set on GitHub to fix the HTTPS certificate, without one, and `make check` failed on it).

## v0.1.0 -- 2026-11-26

- **First release**: one tiny stdio pipe (`pranali <tool>`) from any AI agent's MCP client to a tool's long-running daemon, replacing narada's, darshan's, sutradhar's and ekatva's own pipes. Implements docs/PROTOCOL.md v1: the hello both ways (agent, pid, cwd and the agent's terminal and display), the socket path rules (`$PRANALI_SOCKET`, `$XDG_RUNTIME_DIR/<tool>/mcp.sock`, a state-dir fallback) with a refusal of any directory that isn't yours alone, `--fallback` at startup only.
- Outlives daemon restarts: calls the daemon had get error `-32001` ("may or may not have happened"), pranali reconnects (100 ms doubling to 2 s, 60 s rounds), replays the agent's `initialize` and waits for its answer before sending what queued up. Calls that only queued and never reached a daemon get `-32002` ("not run, retry it") instead. The backoff resets only after a reconnected session stays up for 10 s, so neither a daemon that accepts and closes nor one that crashes right after the handshake can make it spin; answers to a dead session's requests are dropped.
- At stdin EOF it half-closes and still delivers answers for up to 5 s. Standard library only, ~400 KB, about 170 KB of memory of its own and no wakeups while idle.
- A logo and a shloka (Bhagavad Gītā 2.70), the README, the website.
