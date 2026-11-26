# pranali protocol v1

pranali (प्रणाली, "channel, conduit") is one tiny stdio pipe that lets an AI
agent's MCP client reach a tool's long-running daemon. It replaces the four
per-tool pipes (narada-pipe, darshan's init() pipe, sutradhar-mcp, ekatva-rs
mcp) with one implementation, one hello and one reconnect state machine.

## Invocation

    pranali <tool> [--agent NAME] [--fallback CMD ARGS...]

- `<tool>`: `[a-z][a-z0-9-]{0,31}`. The agent config runs e.g.
  `command = "pranali", args = ["narada"]`.
- `--agent NAME`: the agent's label (sutradhar's `--name`, ekatva's
  `EKATVA_AGENT`). Default: `$PRANALI_AGENT`, else `agent`.
- `--fallback CMD...` (rest of argv): exec'd **only at startup** and only
  when the socket cannot be reached at all (no daemon, no socket unit).
  Without it, pranali prints one line on stderr
  (`pranali: <tool>: no daemon at <path> (systemctl --user start <tool>-mcp.socket)`)
  and exits 1.

## Socket path

1. `$PRANALI_SOCKET` if set (tests, and a daemon run with a non-default
   state directory, e.g. `DARSHAN_HOME`: point `PRANALI_SOCKET` at that
   daemon's socket in the agent's MCP config `env`).
2. `$XDG_RUNTIME_DIR/<tool>/mcp.sock` when `XDG_RUNTIME_DIR` is set.
3. Else `${XDG_STATE_HOME:-~/.local/state}/<tool>/run/mcp.sock`.

Before connecting, pranali `lstat`s the socket's directory and refuses
(stderr + exit 1) unless it is a directory owned by the current uid with no
group/other permissions. Never `/tmp`. Daemons create the directory 0700 and
the socket 0600 (or systemd does: `DirectoryMode=0700`, `SocketMode=0600`).
Paths over 107 bytes: refuse with a clear message.

## Hello (one JSON line each way, before MCP)

pranali → daemon:

    {"pranali":1,"tool":"narada","agent":"claude","pid":1234,"cwd":"/home/u/x",
     "env":{"TMUX":"...","TMUX_PANE":"%7","DISPLAY":":0","WAYLAND_DISPLAY":"wayland-1",
            "XAUTHORITY":"...","PATH":"..."}}

`env` holds only those six keys, each only when set. Daemons ignore fields
they don't use and must accept unknown fields.

daemon → pranali:

    {"pranali":1,"ok":true}
    {"pranali":1,"ok":false,"error":"human-readable reason"}

On `ok:false` pranali prints the error on stderr; at startup it exits 1 (or
runs `--fallback`), mid-session it treats it like a failed reconnect.
After the reply, the connection carries newline-delimited JSON-RPC exactly
as MCP's stdio transport (one message per line, UTF-8, no embedded newlines).

## Lifetimes (systemd owns them)

Each tool ships `<tool>-mcp.socket`:

    [Socket]
    ListenStream=%t/<tool>/mcp.sock
    SocketMode=0600
    DirectoryMode=0700
    Service=<tool>.service      # the daemon's existing unit

    [Install]
    WantedBy=sockets.target

The daemon takes the listener from systemd (`LISTEN_FDS`/`LISTEN_PID`,
fd 3, check `LISTEN_FDNAMES` if more than one) and binds the path itself
only when not socket-activated (dev runs, tests). Because the socket
outlives daemon restarts, connections queue in the backlog during a
restart instead of failing. Daemons must not unlink a socket they did not
bind themselves. A daemon binding the path itself (not activated) may
remove a leftover socket file there only if connecting to it is refused
(a dead daemon's): never a live one, never one systemd passed.

On SIGTERM a daemon stops accepting, lets in-flight MCP calls finish for up
to 20 s, then exits; its unit sets `TimeoutStopSec=30`. During that drain
it may refuse NEW calls with JSON-RPC error code `-32002` and a message
saying the call was not run (`"<tool> is restarting; this call was not
run, retry it"`). These are real answers, not in-flight losses: pranali
passes them through unchanged, and retrying them is safe.

## pranali's state machine

- Copies stdin → socket and socket → stdout line by line, tracking request
  ids it forwarded (number and string ids are distinct; a string id is
  compared by its decoded value, so `"a<b"` and `"a\u003cb"` are the same
  id; `null`/absent = a notification; batch arrays are forwarded and not
  tracked).
- Remembers the agent's raw `initialize` request line and its
  `notifications/initialized` line.
- **Socket closes while stdin is open:** every forwarded, unanswered request
  gets, on stdout:

      {"jsonrpc":"2.0","id":<same>,"error":{"code":-32001,
       "message":"<tool> restarted while this call was running: it may or may not have happened. Check (e.g. its log or the sent items) before retrying."}}

  Then reconnect: backoff 100 ms doubling to 2 s; a round lasts 60 s.
  After connecting: hello, then replay `initialize` with id
  `"pranali-reinit-N"`, **wait for its response** (swallow it), replay
  `initialized`, then send queued messages in order. The first redial after
  a session is lost waits the current delay; a new round started by the
  agent's request dials at once. The backoff resets only after a
  reconnected session has stayed up for 10 s, so neither a daemon that
  accepts and closes nor one that completes hello + reinit and then dies
  can make it spin (the delay keeps growing to 2 s).
- While reconnecting, requests and notifications from stdin queue (max 64;
  beyond that requests are refused at once, see below). Responses the agent
  sends to server→client requests of the dead session are dropped, not
  queued, even after a new session is up.
- A whole round without success: queued requests are refused; the next
  request from stdin starts a new round. pranali exits only on stdin EOF.
- **Requests never written to any daemon** (queued when a round fails,
  past the 64 limit, or queued at stdin EOF while reconnecting) did not
  run, so they get a different error, safe to retry:

      {"jsonrpc":"2.0","id":<same>,"error":{"code":-32002,
       "message":"<tool> is unavailable; this call was not run, retry it"}}

  `-32001` is only for requests actually forwarded to a daemon that then
  went away.
- **stdin EOF:** half-close the socket's write side, keep copying the
  daemon's remaining answers for up to 5 s (or until it closes), then exit 0.
  At stdin EOF while reconnecting, queued requests get `-32002` and pranali
  exits 0.
  (Daemons keep answering owed calls for up to 10 s after the half-close;
  pranali's own wait stays 5 s.)
- SIGPIPE on stdout: exit quietly. No threads busy-waiting: 0 wakeups when
  idle.

### Startup details

- The first hello answer may take up to 30 s (a socket-activated daemon may
  still be starting); mid-session the wait is bounded by the round.
- A missing socket directory counts as "no daemon".
- A refused directory (wrong owner, mode, not a directory) or a path over
  107 bytes: pranali prints the reason on stderr, then runs `--fallback` if
  given (the in-process server never touches the socket), else exits 1.
- `PRANALI_ROUND_MS` and `PRANALI_DRAIN_MS` shorten the 60 s round and the
  5 s drain; they exist for tests only.

## Daemon side checklist

- Listen (activated or self-bound) at the path above; one independent MCP
  session per connection; read the hello line first (timeout 5 s), reply,
  then run MCP on the rest of the stream.
- Use `agent` and `env` from the hello for anything that used to come from
  the per-session process: approval popups (TMUX_PANE, DISPLAY...),
  relative paths (cwd), PATH for commands run for that agent.
- Agent names: for action logs, prefer the MCP client's own `clientInfo.name`
  from `initialize`, falling back to the hello's `agent`. `agent` (from
  `--agent`) is what a tool uses when the client name is generic, and for
  per-tool session labels (sutradhar's `--name`).
- Allow half-open connections so answers written after the client's
  half-close still arrive: keep answering owed calls for up to 10 s.
- Drain on SIGTERM as above.
- `<tool> mcp` keeps working for agents that run it directly: it execs
  `pranali <tool> --fallback <tool> mcp --in-process` when pranali is on
  PATH, else serves in process.
