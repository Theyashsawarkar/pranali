//! pranali (प्रणाली, "channel, conduit"): one tiny stdio pipe from any AI
//! agent's MCP client to a tool's long-running daemon. The contract is
//! docs/PROTOCOL.md; this file is the startup half of it (arguments, the
//! socket, the first hello, the fallback), src/pipe.rs the rest.

use std::ffi::OsString;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{self, Command};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

mod json;
mod path;
mod pipe;

use pipe::{Config, Ev};

const VERSION: &str = env!("CARGO_PKG_VERSION");
/// How long the first hello answer may take (a socket-activated daemon may be starting).
const FIRST_HELLO: Duration = Duration::from_secs(30);

const USAGE: &str = "\
usage: pranali <tool> [--agent NAME] [--fallback CMD ARGS...]

Joins an AI agent's MCP stdio to <tool>'s daemon at
$XDG_RUNTIME_DIR/<tool>/mcp.sock ($PRANALI_SOCKET overrides), and outlives
the daemon's restarts. Protocol: docs/PROTOCOL.md.

  --agent NAME        the agent's name (default $PRANALI_AGENT, else \"agent\")
  --fallback CMD ...  run this instead when no daemon can be reached at startup
  -h, --help          this text
  -V, --version       pranali's version
";

#[derive(Debug, PartialEq)]
enum Args {
    Run {
        tool: String,
        agent: Option<String>,
        fallback: Vec<OsString>,
    },
    Help,
    Version,
}

fn valid_tool(t: &str) -> bool {
    let b = t.as_bytes();
    !b.is_empty()
        && b.len() <= 32
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

fn parse_args(args: Vec<OsString>) -> Result<Args, String> {
    let mut tool = None;
    let mut agent = None;
    let mut it = args.into_iter();
    while let Some(a) = it.next() {
        let s = a.to_string_lossy().into_owned();
        match s.as_str() {
            "-h" | "--help" => return Ok(Args::Help),
            "-V" | "--version" => return Ok(Args::Version),
            "--agent" => agent = Some(it.next().ok_or("--agent needs a name")?.to_string_lossy().into_owned()),
            "--fallback" => {
                let fallback: Vec<OsString> = it.collect();
                if fallback.is_empty() {
                    return Err("--fallback needs a command".into());
                }
                let tool = tool.ok_or("no tool named")?;
                return Ok(Args::Run { tool, agent, fallback });
            }
            _ if s.starts_with("--agent=") => agent = Some(s["--agent=".len()..].to_string()),
            _ if s.starts_with('-') => return Err(format!("unknown option {s}")),
            _ if tool.is_some() => return Err(format!("one tool only (got {s} too)")),
            _ if !valid_tool(&s) => return Err(format!("{s:?} is not a tool name ([a-z][a-z0-9-]{{0,31}})")),
            _ => tool = Some(s),
        }
    }
    let tool = tool.ok_or("no tool named")?;
    Ok(Args::Run {
        tool,
        agent,
        fallback: Vec::new(),
    })
}

fn ms_var(key: &str, default: u64) -> Duration {
    Duration::from_millis(std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default))
}

fn main() {
    let args = match parse_args(std::env::args_os().skip(1).collect()) {
        Ok(a) => a,
        Err(e) => {
            eprint!("pranali: {e}\n{USAGE}");
            process::exit(2);
        }
    };
    let (tool, agent, fallback) = match args {
        Args::Help => {
            print!("{USAGE}");
            return;
        }
        Args::Version => {
            println!("pranali {VERSION}");
            return;
        }
        Args::Run { tool, agent, fallback } => (tool, agent, fallback),
    };
    let get = |k: &str| std::env::var(k).ok();
    let agent = agent
        .filter(|a| !a.is_empty())
        .or_else(|| get("PRANALI_AGENT").filter(|a| !a.is_empty()))
        .unwrap_or_else(|| "agent".into());
    let cfg = Config {
        sock: path::socket(&tool, &get),
        uid: path::uid(),
        // Both only shortened by the tests.
        round: ms_var("PRANALI_ROUND_MS", 60_000),
        drain: ms_var("PRANALI_DRAIN_MS", 5_000),
        tool,
        agent,
    };

    // At startup only, anything short of a session becomes the fallback (or exit 1).
    // Nothing has read stdin yet, so the fallback gets the agent's stream whole.
    let give_up = |why: Option<String>| -> ! {
        let no_daemon = format!(
            "no daemon at {} (systemctl --user start {}-mcp.socket)",
            cfg.sock.display(),
            cfg.tool
        );
        match (why, fallback.split_first()) {
            (Some(why), _) => eprintln!("pranali: {}: {why}", cfg.tool),
            (None, None) => eprintln!("pranali: {}: {no_daemon}", cfg.tool),
            (None, Some(_)) => {}
        }
        if let Some((cmd, rest)) = fallback.split_first() {
            let err = Command::new(cmd).args(rest).exec();
            eprintln!("pranali: {}: cannot run {}: {err}", cfg.tool, cmd.to_string_lossy());
        }
        process::exit(1);
    };

    match path::check(&cfg.sock, cfg.uid) {
        Ok(()) => {}
        Err(path::Refusal::Missing) => give_up(None),
        Err(path::Refusal::TooLong(n)) => give_up(Some(format!(
            "socket path {} is {n} bytes; a Unix socket path can have at most {}",
            cfg.sock.display(),
            path::MAX_PATH
        ))),
        Err(path::Refusal::Unsafe(why)) => give_up(Some(format!("refusing to connect: {why}"))),
    }
    let Ok(conn) = UnixStream::connect(&cfg.sock) else {
        give_up(None)
    };
    use std::io::Write;
    let _ = conn.set_write_timeout(Some(Duration::from_secs(5)));
    if (&conn).write_all(pipe::my_hello(&cfg).as_bytes()).is_err() {
        give_up(Some("the daemon closed the connection during the hello".into()));
    }
    let _ = conn.set_write_timeout(None);
    let (tx, rx) = mpsc::channel();
    let Ok(reader) = conn.try_clone() else {
        give_up(Some("cannot read the socket".into()))
    };
    pipe::spawn_reader(reader, 0, tx.clone());
    match rx.recv_timeout(FIRST_HELLO) {
        Ok(Ev::Sock(_, line)) => {
            if let Err(why) = pipe::hello_reply(&line) {
                give_up(Some(why));
            }
        }
        Ok(_) | Err(RecvTimeoutError::Disconnected) => give_up(Some(
            "the daemon closed the connection before answering the hello".into(),
        )),
        Err(RecvTimeoutError::Timeout) => give_up(Some(format!(
            "the daemon didn't answer the hello in {} s",
            FIRST_HELLO.as_secs()
        ))),
    }
    pipe::Pipe::new(cfg, tx, conn).run(rx);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    #[test]
    fn arguments() {
        assert_eq!(
            parse_args(a(&["narada"])),
            Ok(Args::Run {
                tool: "narada".into(),
                agent: None,
                fallback: vec![]
            })
        );
        assert_eq!(
            parse_args(a(&[
                "narada",
                "--agent",
                "codex",
                "--fallback",
                "narada",
                "mcp",
                "--agent",
                "x"
            ])),
            Ok(Args::Run {
                tool: "narada".into(),
                agent: Some("codex".into()),
                fallback: a(&["narada", "mcp", "--agent", "x"])
            })
        );
        assert_eq!(
            parse_args(a(&["--agent=w1", "ekatva-rs"])),
            Ok(Args::Run {
                tool: "ekatva-rs".into(),
                agent: Some("w1".into()),
                fallback: vec![]
            })
        );
        assert_eq!(parse_args(a(&["x", "--help"])), Ok(Args::Help));
        for bad in [
            &[][..],
            &["Narada"],
            &["1x"],
            &["a_b"],
            &["n", "m"],
            &["n", "--agent"],
            &["n", "--fallback"],
            &["--fallback", "x"],
            &["n", "--bogus"],
        ] {
            assert!(parse_args(a(bad)).is_err(), "{bad:?}");
        }
        assert!(valid_tool(&"a".repeat(32)) && !valid_tool(&"a".repeat(33)));
    }
}
