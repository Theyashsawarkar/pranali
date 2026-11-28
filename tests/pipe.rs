//! pranali against a fake daemon: the hello, sessions, restarts, rounds,
//! drains and fallbacks of docs/PROTOCOL.md. Every test works in its own
//! directory under the system temp dir, through PRANALI_SOCKET.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_pranali");

fn restarted(id: &str, tool: &str) -> String {
    format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{{\"code\":-32001,\"message\":\"{tool} restarted while this call \
         was running: it may or may not have happened. Check (e.g. its log or the sent items) before retrying.\"}}}}"
    )
}

fn not_run(id: &str, tool: &str) -> String {
    format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{{\"code\":-32002,\"message\":\"{tool} is unavailable; \
         this call was not run, retry it\"}}}}"
    )
}

/// A fresh 0700 directory for one test.
fn dir(name: &str) -> PathBuf {
    // The system temp dir, not the checkout: a deep checkout made socket
    // paths longer than a unix socket allows (108 bytes).
    let d = std::env::temp_dir().join(format!("pranali-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    fs::set_permissions(&d, fs::Permissions::from_mode(0o700)).unwrap();
    d
}

// ===================================================================== the fake daemon

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Ok,
    /// Answers the hello with ok:false.
    Refuse,
    /// Accepts and closes at once.
    AcceptClose,
    /// Answers `initialize` after this many ms.
    SlowInit(u64),
    /// Completes the handshake (hello, `initialize`, `initialized`), then dies: a crash loop.
    InitThenClose,
}

#[derive(Clone, Debug)]
struct Rec {
    #[allow(dead_code)]
    conn: usize,
    at: Instant,
    /// "<- " for what it read, "-> " for what it wrote.
    line: String,
}

struct Daemon {
    path: PathBuf,
    accepts: Arc<AtomicUsize>,
    log: Arc<Mutex<Vec<Rec>>>,
    conns: Arc<Mutex<Vec<UnixStream>>>,
    stop: Arc<AtomicBool>,
    accept: Option<JoinHandle<()>>,
}

fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let k = format!("\"{key}\":");
    let i = line.find(&k)? + k.len();
    let rest = &line[i..];
    if let Some(r) = rest.strip_prefix('"') {
        let end = r.find('"')?;
        return Some(&rest[..end + 2]);
    }
    let end = rest.find([',', '}']).unwrap_or(rest.len());
    Some(&rest[..end])
}

fn write_line(s: &UnixStream, log: &Mutex<Vec<Rec>>, conn: usize, line: &str) {
    log.lock().unwrap().push(Rec {
        conn,
        at: Instant::now(),
        line: format!("-> {line}"),
    });
    let _ = (&*s).write_all(format!("{line}\n").as_bytes());
}

fn serve(s: UnixStream, conn: usize, mode: Mode, log: Arc<Mutex<Vec<Rec>>>) {
    let rec = |line: &str| {
        log.lock().unwrap().push(Rec {
            conn,
            at: Instant::now(),
            line: format!("<- {line}"),
        })
    };
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut hello = String::new();
    if r.read_line(&mut hello).unwrap_or(0) == 0 {
        return;
    }
    rec(hello.trim_end());
    if mode == Mode::Refuse {
        write_line(&s, &log, conn, r#"{"pranali":1,"ok":false,"error":"nope: tool busy"}"#);
        return;
    }
    write_line(&s, &log, conn, r#"{"pranali":1,"ok":true}"#);
    let s = Arc::new(s);
    let mut later = Vec::new();
    let mut hold = false;
    let mut asks = 0;
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let line = line.trim_end().to_string();
        rec(&line);
        if mode == Mode::InitThenClose && line.contains("notifications/initialized") {
            let _ = s.shutdown(std::net::Shutdown::Both);
            return;
        }
        let (Some(id), Some(method)) = (field(&line, "id"), field(&line, "method")) else {
            continue;
        };
        let answer = |result: &str| format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{result}}}");
        match method {
            "\"initialize\"" => {
                if let Mode::SlowInit(ms) = mode {
                    thread::sleep(Duration::from_millis(ms));
                }
                write_line(
                    &s,
                    &log,
                    conn,
                    &answer(r#"{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"fake"}}"#),
                );
            }
            "\"echo\"" => write_line(&s, &log, conn, &answer(&format!("{{\"conn\":{conn}}}"))),
            "\"sleep\"" => {}
            // What a draining daemon says to a new call (PROTOCOL.md, Lifetimes).
            "\"draining\"" => write_line(
                &s,
                &log,
                conn,
                &format!(
                    "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{{\"code\":-32002,\"message\":\"narada is restarting; \
                     this call was not run, retry it\"}}}}"
                ),
            ),
            "\"hold\"" => hold = true,
            "\"late\"" => {
                let (s, log, a) = (s.clone(), log.clone(), answer("{\"late\":true}"));
                later.push(thread::spawn(move || {
                    thread::sleep(Duration::from_millis(1000));
                    write_line(&s, &log, conn, &a);
                }));
            }
            "\"big\"" => {
                let data = "y".repeat(1 << 20);
                write_line(
                    &s,
                    &log,
                    conn,
                    &answer(&format!("{{\"got\":{},\"data\":\"{data}\"}}", line.len())),
                );
            }
            "\"askme\"" => {
                asks += 1;
                write_line(
                    &s,
                    &log,
                    conn,
                    &format!("{{\"jsonrpc\":\"2.0\",\"id\":\"s{asks}\",\"method\":\"ping\"}}"),
                );
                write_line(&s, &log, conn, &answer("{}"));
            }
            _ => write_line(&s, &log, conn, &answer("{}")),
        }
    }
    // The client half-closed: answers still go out, then the connection closes.
    for t in later {
        let _ = t.join();
    }
    if hold {
        thread::sleep(Duration::from_secs(10));
    }
    let _ = s.shutdown(std::net::Shutdown::Both);
}

impl Daemon {
    fn start(path: &Path, mode: Mode) -> Daemon {
        let _ = fs::remove_file(path);
        let l = UnixListener::bind(path).unwrap();
        l.set_nonblocking(true).unwrap();
        let mut d = Daemon {
            path: path.to_path_buf(),
            accepts: Arc::default(),
            log: Arc::default(),
            conns: Arc::default(),
            stop: Arc::default(),
            accept: None,
        };
        let (accepts, log, conns, stop) = (d.accepts.clone(), d.log.clone(), d.conns.clone(), d.stop.clone());
        let accept = thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match l.accept() {
                    Ok((s, _)) => {
                        let n = accepts.fetch_add(1, Ordering::SeqCst);
                        s.set_nonblocking(false).unwrap();
                        if mode == Mode::AcceptClose {
                            continue;
                        }
                        conns.lock().unwrap().push(s.try_clone().unwrap());
                        let log = log.clone();
                        thread::spawn(move || serve(s, n, mode, log));
                    }
                    Err(_) => thread::sleep(Duration::from_millis(5)),
                }
            }
        });
        d.accept = Some(accept);
        d
    }

    /// The daemon dies: listener gone, every connection closed.
    fn kill(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.accept.take() {
            t.join().unwrap();
        }
        for c in self.conns.lock().unwrap().drain(..) {
            let _ = c.shutdown(std::net::Shutdown::Both);
        }
        let _ = fs::remove_file(&self.path);
    }

    fn lines(&self) -> Vec<Rec> {
        self.log.lock().unwrap().clone()
    }

    fn wait_for(&self, needle: &str) -> Rec {
        let t = Instant::now();
        loop {
            if let Some(r) = self.lines().into_iter().find(|r| r.line.contains(needle)) {
                return r;
            }
            assert!(
                t.elapsed() < Duration::from_secs(5),
                "daemon never saw {needle}: {:?}",
                self.lines()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill();
    }
}

// ===================================================================== pranali, driven

struct Pipe {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: Receiver<String>,
    stderr: Arc<Mutex<String>>,
    stderr_done: Option<JoinHandle<()>>,
}

fn command(sock: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args)
        .env("PRANALI_SOCKET", sock)
        .env_remove("PRANALI_AGENT")
        .env_remove("PRANALI_ROUND_MS")
        .env_remove("PRANALI_DRAIN_MS")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        c.env(k, v);
    }
    c
}

impl Pipe {
    fn spawn(sock: &Path, args: &[&str], env: &[(&str, &str)]) -> Pipe {
        Pipe::from(command(sock, args, env))
    }

    fn from(mut c: Command) -> Pipe {
        let mut child = c.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let err = Arc::new(Mutex::new(String::new()));
        let err2 = err.clone();
        let stderr_done = thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n @ 1..) = stderr.read(&mut buf) {
                err2.lock().unwrap().push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        });
        Pipe {
            stdin: child.stdin.take(),
            child,
            rx,
            stderr: err,
            stderr_done: Some(stderr_done),
        }
    }

    fn send(&mut self, line: &str) {
        let s = self.stdin.as_mut().unwrap();
        s.write_all(line.as_bytes()).unwrap();
        s.write_all(b"\n").unwrap();
        s.flush().unwrap();
    }

    fn recv(&self, within: Duration) -> Option<String> {
        self.rx.recv_timeout(within).ok()
    }

    fn expect(&self) -> String {
        self.recv(Duration::from_secs(5)).expect("no line from pranali in 5 s")
    }

    fn close_stdin(&mut self) {
        self.stdin = None;
    }

    fn wait(&mut self, within: Duration) -> Option<ExitStatus> {
        let t = Instant::now();
        while t.elapsed() < within {
            if let Some(s) = self.child.try_wait().unwrap() {
                // All it wrote on stderr is in (a fallback child may keep it open: not for long).
                if let Some(t) = self.stderr_done.take() {
                    let t0 = Instant::now();
                    while !t.is_finished() && t0.elapsed() < Duration::from_secs(2) {
                        thread::sleep(Duration::from_millis(5));
                    }
                }
                return Some(s);
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    }

    fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }

    fn init(&mut self) {
        self.send(r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test"}}}"#);
        let a = self.expect();
        assert!(a.contains("\"id\":0") && a.contains("serverInfo"), "{a}");
        self.send(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn req(id: &str, method: &str) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"{method}\"}}")
}

// ===================================================================== the tests

#[test]
fn hello_carries_who_and_where() {
    let d = dir("hello");
    let sock = d.join("mcp.sock");
    let daemon = Daemon::start(&sock, Mode::Ok);
    let mut c = command(
        &sock,
        &["narada", "--agent", "claude"],
        &[("TMUX", "a\"b\\c,1,0"), ("TMUX_PANE", "%7")],
    );
    c.env_remove("DISPLAY")
        .env_remove("WAYLAND_DISPLAY")
        .env_remove("XAUTHORITY")
        .current_dir(&d);
    let mut p = Pipe::from(c);
    p.init();
    let hello = daemon.lines()[0].line.clone();
    let pid = p.child.id();
    assert!(
        hello.starts_with("<- {\"pranali\":1,\"tool\":\"narada\",\"agent\":\"claude\","),
        "{hello}"
    );
    assert!(hello.contains(&format!("\"pid\":{pid},")), "{hello}");
    assert!(hello.contains(&format!("\"cwd\":\"{}\"", d.display())), "{hello}");
    assert!(hello.contains(r#""TMUX":"a\"b\\c,1,0","TMUX_PANE":"%7""#), "{hello}");
    assert!(hello.contains("\"PATH\":"), "{hello}");
    assert!(!hello.contains("DISPLAY") && !hello.contains("XAUTHORITY"), "{hello}");
    // The agent's name from the environment, when not given.
    let mut q = Pipe::spawn(&sock, &["narada"], &[("PRANALI_AGENT", "codex")]);
    q.init();
    assert!(
        daemon
            .wait_for("\"agent\":\"codex\"")
            .line
            .contains("\"tool\":\"narada\"")
    );
}

#[test]
fn hello_refused_at_startup() {
    let d = dir("refused");
    let sock = d.join("mcp.sock");
    let daemon = Daemon::start(&sock, Mode::Refuse);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(1));
    assert!(p.stderr().contains("nope: tool busy"), "{}", p.stderr());
    // With a fallback, the fallback runs (after saying why).
    let mut p = Pipe::spawn(&sock, &["narada", "--fallback", "sh", "-c", "echo fell-back"], &[]);
    assert_eq!(p.expect(), "fell-back");
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(0));
    assert!(p.stderr().contains("nope: tool busy"));
    assert_eq!(daemon.accepts.load(Ordering::SeqCst), 2);
}

#[test]
fn two_pipes_two_sessions() {
    let d = dir("two");
    let sock = d.join("mcp.sock");
    let daemon = Daemon::start(&sock, Mode::Ok);
    let mut a = Pipe::spawn(&sock, &["narada", "--agent", "a"], &[]);
    let mut b = Pipe::spawn(&sock, &["narada", "--agent", "b"], &[]);
    a.init();
    b.init();
    a.send(&req("1", "echo"));
    b.send(&req("1", "echo"));
    let (ra, rb) = (a.expect(), b.expect());
    assert!(ra.contains("\"id\":1") && rb.contains("\"id\":1"));
    assert_ne!(ra, rb, "each pipe has its own session");
    let pids: Vec<String> = daemon
        .lines()
        .iter()
        .filter(|r| r.line.contains("\"pranali\":1,\"tool\""))
        .map(|r| field(&r.line, "pid").unwrap().to_string())
        .collect();
    assert_eq!(pids.len(), 2);
    assert_ne!(pids[0], pids[1]);
}

#[test]
fn daemon_killed_mid_call() {
    let d = dir("kill");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    p.send(&req("7", "sleep"));
    d1.wait_for("\"method\":\"sleep\"");
    d1.kill();
    // The call it had: the exact error, at once.
    assert_eq!(p.expect(), restarted("7", "narada"));
    // Sent while the daemon is away: queued.
    p.send(&req("8", "echo"));
    thread::sleep(Duration::from_millis(150));
    let d2 = Daemon::start(&sock, Mode::SlowInit(300));
    // The next line the agent sees is the queued call's answer: the reinit answer was swallowed.
    let a = p.expect();
    assert!(a.contains("\"id\":8") && a.contains("\"conn\":0"), "{a}");
    let log = d2.lines();
    let ins: Vec<&Rec> = log.iter().filter(|r| r.line.starts_with("<- ")).collect();
    assert!(ins[0].line.contains("\"pranali\":1"), "{:?}", ins[0]);
    assert!(
        ins[1]
            .line
            .contains("\"id\":\"pranali-reinit-1\",\"method\":\"initialize\""),
        "{:?}",
        ins[1]
    );
    assert!(ins[2].line.contains("notifications/initialized"), "{:?}", ins[2]);
    assert!(ins[3].line.contains("\"id\":8"), "{:?}", ins[3]);
    assert_eq!(
        ins.len(),
        4,
        "no client re-initialize, no replay of the lost call: {log:?}"
    );
    // The queued request went only after the reinit answer.
    let answered = log
        .iter()
        .find(|r| r.line.contains("-> ") && r.line.contains("pranali-reinit-1"))
        .unwrap();
    assert!(ins[3].at >= answered.at);
    assert!(p.recv(Duration::from_millis(300)).is_none());
    // And the session goes on.
    p.send(&req("9", "echo"));
    assert!(p.expect().contains("\"id\":9"));
}

#[test]
fn accept_then_close_does_not_spin() {
    let d = dir("spin");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    d1.kill();
    let d2 = Daemon::start(&sock, Mode::AcceptClose);
    thread::sleep(Duration::from_millis(3000));
    // 100 + 200 + 400 + 800 + 1600 ms of waits: about five dials, never hundreds.
    let n = d2.accepts.load(Ordering::SeqCst);
    assert!((3..=7).contains(&n), "{n} dials in 3 s");
}

#[test]
fn crash_loop_after_handshake_does_not_spin() {
    let d = dir("crashloop");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    d1.kill();
    // Each reconnect completes (hello ok, reinit answered), then the daemon dies at once:
    // the backoff keeps growing, since no session stays up for 10 s.
    let d2 = Daemon::start(&sock, Mode::InitThenClose);
    thread::sleep(Duration::from_millis(3000));
    let n = d2.accepts.load(Ordering::SeqCst);
    assert!((3..=7).contains(&n), "{n} reconnects in 3 s");
    let answered = d2
        .lines()
        .iter()
        .filter(|r| r.line.starts_with("-> ") && r.line.contains("pranali-reinit-"))
        .count();
    assert!(answered >= 3, "the handshakes completed: {answered}");
}

#[test]
fn stdin_eof_while_reconnecting_fails_queued_as_not_run() {
    let d = dir("eofqueued");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    d1.kill();
    thread::sleep(Duration::from_millis(100));
    p.send(&req("11", "echo"));
    p.close_stdin();
    assert_eq!(p.expect(), not_run("11", "narada"));
    assert_eq!(p.wait(Duration::from_secs(3)).unwrap().code(), Some(0));
}

#[test]
fn failed_round_then_retry_on_next_request() {
    let d = dir("round");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[("PRANALI_ROUND_MS", "600")]);
    p.init();
    d1.kill();
    // Once pranali has seen the daemon go (sent sooner, the request would hit the dead socket and fail at once).
    thread::sleep(Duration::from_millis(100));
    p.send(&req("\"q9\"", "echo"));
    let t = Instant::now();
    // Never written to a daemon: "not run", safe to retry.
    assert_eq!(p.expect(), not_run("\"q9\"", "narada"));
    assert!(
        t.elapsed() >= Duration::from_millis(400),
        "queued until the round ended"
    );
    // Between rounds pranali waits, without dialing.
    let d2 = Daemon::start(&sock, Mode::Ok);
    thread::sleep(Duration::from_millis(800));
    assert_eq!(d2.accepts.load(Ordering::SeqCst), 0);
    // The next request starts a new round.
    p.send(&req("10", "echo"));
    assert!(p.expect().contains("\"id\":10"));
    assert!(d2.wait_for("pranali-reinit-1").line.contains("initialize"));
    assert!(
        p.stderr().contains("trying again on the next request"),
        "{}",
        p.stderr()
    );
}

#[test]
fn queue_overflow_errors_at_once() {
    let d = dir("overflow");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    d1.kill();
    thread::sleep(Duration::from_millis(100));
    for _ in 0..64 {
        p.send(r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{}}"#);
    }
    p.send(&req("65", "echo"));
    assert_eq!(p.recv(Duration::from_millis(500)).unwrap(), not_run("65", "narada"));
}

#[test]
fn stdin_eof_drains_late_answers() {
    let d = dir("drain");
    let sock = d.join("mcp.sock");
    let _d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    p.send(&req("3", "late"));
    p.close_stdin();
    let t = Instant::now();
    let a = p.expect();
    assert!(a.contains("\"id\":3") && a.contains("late"), "{a}");
    assert!(t.elapsed() >= Duration::from_millis(500));
    assert_eq!(p.wait(Duration::from_secs(3)).unwrap().code(), Some(0));
}

#[test]
fn stdin_eof_drain_has_a_limit() {
    let d = dir("drainlimit");
    let sock = d.join("mcp.sock");
    let _d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[("PRANALI_DRAIN_MS", "400")]);
    p.init();
    p.send(&req("3", "hold"));
    thread::sleep(Duration::from_millis(100));
    p.close_stdin();
    let t = Instant::now();
    assert_eq!(p.wait(Duration::from_secs(3)).unwrap().code(), Some(0));
    assert!(t.elapsed() >= Duration::from_millis(300));
}

#[test]
fn fallback_at_startup_only() {
    let d = dir("fallback");
    let sock = d.join("mcp.sock");
    // No daemon: without a fallback, one line and exit 1.
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(1));
    assert_eq!(
        p.stderr(),
        format!(
            "pranali: narada: no daemon at {} (systemctl --user start narada-mcp.socket)\n",
            sock.display()
        )
    );
    // No socket directory at all is the same.
    let mut p = Pipe::spawn(&d.join("none/mcp.sock"), &["narada"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(1));
    assert!(p.stderr().contains("no daemon at"));
    // With one, it becomes the fallback, which gets stdin whole.
    let mut p = Pipe::spawn(
        &sock,
        &["narada", "--fallback", "sh", "-c", "read l; echo \"got $l\""],
        &[],
    );
    p.send("first line");
    assert_eq!(p.expect(), "got first line");
    assert_eq!(p.stderr(), "");
    // Mid-session, never.
    let marker = d.join("marker");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let touch = format!("touch {}", marker.display());
    let mut p = Pipe::spawn(
        &sock,
        &["narada", "--fallback", "sh", "-c", &touch],
        &[("PRANALI_ROUND_MS", "300")],
    );
    p.init();
    d1.kill();
    thread::sleep(Duration::from_millis(100));
    p.send(&req("5", "echo"));
    assert_eq!(p.expect(), not_run("5", "narada"));
    thread::sleep(Duration::from_millis(300));
    assert!(!marker.exists());
    assert!(p.child.try_wait().unwrap().is_none(), "pranali exits only on stdin EOF");
}

#[test]
fn refuses_an_open_socket_directory() {
    let d = dir("mode");
    let sock = d.join("mcp.sock");
    let daemon = Daemon::start(&sock, Mode::Ok);
    fs::set_permissions(&d, fs::Permissions::from_mode(0o755)).unwrap();
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(1));
    assert!(
        p.stderr().contains("refusing to connect") && p.stderr().contains("0755"),
        "{}",
        p.stderr()
    );
    // A fallback still runs (it doesn't touch the socket), and the socket is never dialed.
    let mut p = Pipe::spawn(&sock, &["narada", "--fallback", "true"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(0));
    assert!(p.stderr().contains("0755"));
    assert_eq!(daemon.accepts.load(Ordering::SeqCst), 0);
    fs::set_permissions(&d, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn refuses_a_too_long_path() {
    let d = dir("long");
    let deep = d.join("a".repeat(120));
    let mut p = Pipe::spawn(&deep.join("mcp.sock"), &["narada"], &[]);
    assert_eq!(p.wait(Duration::from_secs(5)).unwrap().code(), Some(1));
    assert!(p.stderr().contains("at most 107"), "{}", p.stderr());
}

#[test]
fn megabyte_lines_both_ways() {
    let d = dir("big");
    let sock = d.join("mcp.sock");
    let _d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    let data = "x".repeat(1 << 20);
    let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"big\",\"params\":{{\"data\":\"{data}\"}}}}");
    p.send(&line);
    let a = p.expect();
    assert!(a.starts_with("{\"jsonrpc\":\"2.0\",\"id\":4,"));
    assert!(
        a.contains(&format!("\"got\":{},", line.len())),
        "the daemon got the whole line"
    );
    assert!(a.len() > 1 << 20);
    // Still in step afterwards.
    p.send(&req("5", "echo"));
    assert!(p.expect().contains("\"id\":5"));
}

#[test]
fn string_and_number_ids_are_distinct() {
    let d = dir("ids");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    p.send(&req("1", "echo"));
    assert!(p.expect().contains("\"id\":1,"));
    p.send(&req("\"1\"", "sleep"));
    d1.wait_for("\"id\":\"1\"");
    d1.kill();
    // Only the string id was still running.
    assert_eq!(p.expect(), restarted("\"1\"", "narada"));
    assert!(p.recv(Duration::from_millis(400)).is_none());
}

#[test]
fn draining_refusals_pass_through() {
    let d = dir("draining");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    p.send(&req("6", "draining"));
    assert_eq!(
        p.expect(),
        r#"{"jsonrpc":"2.0","id":6,"error":{"code":-32002,"message":"narada is restarting; this call was not run, retry it"}}"#
    );
    // A real answer: the daemon going away afterwards owes nothing for it.
    d1.kill();
    assert!(p.recv(Duration::from_millis(400)).is_none());
}

#[test]
fn answers_to_a_dead_session_are_dropped() {
    let d = dir("deadanswers");
    let sock = d.join("mcp.sock");
    let mut d1 = Daemon::start(&sock, Mode::Ok);
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    // The daemon asks the agent something; a live answer goes through.
    p.send(&req("2", "askme"));
    assert_eq!(p.expect(), r#"{"jsonrpc":"2.0","id":"s1","method":"ping"}"#);
    assert!(p.expect().contains("\"id\":2"));
    p.send(r#"{"jsonrpc":"2.0","id":"s1","result":{}}"#);
    d1.wait_for(r#"<- {"jsonrpc":"2.0","id":"s1","result":{}}"#);
    // Asked again, then the daemon dies before the answer.
    p.send(&req("3", "askme"));
    assert_eq!(p.expect(), r#"{"jsonrpc":"2.0","id":"s2","method":"ping"}"#);
    assert!(p.expect().contains("\"id\":3"));
    d1.kill();
    thread::sleep(Duration::from_millis(50));
    p.send(r#"{"jsonrpc":"2.0","id":"s2","result":{}}"#);
    let d2 = Daemon::start(&sock, Mode::Ok);
    p.send(&req("4", "echo"));
    assert!(p.expect().contains("\"id\":4"));
    // Even once a new session is up, a (repeated) late answer to the dead one stays dropped.
    p.send(r#"{"jsonrpc":"2.0","id":"s2","result":{}}"#);
    p.send(&req("5", "echo"));
    assert!(p.expect().contains("\"id\":5"));
    assert!(
        !d2.lines().iter().any(|r| r.line.contains("\"id\":\"s2\"")),
        "{:?}",
        d2.lines()
    );
}

#[test]
fn closed_stdout_exits_quietly() {
    let d = dir("sigpipe");
    let sock = d.join("mcp.sock");
    let _d1 = Daemon::start(&sock, Mode::Ok);
    let (r, w) = std::io::pipe().unwrap();
    drop(r);
    let mut c = command(&sock, &["narada"], &[]);
    c.stdout(w);
    let mut child = c.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(format!("{}\n", req("0", "initialize")).as_bytes())
        .unwrap();
    let t = Instant::now();
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "pranali kept running with no stdout"
        );
        thread::sleep(Duration::from_millis(10));
    };
    let mut err = String::new();
    child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    assert_eq!(status.code(), Some(0));
    assert_eq!(err, "");
}

/// Not a test: the numbers in the README. `cargo test --release -- --ignored --nocapture`
#[test]
#[ignore]
fn measure() {
    let d = dir("measure");
    let sock = d.join("mcp.sock");
    let _d1 = Daemon::start(&sock, Mode::Ok);
    let init = r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{}}"#;
    let mut times = Vec::new();
    for _ in 0..20 {
        let t = Instant::now();
        let mut p = Pipe::spawn(&sock, &["narada"], &[]);
        p.send(init);
        p.expect();
        times.push(t.elapsed());
    }
    times.sort();
    println!(
        "time to first initialize answer: median {:?} (min {:?}, max {:?})",
        times[10], times[0], times[19]
    );
    let mut p = Pipe::spawn(&sock, &["narada"], &[]);
    p.init();
    let pid = p.child.id();
    let slices = || -> u64 {
        fs::read_dir(format!("/proc/{pid}/task"))
            .unwrap()
            .map(|t| {
                let s = fs::read_to_string(t.unwrap().path().join("schedstat")).unwrap();
                s.split_whitespace().nth(2).unwrap().parse::<u64>().unwrap()
            })
            .sum()
    };
    thread::sleep(Duration::from_millis(500));
    let before = slices();
    thread::sleep(Duration::from_secs(10));
    let after = slices();
    println!("idle: {} wakeups (timeslices) over 10 s", after - before);
    let roll = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    for l in roll
        .lines()
        .filter(|l| l.starts_with("Rss:") || l.starts_with("Pss_Anon:") || l.starts_with("Pss:"))
    {
        println!("idle {l}");
    }
}
