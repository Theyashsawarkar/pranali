//! The pipe itself: one thread owns all the state and reacts to events from
//! two readers (the agent's stdin, the daemon's socket). Nothing polls: when
//! idle, every thread is blocked in a read or on the channel.

use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use crate::json::{self, Id, IdKey, Kind};
use crate::path;

/// Messages held while the daemon is away; past this, requests get the error at once.
pub const QUEUE_MAX: usize = 64;
/// Ids of the daemon's requests to the agent from dead sessions, remembered at most.
const DEAD_MAX: usize = 1024;
/// A reconnected session must stay up this long before the backoff resets,
/// so a daemon that answers the handshake and then dies can't make pranali spin.
const STABLE: Duration = Duration::from_secs(10);
const FIRST_DELAY: Duration = Duration::from_millis(100);
const MAX_DELAY: Duration = Duration::from_secs(2);
/// The environment a daemon may use for an agent: its terminal, its display, its PATH.
pub const ENV_KEYS: [&str; 6] = ["TMUX", "TMUX_PANE", "DISPLAY", "WAYLAND_DISPLAY", "XAUTHORITY", "PATH"];

pub struct Config {
    pub tool: String,
    pub agent: String,
    pub sock: PathBuf,
    pub uid: u32,
    /// How long one round of reconnecting lasts (60 s).
    pub round: Duration,
    /// How long answers may still come after stdin closes (5 s).
    pub drain: Duration,
}

pub enum Ev {
    /// A line from the agent.
    In(Vec<u8>),
    InEnd,
    /// A line from connection number `.0`.
    Sock(u64, Vec<u8>),
    SockEnd(u64),
}

/// The one hello line pranali sends.
pub fn hello_line(
    tool: &str,
    agent: &str,
    pid: u32,
    cwd: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
) -> String {
    let mut s = format!(
        "{{\"pranali\":1,\"tool\":{},\"agent\":{},\"pid\":{pid}",
        json::quote(tool),
        json::quote(agent)
    );
    if let Some(cwd) = cwd {
        s.push_str(",\"cwd\":");
        s.push_str(&json::quote(cwd));
    }
    s.push_str(",\"env\":{");
    let mut first = true;
    for k in ENV_KEYS {
        if let Some(v) = env(k) {
            if !first {
                s.push(',');
            }
            first = false;
            s.push_str(&json::quote(k));
            s.push(':');
            s.push_str(&json::quote(&v));
        }
    }
    s.push_str("}}\n");
    s
}

/// This process's hello.
pub fn my_hello(cfg: &Config) -> String {
    let cwd = std::env::current_dir().ok().map(|p| p.to_string_lossy().into_owned());
    let env = |k: &str| std::env::var_os(k).map(|v| v.to_string_lossy().into_owned());
    hello_line(&cfg.tool, &cfg.agent, process::id(), cwd.as_deref(), &env)
}

/// The daemon's hello answer: Ok, or why it refused (or isn't a pranali daemon).
pub fn hello_reply(line: &[u8]) -> Result<(), String> {
    let text = String::from_utf8_lossy(line);
    let Some(fields) = json::fields(line) else {
        return Err(format!("the daemon's hello answer isn't JSON: {}", short(&text)));
    };
    let get = |k: &[u8]| {
        fields
            .iter()
            .find(|(key, _, _)| *key == k)
            .map(|&(_, s, e)| &line[s..e])
    };
    if get(b"pranali").is_none() {
        return Err(format!("the daemon's hello answer isn't pranali's: {}", short(&text)));
    }
    if get(b"ok") == Some(b"true") {
        return Ok(());
    }
    let why = get(b"error")
        .and_then(json::unquote)
        .unwrap_or_else(|| "no reason given".into());
    Err(format!("the daemon refused: {why}"))
}

fn short(s: &str) -> String {
    let s = s.trim();
    match s.char_indices().nth(200) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}

fn spawn<F: FnOnce() + Send + 'static>(f: F) {
    thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(f)
        .expect("pranali: cannot start a thread");
}

/// Reads lines from `r` into the channel as `line(..)`, then `end`.
fn read_lines<R: Read>(r: R, tx: Sender<Ev>, line: impl Fn(Vec<u8>) -> Ev, end: Ev) {
    let mut r = BufReader::with_capacity(64 * 1024, r);
    loop {
        let mut buf = Vec::new();
        match r.read_until(b'\n', &mut buf) {
            Ok(0) => break,
            Ok(_) => {
                if tx.send(line(buf)).is_err() {
                    return;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    let _ = tx.send(end);
}

/// Copies a connection's lines into the channel, tagged with its number.
pub fn spawn_reader(stream: UnixStream, gen_: u64, tx: Sender<Ev>) {
    spawn(move || read_lines(stream, tx, move |l| Ev::Sock(gen_, l), Ev::SockEnd(gen_)));
}

/// Writes one line to stdout; a closed stdout (the agent is gone) ends pranali quietly.
fn out(line: &[u8]) {
    let mut o = io::stdout().lock();
    if o.write_all(line).and_then(|_| o.flush()).is_err() {
        process::exit(0);
    }
}

fn with_newline(mut line: Vec<u8>) -> Vec<u8> {
    if line.last() != Some(&b'\n') {
        line.push(b'\n');
    }
    line
}

fn remove_key(v: &mut Vec<IdKey>, k: &IdKey) -> bool {
    match v.iter().position(|x| x == k) {
        Some(i) => {
            v.remove(i);
            true
        }
        None => false,
    }
}

enum Phase {
    /// A session is up: lines flow both ways.
    Live,
    /// Connected and hello sent, waiting for the daemon's answer.
    Hello,
    /// Hello accepted, the agent's `initialize` replayed under this id; waiting for its answer.
    Reinit(IdKey),
    /// Between two attempts.
    Wait(Instant),
    /// A round failed: waiting for the agent's next request.
    Idle,
    /// stdin closed: the socket's write side too; copying the last answers.
    Drain(Instant),
}

pub struct Pipe {
    cfg: Config,
    tx: Sender<Ev>,
    conn: Option<UnixStream>,
    /// The current connection's number; events from older ones are ignored.
    gen_: u64,
    phase: Phase,
    round_end: Instant,
    /// The next wait between attempts; back to 100 ms only once a reconnect completed.
    delay: Duration,
    /// When the current session went live.
    live_since: Instant,
    queue: VecDeque<(Vec<u8>, Option<Id>)>,
    /// Requests the daemon has and hasn't answered, in the order sent.
    pending: Vec<Id>,
    /// The daemon's own requests to the agent, this session and dead ones.
    server_live: Vec<IdKey>,
    server_dead: Vec<IdKey>,
    /// The agent's `initialize` (and where its id is), and its `initialized`.
    init: Option<(Vec<u8>, (usize, usize))>,
    initialized: Option<Vec<u8>>,
    reinits: u32,
    last_error: Option<String>,
}

impl Pipe {
    /// A pipe on a connection whose hello was accepted (number 0, already read by a reader).
    pub fn new(cfg: Config, tx: Sender<Ev>, conn: UnixStream) -> Pipe {
        Pipe {
            round_end: Instant::now() + cfg.round,
            cfg,
            tx,
            conn: Some(conn),
            gen_: 0,
            phase: Phase::Live,
            delay: FIRST_DELAY,
            live_since: Instant::now(),
            queue: VecDeque::new(),
            pending: Vec::new(),
            server_live: Vec::new(),
            server_dead: Vec::new(),
            init: None,
            initialized: None,
            reinits: 0,
            last_error: None,
        }
    }

    /// Runs until stdin ends (and the last answers are in).
    pub fn run(mut self, rx: Receiver<Ev>) -> ! {
        let tx = self.tx.clone();
        spawn(move || read_lines(io::stdin(), tx, Ev::In, Ev::InEnd));
        loop {
            let deadline = match self.phase {
                Phase::Hello | Phase::Reinit(_) => Some(self.round_end),
                Phase::Wait(t) | Phase::Drain(t) => Some(t),
                Phase::Live | Phase::Idle => None,
            };
            let ev = match deadline {
                // Idle: block until something happens, however long.
                None => rx.recv().ok(),
                Some(d) => match rx.recv_timeout(d.saturating_duration_since(Instant::now())) {
                    Ok(ev) => Some(ev),
                    Err(RecvTimeoutError::Timeout) => {
                        self.timeout();
                        continue;
                    }
                    Err(RecvTimeoutError::Disconnected) => None,
                },
            };
            match ev {
                Some(Ev::In(line)) => self.on_agent_line(line),
                Some(Ev::InEnd) | None => self.agent_done(),
                Some(Ev::Sock(g, line)) if g == self.gen_ => self.on_daemon_line(line),
                Some(Ev::SockEnd(g)) if g == self.gen_ => self.daemon_gone(),
                Some(_) => {}
            }
        }
    }

    /// A request a daemon had when it went away: it may or may not have run.
    fn error(&self, id: &Id) {
        out(&json::restarted_error(&id.raw, &self.cfg.tool));
    }

    /// A request that only ever queued: no daemon saw it, retrying is safe.
    fn not_run(&self, id: &Id) {
        out(&json::not_run_error(&id.raw, &self.cfg.tool));
    }

    fn say(&mut self, msg: String) {
        if self.last_error.as_deref() != Some(&msg) {
            eprintln!("pranali: {}: {msg}", self.cfg.tool);
            self.last_error = Some(msg);
        }
    }

    // ---- the agent's side

    fn on_agent_line(&mut self, line: Vec<u8>) {
        if line.iter().all(u8::is_ascii_whitespace) {
            return;
        }
        let line = with_newline(line);
        let m = json::parse(&line);
        let kind = m.kind();
        let live = matches!(self.phase, Phase::Live);
        if kind == Kind::Response {
            // An answer to the daemon's own request: only the session that asked may get it.
            let key = m.id.map(|i| i.key);
            let current = key.as_ref().is_some_and(|k| remove_key(&mut self.server_live, k));
            let dead = !current && key.as_ref().is_some_and(|k| self.server_dead.contains(k));
            if live && !dead {
                self.write(&line);
            }
            return;
        }
        if live {
            self.forward(line, m);
            return;
        }
        let id = if kind == Kind::Request { m.id } else { None };
        if self.queue.len() >= QUEUE_MAX {
            if let Some(id) = &id {
                self.not_run(id);
            }
            return;
        }
        let request = id.is_some();
        self.queue.push_back((line, id));
        if request && matches!(self.phase, Phase::Idle) {
            self.round_end = Instant::now() + self.cfg.round;
            self.attempt();
        }
    }

    /// Sends a line of the agent's to the live session, remembering what it needs to.
    fn forward(&mut self, line: Vec<u8>, m: json::Msg) {
        match (m.kind(), m.method.as_deref()) {
            (Kind::Request, Some("initialize")) => self.init = m.id_span.map(|span| (line.clone(), span)),
            (Kind::Notification, Some("notifications/initialized")) => self.initialized = Some(line.clone()),
            _ => {}
        }
        if m.kind() == Kind::Request
            && let Some(id) = m.id
        {
            self.pending.push(id);
        }
        self.write(&line);
    }

    /// Writes to the live session; a failed write loses it.
    fn write(&mut self, line: &[u8]) {
        let ok = match &self.conn {
            Some(c) => (&*c).write_all(line).is_ok(),
            None => false,
        };
        if !ok {
            self.lose();
        }
    }

    fn agent_done(&mut self) {
        if matches!(self.phase, Phase::Live)
            && let Some(c) = &self.conn
        {
            let _ = c.shutdown(Shutdown::Write);
            self.phase = Phase::Drain(Instant::now() + self.cfg.drain);
            return;
        }
        for (_, id) in std::mem::take(&mut self.queue) {
            if let Some(id) = id {
                self.not_run(&id);
            }
        }
        process::exit(0);
    }

    // ---- the daemon's side

    fn on_daemon_line(&mut self, line: Vec<u8>) {
        match &self.phase {
            Phase::Live | Phase::Drain(_) => {
                let m = json::parse(&line);
                match m.kind() {
                    Kind::Response => {
                        if let Some(id) = m.id
                            && let Some(i) = self.pending.iter().position(|p| p.key == id.key)
                        {
                            self.pending.remove(i);
                        }
                    }
                    Kind::Request => self.server_live.extend(m.id.map(|i| i.key)),
                    _ => {}
                }
                out(&with_newline(line));
            }
            Phase::Hello => match hello_reply(&line) {
                Ok(()) => match self.init.clone() {
                    Some((init, span)) => {
                        self.reinits += 1;
                        let id = format!("pranali-reinit-{}", self.reinits);
                        let replay = json::with_id(&init, span, &json::quote(&id));
                        if self.send_raw(&replay) {
                            self.phase = Phase::Reinit(IdKey::Str(id));
                        } else {
                            self.attempt_failed();
                        }
                    }
                    None => self.complete(),
                },
                Err(why) => {
                    self.say(why);
                    self.attempt_failed();
                }
            },
            Phase::Reinit(want) => {
                // Everything before the replayed initialize's answer is the new session's
                // business, not the agent's; the answer itself is pranali's.
                let m = json::parse(&line);
                if m.kind() == Kind::Response && m.id.as_ref().is_some_and(|i| &i.key == want) {
                    if let Some(i) = self.initialized.clone()
                        && !self.send_raw(&i)
                    {
                        self.attempt_failed();
                        return;
                    }
                    self.complete();
                }
            }
            Phase::Wait(_) | Phase::Idle => {}
        }
    }

    fn send_raw(&self, line: &[u8]) -> bool {
        self.conn.as_ref().is_some_and(|c| (&*c).write_all(line).is_ok())
    }

    fn daemon_gone(&mut self) {
        match self.phase {
            Phase::Live => self.lose(),
            Phase::Hello | Phase::Reinit(_) => self.attempt_failed(),
            Phase::Drain(_) => process::exit(0),
            Phase::Wait(_) | Phase::Idle => {}
        }
    }

    fn timeout(&mut self) {
        match self.phase {
            Phase::Wait(_) if Instant::now() >= self.round_end => self.round_failed(),
            Phase::Wait(_) => self.attempt(),
            Phase::Hello | Phase::Reinit(_) => {
                self.say("the daemon didn't finish the handshake in time".into());
                self.attempt_failed();
            }
            Phase::Drain(_) => process::exit(0),
            Phase::Live | Phase::Idle => {}
        }
    }

    // ---- the reconnect state machine

    fn close(&mut self) {
        if let Some(c) = self.conn.take() {
            let _ = c.shutdown(Shutdown::Both);
        }
        self.gen_ += 1;
    }

    /// The live session ended: what it had gets the error, then reconnect.
    fn lose(&mut self) {
        self.close();
        if self.live_since.elapsed() >= STABLE {
            self.delay = FIRST_DELAY;
        }
        for id in std::mem::take(&mut self.pending) {
            self.error(&id);
        }
        self.server_dead.append(&mut self.server_live);
        // Remembered across restarts (an agent may answer much later), within reason.
        let extra = self.server_dead.len().saturating_sub(DEAD_MAX);
        self.server_dead.drain(..extra);
        self.round_end = Instant::now() + self.cfg.round;
        self.schedule();
    }

    fn attempt_failed(&mut self) {
        self.close();
        // Lines flushed into a session that then died may have run.
        for id in std::mem::take(&mut self.pending) {
            self.error(&id);
        }
        self.schedule();
    }

    /// Waits `delay` (doubling to 2 s) before the next attempt, within the round.
    fn schedule(&mut self) {
        let now = Instant::now();
        if now >= self.round_end {
            self.round_failed();
            return;
        }
        self.phase = Phase::Wait((now + self.delay).min(self.round_end));
        self.delay = (self.delay * 2).min(MAX_DELAY);
    }

    /// One attempt: check the directory, connect, send the hello.
    fn attempt(&mut self) {
        if let Err(r) = path::check(&self.cfg.sock, self.cfg.uid) {
            match r {
                path::Refusal::Missing => {}
                path::Refusal::TooLong(n) => self.say(format!("socket path is {n} bytes, over 107")),
                path::Refusal::Unsafe(m) => self.say(format!("refusing to connect: {m}")),
            }
            self.schedule();
            return;
        }
        let Ok(conn) = UnixStream::connect(&self.cfg.sock) else {
            self.schedule();
            return;
        };
        let hello = my_hello(&self.cfg);
        let _ = conn.set_write_timeout(Some(Duration::from_secs(5)));
        let sent = (&conn).write_all(hello.as_bytes()).is_ok();
        let _ = conn.set_write_timeout(None);
        let reader = conn.try_clone();
        match (sent, reader) {
            (true, Ok(r)) => {
                self.gen_ += 1;
                spawn_reader(r, self.gen_, self.tx.clone());
                self.conn = Some(conn);
                self.phase = Phase::Hello;
            }
            _ => {
                let _ = conn.shutdown(Shutdown::Both);
                self.schedule();
            }
        }
    }

    /// The reconnect completed: what queued up goes, in order. The backoff resets
    /// only once this session has stayed up for STABLE (see `lose`).
    fn complete(&mut self) {
        self.phase = Phase::Live;
        self.live_since = Instant::now();
        self.last_error = None;
        while matches!(self.phase, Phase::Live) {
            let Some((line, _)) = self.queue.pop_front() else { break };
            let m = json::parse(&line);
            self.forward(line, m);
        }
    }

    /// A whole round without success: what waits gets the error; the next request tries again.
    fn round_failed(&mut self) {
        self.close();
        for (_, id) in std::mem::take(&mut self.queue) {
            if let Some(id) = id {
                self.not_run(&id);
            }
        }
        self.say(format!(
            "no daemon at {} after {} s; trying again on the next request",
            self.cfg.sock.display(),
            self.cfg.round.as_secs_f32()
        ));
        self.phase = Phase::Idle;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_escapes_and_skips_unset() {
        let env = |k: &str| match k {
            "TMUX" => Some("/tmp/tmux-1/default,1,0".to_string()),
            "PATH" => Some("a\"b\\c\nd\u{1}".to_string()),
            _ => None,
        };
        let h = hello_line("narada", "cl\"aude", 42, Some("/home/u/x é"), &env);
        assert_eq!(
            h,
            "{\"pranali\":1,\"tool\":\"narada\",\"agent\":\"cl\\\"aude\",\"pid\":42,\"cwd\":\"/home/u/x é\",\
             \"env\":{\"TMUX\":\"/tmp/tmux-1/default,1,0\",\"PATH\":\"a\\\"b\\\\c\\nd\\u0001\"}}\n"
        );
        assert!(json::fields(h.as_bytes()).is_some());
        let none = hello_line("t", "a", 1, None, &|_| None);
        assert_eq!(
            none,
            "{\"pranali\":1,\"tool\":\"t\",\"agent\":\"a\",\"pid\":1,\"env\":{}}\n"
        );
    }

    #[test]
    fn hello_replies() {
        assert_eq!(hello_reply(b"{\"pranali\":1,\"ok\":true}\n"), Ok(()));
        assert_eq!(hello_reply(b"{\"ok\":true,\"pranali\":1,\"extra\":[1]}"), Ok(()));
        assert_eq!(
            hello_reply(b"{\"pranali\":1,\"ok\":false,\"error\":\"too \\\"many\\\" agents\"}"),
            Err("the daemon refused: too \"many\" agents".into())
        );
        assert_eq!(
            hello_reply(b"{\"pranali\":1,\"ok\":false}"),
            Err("the daemon refused: no reason given".into())
        );
        assert!(
            hello_reply(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}")
                .unwrap_err()
                .contains("isn't pranali's")
        );
        assert!(hello_reply(b"hello").unwrap_err().contains("isn't JSON"));
    }
}
