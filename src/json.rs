//! Just enough JSON to route JSON-RPC lines: the top-level `id`, `method`,
//! and whether `result` or `error` is there. Values are skipped over, never
//! built; anything that isn't one JSON object reads as "no fields".

/// A JSON-RPC id. Number and string ids are distinct (`1` is not `"1"`);
/// a string is compared by its value, so `"a"` and `"a"` are the same id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdKey {
    /// A number (or anything else that isn't a string), by its text.
    Num(Vec<u8>),
    Str(String),
}

/// An id as the agent wrote it (`raw`, echoed back in errors) and as compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Id {
    pub key: IdKey,
    pub raw: Vec<u8>,
}

/// What the pipe needs to know about one line.
#[derive(Debug, Default, PartialEq)]
pub struct Msg {
    pub id: Option<Id>,
    /// Where the id's value sits in the line (to replace it).
    pub id_span: Option<(usize, usize)>,
    pub method: Option<String>,
    /// `result` or `error` is present.
    pub reply: bool,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Kind {
    /// Has a method and an id: waits for an answer.
    Request,
    /// Has a method, no id.
    Notification,
    /// No method, a result or an error.
    Response,
    /// A batch, junk, or anything else: forwarded, never tracked.
    Other,
}

impl Msg {
    pub fn kind(&self) -> Kind {
        match (&self.method, &self.id) {
            (Some(_), Some(_)) => Kind::Request,
            (Some(_), None) => Kind::Notification,
            (None, _) if self.reply => Kind::Response,
            _ => Kind::Other,
        }
    }
}

fn ws(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\r' | b'\n') {
        i += 1;
    }
    i
}

/// End (exclusive) of the string starting at b[i] == '"'.
fn string_end(b: &[u8], mut i: usize) -> Option<usize> {
    i += 1;
    while i < b.len() {
        match b[i] {
            b'\\' => i += 2,
            b'"' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// End (exclusive) of the value starting at b[i].
fn value_end(b: &[u8], i: usize) -> Option<usize> {
    match *b.get(i)? {
        b'"' => string_end(b, i),
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut j = i;
            while j < b.len() {
                match b[j] {
                    b'"' => {
                        j = string_end(b, j)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(j + 1);
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
            None
        }
        _ => {
            let mut j = i;
            while j < b.len() && !matches!(b[j], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            (j > i).then_some(j)
        }
    }
}

/// The top-level fields of one JSON object: (raw key without quotes, value start, value end).
pub fn fields(line: &[u8]) -> Option<Vec<(&[u8], usize, usize)>> {
    let b = line;
    let mut out = Vec::new();
    let mut i = ws(b, 0);
    if b.get(i) != Some(&b'{') {
        return None;
    }
    i = ws(b, i + 1);
    if b.get(i) == Some(&b'}') {
        return (ws(b, i + 1) == b.len()).then_some(out);
    }
    loop {
        if b.get(i) != Some(&b'"') {
            return None;
        }
        let kend = string_end(b, i)?;
        let key = &b[i + 1..kend - 1];
        i = ws(b, kend);
        if b.get(i) != Some(&b':') {
            return None;
        }
        let vstart = ws(b, i + 1);
        let vend = value_end(b, vstart)?;
        out.push((key, vstart, vend));
        i = ws(b, vend);
        match b.get(i) {
            Some(b',') => i = ws(b, i + 1),
            Some(b'}') => return (ws(b, i + 1) == b.len()).then_some(out),
            _ => return None,
        }
    }
}

/// Reads the routing fields of one JSON-RPC message.
pub fn parse(line: &[u8]) -> Msg {
    let Some(fs) = fields(line) else {
        return Msg::default();
    };
    let mut m = Msg::default();
    for (key, s, e) in fs {
        let raw = &line[s..e];
        match key {
            b"id" if raw != b"null" => {
                let key = if raw.first() == Some(&b'"') {
                    match unquote(raw) {
                        Some(v) => IdKey::Str(v),
                        None => IdKey::Num(raw.to_vec()),
                    }
                } else {
                    IdKey::Num(raw.to_vec())
                };
                m.id = Some(Id { key, raw: raw.to_vec() });
                m.id_span = Some((s, e));
            }
            b"id" => {
                m.id = None;
                m.id_span = None;
            }
            b"method" => m.method = unquote(raw),
            b"result" | b"error" => m.reply = true,
            _ => {}
        }
    }
    m
}

/// The value of a JSON string literal (quotes included in `raw`).
pub fn unquote(raw: &[u8]) -> Option<String> {
    if raw.len() < 2 || raw[0] != b'"' || raw[raw.len() - 1] != b'"' {
        return None;
    }
    let s = std::str::from_utf8(&raw[1..raw.len() - 1]).ok()?;
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next()? {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            '/' => out.push('/'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'u' => {
                let hex = |it: &mut std::str::Chars| -> Option<u32> {
                    let h: String = it.by_ref().take(4).collect();
                    if h.len() != 4 {
                        return None;
                    }
                    u32::from_str_radix(&h, 16).ok()
                };
                let hi = hex(&mut it)?;
                let c = if (0xd800..0xdc00).contains(&hi) {
                    // A surrogate pair: 😀.
                    let rest = it.as_str();
                    if let Some(r) = rest.strip_prefix("\\u") {
                        let mut it2 = r.chars();
                        let lo = hex(&mut it2)?;
                        if (0xdc00..0xe000).contains(&lo) {
                            it = it2;
                            char::from_u32(0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    char::from_u32(hi)
                };
                out.push(c.unwrap_or('\u{fffd}'));
            }
            _ => return None,
        }
    }
    Some(out)
}

/// A JSON string literal.
pub fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\u{7f}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            // JSON allows these raw, but JavaScript line terminators trip some readers.
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The line with the value at `span` replaced by `id` (raw JSON).
pub fn with_id(line: &[u8], span: (usize, usize), id: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(line.len() + id.len());
    out.extend_from_slice(&line[..span.0]);
    out.extend_from_slice(id.as_bytes());
    out.extend_from_slice(&line[span.1..]);
    out
}

/// The JSON-RPC error a request gets when its answer is lost to a restart.
pub fn restarted_error(raw_id: &[u8], tool: &str) -> Vec<u8> {
    let msg = format!(
        "{tool} restarted while this call was running: it may or may not have happened. \
         Check (e.g. its log or the sent items) before retrying."
    );
    let mut out = Vec::with_capacity(160 + raw_id.len());
    out.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":");
    out.extend_from_slice(raw_id);
    out.extend_from_slice(b",\"error\":{\"code\":-32001,\"message\":");
    out.extend_from_slice(quote(&msg).as_bytes());
    out.extend_from_slice(b"}}\n");
    out
}

/// The JSON-RPC error a request gets when it only ever queued: no daemon saw it.
pub fn not_run_error(raw_id: &[u8], tool: &str) -> Vec<u8> {
    let msg = format!("{tool} is unavailable; this call was not run, retry it");
    let mut out = Vec::with_capacity(100 + raw_id.len());
    out.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":");
    out.extend_from_slice(raw_id);
    out.extend_from_slice(b",\"error\":{\"code\":-32002,\"message\":");
    out.extend_from_slice(quote(&msg).as_bytes());
    out.extend_from_slice(b"}}\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(s: &str) -> IdKey {
        IdKey::Num(s.as_bytes().to_vec())
    }

    #[test]
    fn requests_responses_notifications() {
        let r =
            parse(br#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"x","arguments":{"s":"}\"{"}}}"#);
        assert_eq!(r.id.as_ref().unwrap().key, num("7"));
        assert_eq!(r.method.as_deref(), Some("tools/call"));
        assert_eq!(r.kind(), Kind::Request);
        let r = parse(br#" { "result" : {"a":[1,{"b":"]"}]}, "id" : "abc", "jsonrpc":"2.0" }"#);
        assert_eq!(r.id.as_ref().unwrap().key, IdKey::Str("abc".into()));
        assert_eq!(r.id.as_ref().unwrap().raw, b"\"abc\"");
        assert_eq!(r.kind(), Kind::Response);
        let r = parse(br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
        assert_eq!(r.kind(), Kind::Notification);
        let r = parse(br#"{"jsonrpc":"2.0","id":null,"method":"x"}"#);
        assert_eq!(r.kind(), Kind::Notification);
        assert_eq!(parse(br#"{"id":null,"error":{"code":1}}"#).kind(), Kind::Response);
        assert_eq!(parse(br#"[{"id":1,"method":"a"}]"#).kind(), Kind::Other);
    }

    #[test]
    fn number_and_string_ids_differ() {
        let a = parse(br#"{"id":1,"method":"a"}"#).id.unwrap();
        let b = parse(br#"{"id":"1","method":"a"}"#).id.unwrap();
        assert_ne!(a.key, b.key);
        // A string id is compared by value, whatever the escaping.
        let c = parse(br#"{"id":"a<b","result":1}"#).id.unwrap();
        let d = parse(br#"{"id":"a\u003cb","result":1}"#).id.unwrap();
        assert_eq!(c.key, d.key);
    }

    #[test]
    fn junk_reads_as_nothing() {
        for junk in [
            &b""[..],
            b"[1,2]",
            b"{",
            b"{\"id\":",
            b"{\"id\" 1}",
            b"not json",
            b"{\"id\":1}x",
            b"{\"id\":\"open",
        ] {
            assert_eq!(parse(junk), Msg::default(), "{:?}", String::from_utf8_lossy(junk));
        }
        assert_eq!(fields(b"{}\n"), Some(vec![]));
    }

    #[test]
    fn strings_decode() {
        assert_eq!(
            unquote(br#""a\"b\\c\/\n\u00e9\ud83d\ude00""#).as_deref(),
            Some("a\"b\\c/\né😀")
        );
        assert_eq!(unquote(br#""\x""#), None);
        assert_eq!(unquote(b"x"), None);
        assert_eq!(unquote(br#""\ud83d""#).as_deref(), Some("\u{fffd}"));
    }

    #[test]
    fn quote_round_trips() {
        for s in [
            "plain",
            "q\"b\\s",
            "nl\n\r\t",
            "\u{1}\u{7f}",
            "dévanāgarī प्रणाली",
            "\u{2028}",
        ] {
            let q = quote(s);
            assert!(!q.contains('\n'));
            assert_eq!(unquote(q.as_bytes()).as_deref(), Some(s), "{q}");
        }
    }

    #[test]
    fn ids_are_replaced_and_errors_written() {
        let line = br#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{}}"#;
        let out = with_id(line, parse(line).id_span.unwrap(), "\"pranali-reinit-1\"");
        assert_eq!(
            out,
            br#"{"jsonrpc":"2.0","id":"pranali-reinit-1","method":"initialize","params":{}}"#
        );
        let e = restarted_error(b"\"q\"", "narada");
        let text = String::from_utf8(e.clone()).unwrap();
        assert_eq!(
            text,
            "{\"jsonrpc\":\"2.0\",\"id\":\"q\",\"error\":{\"code\":-32001,\"message\":\"narada restarted while this \
             call was running: it may or may not have happened. Check (e.g. its log or the sent items) before \
             retrying.\"}}\n"
        );
        assert_eq!(
            String::from_utf8(not_run_error(b"5", "narada")).unwrap(),
            "{\"jsonrpc\":\"2.0\",\"id\":5,\"error\":{\"code\":-32002,\"message\":\"narada is unavailable; this call \
             was not run, retry it\"}}\n"
        );
        let m = parse(&e);
        assert_eq!(m.id.as_ref().unwrap().key, IdKey::Str("q".into()));
        assert_eq!(m.kind(), Kind::Response);
    }
}
