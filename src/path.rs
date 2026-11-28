//! Where a tool's MCP socket lives, and whether its directory is safe to trust.

use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// sun_path holds 108 bytes, the last one the terminating NUL.
pub const MAX_PATH: usize = 107;

/// The socket path, from the environment (`get`): $PRANALI_SOCKET, else
/// $XDG_RUNTIME_DIR/<tool>/mcp.sock, else ${XDG_STATE_HOME:-~/.local/state}/<tool>/run/mcp.sock.
/// An empty variable counts as unset.
pub fn socket(tool: &str, get: &dyn Fn(&str) -> Option<String>) -> PathBuf {
    let var = |k: &str| get(k).filter(|v| !v.is_empty());
    if let Some(p) = var("PRANALI_SOCKET") {
        return PathBuf::from(p);
    }
    if let Some(rt) = var("XDG_RUNTIME_DIR") {
        return Path::new(&rt).join(tool).join("mcp.sock");
    }
    let state = var("XDG_STATE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(&var("HOME").unwrap_or_default()).join(".local/state"));
    state.join(tool).join("run").join("mcp.sock")
}

/// Why a socket path can't be used.
#[derive(Debug, PartialEq)]
pub enum Refusal {
    /// The directory isn't there: no daemon (not a refusal of trust).
    Missing,
    TooLong(usize),
    Unsafe(String),
}

/// Checks the path's length and that its directory is a real directory
/// (not a symbolic link), owned by `uid`, with no group or other permissions.
pub fn check(sock: &Path, uid: u32) -> Result<(), Refusal> {
    let len = sock.as_os_str().len();
    if len > MAX_PATH {
        return Err(Refusal::TooLong(len));
    }
    let dir = match sock.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let md = match std::fs::symlink_metadata(dir) {
        Ok(md) => md,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(Refusal::Missing),
        Err(e) => return Err(Refusal::Unsafe(format!("{}: {e}", dir.display()))),
    };
    if !md.file_type().is_dir() {
        return Err(Refusal::Unsafe(format!("{} is not a directory", dir.display())));
    }
    if md.uid() != uid {
        return Err(Refusal::Unsafe(format!(
            "{} is owned by uid {}, not by you (uid {uid})",
            dir.display(),
            md.uid()
        )));
    }
    let mode = md.mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(Refusal::Unsafe(format!(
            "{} has mode {mode:04o}; it must be 0700 (no group or other access)",
            dir.display()
        )));
    }
    Ok(())
}

unsafe extern "C" {
    fn geteuid() -> u32;
}

/// The effective uid: the one that owns what this process creates.
pub fn uid() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { geteuid() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn resolution_order() {
        let all = env_of(&[
            ("PRANALI_SOCKET", "/t/s.sock"),
            ("XDG_RUNTIME_DIR", "/run/user/1000"),
            ("XDG_STATE_HOME", "/st"),
            ("HOME", "/home/u"),
        ]);
        assert_eq!(socket("narada", &all), PathBuf::from("/t/s.sock"));
        let rt = env_of(&[("XDG_RUNTIME_DIR", "/run/user/1000"), ("HOME", "/home/u")]);
        assert_eq!(socket("narada", &rt), PathBuf::from("/run/user/1000/narada/mcp.sock"));
        let st = env_of(&[("XDG_RUNTIME_DIR", ""), ("XDG_STATE_HOME", "/st"), ("HOME", "/home/u")]);
        assert_eq!(socket("narada", &st), PathBuf::from("/st/narada/run/mcp.sock"));
        let home = env_of(&[("PRANALI_SOCKET", ""), ("HOME", "/home/u")]);
        assert_eq!(
            socket("narada", &home),
            PathBuf::from("/home/u/.local/state/narada/run/mcp.sock")
        );
    }

    fn tmp(name: &str) -> PathBuf {
        // The system temp dir, not the checkout: a deep checkout made the
        // socket path in these tests longer than a unix socket allows.
        let d = std::env::temp_dir().join(format!("pranali-path-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn directory_rules() {
        let me = uid();
        let d = tmp("ok");
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(check(&d.join("mcp.sock"), me), Ok(()));
        assert!(matches!(check(&d.join("mcp.sock"), me + 1), Err(Refusal::Unsafe(m)) if m.contains("owned by")));
        for mode in [0o755, 0o750, 0o701, 0o710] {
            std::fs::set_permissions(&d, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(
                matches!(check(&d.join("mcp.sock"), me), Err(Refusal::Unsafe(m)) if m.contains("mode")),
                "{mode:o}"
            );
        }
        // A symbolic link to a good directory is still refused: it isn't the directory itself.
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = tmp("link").join("l");
        std::os::unix::fs::symlink(&d, &link).unwrap();
        assert!(matches!(check(&link.join("mcp.sock"), me), Err(Refusal::Unsafe(m)) if m.contains("not a directory")));
        // A file where the directory should be.
        let f = d.join("file");
        std::fs::write(&f, "").unwrap();
        assert!(matches!(check(&f.join("mcp.sock"), me), Err(Refusal::Unsafe(_))));
        assert_eq!(check(&d.join("nope/mcp.sock"), me), Err(Refusal::Missing));
    }

    #[test]
    fn length_limit() {
        let ok = format!("/{}", "a".repeat(MAX_PATH - 1));
        assert!(!matches!(check(Path::new(&ok), uid()), Err(Refusal::TooLong(_))));
        let long = format!("/{}", "a".repeat(MAX_PATH));
        assert_eq!(check(Path::new(&long), uid()), Err(Refusal::TooLong(108)));
    }
}
