//! "Share diagnostics": one redacted text file a user can send from a phone
//! nobody can attach a debugger to.
//!
//! The app already writes `app_log_dir()/app.log`, but on Android that is
//! private storage — upstream's "show in folder" cannot reach it — and the
//! fork's Kotlin side (WorkManager sync and DCIM jobs, the foreground
//! service, the dock client) logs only to logcat. The bundle therefore
//! carries: a header (version, platform, features), the sync manager's
//! status, the tail of `app.log`, and on Android the process's own logcat
//! (an unprivileged app is shown only its own UID's lines, which is exactly
//! the app plus its background workers).
//!
//! **Never log or serialize credentials (root CLAUDE.md rule 6).** Secrets
//! should not be in these logs to begin with, but a log line can quote a
//! presigned URL, an `Authorization` header or a JSON document, so the
//! whole bundle goes through [`redact`] before it is written. Everything is
//! size-bounded: the log tail, the logcat capture, and the number of
//! bundles kept on disk.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde::Serialize;

/// How much of the end of `app.log` goes in the bundle.
pub const MAX_APP_LOG_BYTES: u64 = 2 * 1024 * 1024;
/// Cap on the captured logcat text.
pub const MAX_LOGCAT_BYTES: usize = 4 * 1024 * 1024;
/// Lines requested from logcat (`-t`).
pub const LOGCAT_LINES: u32 = 5_000;
/// Bundles kept in the cache directory (older ones are deleted).
pub const KEEP_BUNDLES: usize = 3;
/// Directory under the app cache dir. The Android `FileProvider` path
/// (`rrcloud_diagnostics_paths.xml`) and `RrcloudPlugin.shareFile`'s guard
/// name the same directory.
pub const BUNDLE_DIR: &str = "rrcloud-diagnostics";
pub const BUNDLE_PREFIX: &str = "rapidraw-diagnostics-";

pub const REDACTED: &str = "<redacted>";

/// `(pattern, replacement)`: group 1, where present, is kept as the label.
static RULES: LazyLock<Vec<(Regex, String)>> = LazyLock::new(|| {
    let r = |p: &str| Regex::new(p).expect("static redaction regex");
    vec![
        // Presigned-URL / SigV4 query parameters.
        (
            r(r"(?i)(X-Amz-(?:Signature|Credential|Security-Token)=)[^&\s\x22']+"),
            format!("${{1}}{REDACTED}"),
        ),
        // Header lines and bearer tokens.
        (
            r(r"(?i)(authorization\s*[:=]\s*)[^\r\n]+"),
            format!("${{1}}{REDACTED}"),
        ),
        (
            r(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+"),
            format!("${{1}}{REDACTED}"),
        ),
        // `key: value` / `key=value` / `"key": "value"` for secret-ish keys,
        // including Rust `Debug` output (`secret_key: "…"`).
        (
            r(
                r#"(?i)(\b(?:secret(?:_?access)?_?key|secret|password|passwd|access_?token|refresh_?token|id_?token|token|api_?key|access_?key(?:_?id)?|session_?token)\x22?\s*[:=]\s*\x22?)[^\x22\s,}&)]+"#,
            ),
            format!("${{1}}{REDACTED}"),
        ),
        // Bare AWS access key ids anywhere.
        (r(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), REDACTED.to_string()),
    ]
});

/// Replaces anything that looks like a credential with [`REDACTED`].
pub fn redact(text: &str) -> String {
    let mut out = text.to_string();
    for (re, rep) in RULES.iter() {
        out = re.replace_all(&out, rep.as_str()).into_owned();
    }
    out
}

/// The last `max` bytes of `path` as (lossy) UTF-8, starting at a line
/// boundary when the file was truncated. Missing file → a note, not an error.
pub fn tail_bytes(path: &Path, max: u64) -> String {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) => return format!("(could not open {}: {e})\n", path.display()),
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(max);
    if f.seek(SeekFrom::Start(start)).is_err() {
        return "(could not seek log)\n".into();
    }
    let mut buf = Vec::with_capacity((len - start) as usize);
    if let Err(e) = f.take(max).read_to_end(&mut buf) {
        return format!("(could not read log: {e})\n");
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    if start > 0 {
        let cut = text.find('\n').map(|i| i + 1).unwrap_or(0);
        format!("(… {start} earlier bytes omitted)\n{}", &text[cut..])
    } else {
        text
    }
}

/// Builds the bundle text (unredacted; the caller redacts the whole thing).
pub fn assemble(header: &str, sync_status: &str, app_log: &str, logcat: Option<&str>) -> String {
    let mut s = String::with_capacity(header.len() + app_log.len() + 4096);
    s.push_str("=== RapidRAW Cloud diagnostics ===\n");
    s.push_str(header);
    s.push_str("\n=== sync status ===\n");
    s.push_str(sync_status);
    s.push_str("\n\n=== app.log (tail) ===\n");
    s.push_str(app_log);
    if let Some(logcat) = logcat {
        s.push_str("\n\n=== logcat (this app only) ===\n");
        s.push_str(logcat);
    }
    s.push('\n');
    s
}

/// Deletes all but the newest `keep` bundles in `dir`.
pub fn prune_bundles(dir: &Path, keep: usize) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut bundles: Vec<PathBuf> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with(BUNDLE_PREFIX) && n.ends_with(".txt"))
        })
        .collect();
    // Names embed a sortable UTC timestamp.
    bundles.sort();
    let excess = bundles.len().saturating_sub(keep);
    for old in bundles.into_iter().take(excess) {
        let _ = std::fs::remove_file(old);
    }
}

/// The process's own logcat (Android only), bounded in size and time.
#[cfg(target_os = "android")]
fn capture_logcat() -> String {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let mut child = match Command::new("logcat")
        .args(["-d", "-v", "threadtime", "-t", &LOGCAT_LINES.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return format!("(logcat unavailable: {e})"),
    };
    let mut out = Vec::new();
    if let Some(mut stdout) = child.stdout.take() {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut chunk = [0u8; 64 * 1024];
        loop {
            if Instant::now() > deadline || out.len() >= MAX_LOGCAT_BYTES {
                break;
            }
            match stdout.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => out.extend_from_slice(&chunk[..n]),
            }
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    out.truncate(MAX_LOGCAT_BYTES);
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Serialize)]
pub struct DiagnosticsResult {
    /// Absolute path of the written bundle.
    pub path: String,
    /// `true` when the platform share sheet was opened (Android); the
    /// desktop frontend reveals `path` instead.
    pub shared: bool,
}

/// Builds, redacts and writes a bundle, then (Android) opens the share sheet.
#[cfg(feature = "sync")]
#[tauri::command]
pub async fn sync_diagnostics_share(app: tauri::AppHandle) -> Result<DiagnosticsResult, String> {
    use tauri::Manager;

    let info = app.package_info();
    let header = format!(
        "app version: {}\nplatform: {} {}\nfeatures: sync\ngenerated (UTC): {}\n",
        info.version,
        std::env::consts::OS,
        std::env::consts::ARCH,
        chrono::Utc::now().format("%Y-%m-%d %H:%M:%S"),
    );
    let log_path = app
        .path()
        .app_log_dir()
        .map_err(|e| e.to_string())?
        .join("app.log");
    let dir = app
        .path()
        .app_cache_dir()
        .map_err(|e| e.to_string())?
        .join(BUNDLE_DIR);

    let path = tokio::task::spawn_blocking(move || -> Result<PathBuf, String> {
        let status = match super::global_manager() {
            Some(mgr) => format!("{:#?}", mgr.status()),
            None => "(sync manager not running)".to_string(),
        };
        let app_log = tail_bytes(&log_path, MAX_APP_LOG_BYTES);
        #[cfg(target_os = "android")]
        let logcat = Some(capture_logcat());
        #[cfg(not(target_os = "android"))]
        let logcat: Option<String> = None;

        let text = redact(&assemble(&header, &status, &app_log, logcat.as_deref()));
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let name = format!(
            "{BUNDLE_PREFIX}{}.txt",
            chrono::Utc::now().format("%Y%m%dT%H%M%SZ")
        );
        let path = dir.join(name);
        std::fs::write(&path, text).map_err(|e| e.to_string())?;
        prune_bundles(&dir, KEEP_BUNDLES);
        Ok(path)
    })
    .await
    .map_err(|e| e.to_string())??;

    #[cfg(target_os = "android")]
    let shared = {
        use tauri_plugin_rrcloud::RrcloudExt;
        app.rrcloud()
            .share_file(path.to_string_lossy().into_owned())
            .map_err(|e| e.to_string())?
    };
    #[cfg(not(target_os = "android"))]
    let shared = false;

    Ok(DiagnosticsResult {
        path: path.to_string_lossy().into_owned(),
        shared,
    })
}
