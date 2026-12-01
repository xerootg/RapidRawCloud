//! "Share diagnostics" (`sync::diagnostics`): the bundle a user sends from a
//! phone must never carry a credential (root CLAUDE.md rule 6), and its size
//! must stay bounded however large `app.log` grows.

use std::fs;

use rapidraw_lib::sync::diagnostics::{
    BUNDLE_PREFIX, REDACTED, assemble, prune_bundles, redact, tail_bytes,
};

const AKID: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

#[test]
fn presigned_url_parameters_are_redacted() {
    let line = format!(
        "GET https://s3.example/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={AKID}%2F20261130%2Fgarage%2Fs3%2Faws4_request&X-Amz-Date=20261130T000000Z&X-Amz-Security-Token=FQoGZXIvYXdzEJr&X-Amz-Signature=0123456789abcdef0123 failed"
    );
    let out = redact(&line);
    assert!(!out.contains(AKID), "{out}");
    assert!(!out.contains("FQoGZXIvYXdzEJr"), "{out}");
    assert!(!out.contains("0123456789abcdef0123"), "{out}");
    // Non-secret context survives.
    assert!(out.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"), "{out}");
    assert!(out.contains("X-Amz-Date=20261130T000000Z"), "{out}");
    assert!(out.contains("failed"), "{out}");
}

#[test]
fn authorization_headers_and_bearer_tokens_are_redacted() {
    let text = format!(
        "authorization: AWS4-HMAC-SHA256 Credential={AKID}/x, Signature=deadbeef\nheader Authorization=Bearer eyJhbGciOi.payload.sig\nrefresh with Bearer abc.def-ghi"
    );
    let out = redact(&text);
    assert!(!out.contains(AKID), "{out}");
    assert!(!out.contains("deadbeef"), "{out}");
    assert!(!out.contains("eyJhbGciOi"), "{out}");
    assert!(!out.contains("abc.def-ghi"), "{out}");
    assert!(out.matches(REDACTED).count() >= 3, "{out}");
}

#[test]
fn json_debug_and_key_value_secrets_are_redacted() {
    let text = format!(
        r#"creds {{"access_key":"{AKID}","secret_key":"{SECRET}"}}
Credentials {{ access_key: "{AKID}", secret_key: "{SECRET}" }}
pairing: refresh_token=r3fr3sh&id_token=1dt0k3n password = hunter2 api_key: k-123"#
    );
    let out = redact(&text);
    for leaked in [AKID, SECRET, "r3fr3sh", "1dt0k3n", "hunter2", "k-123"] {
        assert!(!out.contains(leaked), "leaked {leaked}: {out}");
    }
}

#[test]
fn ordinary_log_lines_are_left_alone() {
    let text = "2026-11-30 10:00:00 [INFO] sync cycle: 12 up, 3 down, token bucket refilled\n\
                [WARN] thumbnail for /storage/emulated/0/DCIM/IMG_0001.NEF took 812ms";
    assert_eq!(redact(text), text);
}

#[test]
fn tail_is_bounded_and_starts_on_a_line() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app.log");
    let line = "2026-11-30 [INFO] some log line that is reasonably long for testing\n";
    let big = line.repeat(5 * 1024 * 1024 / line.len() + 1);
    fs::write(&log, &big).unwrap();

    let max = 2 * 1024 * 1024;
    let tail = tail_bytes(&log, max);
    assert!(tail.len() as u64 <= max + 64, "tail {} bytes", tail.len());
    assert!(tail.starts_with("(… "), "notes the omission");
    let body = tail.split_once('\n').unwrap().1;
    assert!(
        body.starts_with("2026-11-30 [INFO]"),
        "starts on a line boundary"
    );
    assert!(big.ends_with(body));

    // Small file: returned whole; missing file: a note, not a panic.
    let small = dir.path().join("small.log");
    fs::write(&small, "a\nb\n").unwrap();
    assert_eq!(tail_bytes(&small, max), "a\nb\n");
    assert!(tail_bytes(&dir.path().join("nope.log"), max).starts_with("(could not open"));
}

#[test]
fn bundle_has_every_section_and_redaction_covers_all_of_it() {
    let bundle = assemble(
        "app version: 1.6.10\n",
        &format!("SyncStatus {{ last_error: Some(\"403 for {AKID}\") }}"),
        &format!("[ERROR] secret_key={SECRET}\n"),
        Some(&format!(
            "11-30 10:00:00 I RrcloudBridge: authorization: {SECRET}"
        )),
    );
    for header in [
        "=== sync status ===",
        "=== app.log (tail) ===",
        "=== logcat (this app only) ===",
    ] {
        assert!(bundle.contains(header), "missing {header}");
    }
    let out = redact(&bundle);
    assert!(!out.contains(AKID) && !out.contains(SECRET), "{out}");
    assert!(!assemble("h", "s", "l", None).contains("logcat"));
}

#[test]
fn only_the_newest_bundles_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    for ts in [
        "20261130T000001Z",
        "20261130T000002Z",
        "20261130T000003Z",
        "20261130T000004Z",
    ] {
        fs::write(dir.path().join(format!("{BUNDLE_PREFIX}{ts}.txt")), "x").unwrap();
    }
    fs::write(dir.path().join("unrelated.txt"), "keep me").unwrap();
    prune_bundles(dir.path(), 3);
    let mut names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            format!("{BUNDLE_PREFIX}20261130T000002Z.txt"),
            format!("{BUNDLE_PREFIX}20261130T000003Z.txt"),
            format!("{BUNDLE_PREFIX}20261130T000004Z.txt"),
            "unrelated.txt".to_string(),
        ]
    );
}
