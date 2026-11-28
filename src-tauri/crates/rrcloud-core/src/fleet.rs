//! Multi-user "fleet" backfill for the optional pairing deployment.
//!
//! The pairing service (`rrc.themissing.xyz`, see `pairing/`) stores one
//! config document per user in a small **admin** S3 bucket at
//! `users/<username>/config.json`:
//!
//! ```json
//! { "version": 1, "sync": { "endpoint": "...", "bucket": "...",
//!     "region": "...", "workerBackfill": true },
//!   "credentials": { "accessKeyId": "...", "secretAccessKey": "..." } }
//! ```
//!
//! A single headless worker deployment can then serve **every** paired
//! user: [`run_fleet_cycle`] lists those config docs, and for each user runs
//! exactly one ordinary [`crate::worker`] cycle against **that user's own
//! library bucket with that user's own credentials**, in a per-user state
//! sub-directory. The worker never holds the users' secrets itself — it
//! reads them from the admin bucket (with a read-only admin key) at the
//! start of each cycle.
//!
//! This module is pure orchestration on top of [`crate::worker`]: it adds
//! no new sync logic. A single user's failure (unreachable bucket, bad
//! credentials, corrupt config doc) is recorded and skipped, never aborting
//! the rest of the fleet. Users who turned `workerBackfill` off are skipped.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;

use serde::Deserialize;

use crate::s3::{S3Client, S3Config};
use crate::worker::{self, CycleOptions, Worker, WorkerConfig, WorkerError, DEFAULT_REGION};

/// `RRCLOUD_ADMIN_BUCKET` — the admin/config bucket name.
pub const ENV_ADMIN_BUCKET: &str = "RRCLOUD_ADMIN_BUCKET";
/// `RRCLOUD_ADMIN_ENDPOINT` — S3 endpoint for the admin bucket.
pub const ENV_ADMIN_ENDPOINT: &str = "RRCLOUD_ADMIN_ENDPOINT";
/// `RRCLOUD_ADMIN_REGION` — admin bucket region (default [`DEFAULT_REGION`]).
pub const ENV_ADMIN_REGION: &str = "RRCLOUD_ADMIN_REGION";
/// `RRCLOUD_ADMIN_ACCESS_KEY` — admin bucket access key id (read-only key).
pub const ENV_ADMIN_ACCESS_KEY: &str = "RRCLOUD_ADMIN_ACCESS_KEY";
/// `RRCLOUD_ADMIN_SECRET_KEY` — admin bucket secret key.
pub const ENV_ADMIN_SECRET_KEY: &str = "RRCLOUD_ADMIN_SECRET_KEY";

/// Per-user config docs larger than this are rejected (corrupt / hostile) —
/// a real doc is well under a kilobyte.
const CONFIG_DOC_MAX_BYTES: usize = 64 * 1024;

/// Admin-bucket coordinates + the base state directory for a fleet run.
#[derive(Clone, Debug)]
pub struct FleetConfig {
    /// Base persistent state directory; each user gets a `<base>/<username>`
    /// sub-directory so their redb state stores never collide.
    pub state_dir: PathBuf,
    /// The admin/config bucket.
    pub admin_bucket: String,
    /// S3 coordinates + (read-only) credentials for the admin bucket.
    pub admin_s3: S3Config,
}

impl FleetConfig {
    /// Resolve from the environment. All of [`ENV_ADMIN_BUCKET`],
    /// [`ENV_ADMIN_ENDPOINT`], [`ENV_ADMIN_ACCESS_KEY`],
    /// [`ENV_ADMIN_SECRET_KEY`] and [`crate::worker::ENV_STATE_DIR`] are
    /// mandatory (the fleet always journals, so it needs a state dir);
    /// [`ENV_ADMIN_REGION`] defaults to [`DEFAULT_REGION`].
    pub fn from_env() -> Result<FleetConfig, WorkerError> {
        fn req(name: &'static str) -> Result<String, WorkerError> {
            std::env::var(name)
                .ok()
                .filter(|s| !s.is_empty())
                .ok_or(WorkerError::MissingConfig(name))
        }
        let state_dir = req(worker::ENV_STATE_DIR)?;
        let region = std::env::var(ENV_ADMIN_REGION)
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_REGION.to_string());
        Ok(FleetConfig {
            state_dir: PathBuf::from(state_dir),
            admin_bucket: req(ENV_ADMIN_BUCKET)?,
            admin_s3: S3Config {
                endpoint: req(ENV_ADMIN_ENDPOINT)?,
                region,
                access_key_id: req(ENV_ADMIN_ACCESS_KEY)?,
                secret_access_key: req(ENV_ADMIN_SECRET_KEY)?,
                connect_timeout: Some(std::time::Duration::from_secs(30)),
                read_timeout: Some(std::time::Duration::from_secs(60)),
                request_timeout: None,
            },
        })
    }
}

/// The `sync` sub-object of a config doc — only the fields the worker needs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DocSync {
    endpoint: String,
    bucket: String,
    #[serde(default)]
    region: Option<String>,
    /// When `false`, this user opted out of worker-side backfill; the fleet
    /// skips them (their own devices still back up their edits).
    #[serde(default)]
    worker_backfill: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DocCreds {
    access_key_id: String,
    secret_access_key: String,
}

#[derive(Deserialize)]
struct ConfigDoc {
    sync: DocSync,
    credentials: DocCreds,
}

/// What happened to one user in a fleet cycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserOutcome {
    /// The user's cycle ran successfully.
    Ran,
    /// The user has `workerBackfill` disabled — intentionally skipped.
    SkippedOptedOut,
    /// Something went wrong for this user (recorded, not fatal to the fleet).
    Failed(String),
}

/// Aggregate result of one fleet cycle.
#[derive(Clone, Debug, Default)]
pub struct FleetReport {
    /// One entry per config doc found, in listing order: `(username, outcome)`.
    pub users: Vec<(String, UserOutcome)>,
    /// At least one user's cycle ran out of derivation budget with work left
    /// ([`crate::worker::CycleReport::backlog`]); the daemon starts the next
    /// fleet cycle after [`crate::worker::BACKLOG_PAUSE`] instead of its
    /// interval.
    pub backlog: bool,
}

impl FleetReport {
    /// Count of users whose cycle actually ran.
    pub fn ran(&self) -> usize {
        self.users
            .iter()
            .filter(|(_, o)| matches!(o, UserOutcome::Ran))
            .count()
    }
    /// Count of users that failed (non-fatal).
    pub fn failed(&self) -> usize {
        self.users
            .iter()
            .filter(|(_, o)| matches!(o, UserOutcome::Failed(_)))
            .count()
    }
}

/// `users/<username>/config.json` → `<username>`. Returns `None` for any key
/// that is not exactly a per-user config doc, or whose username segment is
/// unsafe to use as a path component (empty, `.`/`..`, or containing a path
/// separator — the last cannot occur after the split, but is checked
/// defensively).
pub fn username_from_config_key(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("users/")?;
    let user = rest.strip_suffix("/config.json")?;
    if user.is_empty() || user == "." || user == ".." || user.contains('/') || user.contains('\\') {
        return None;
    }
    Some(user)
}

/// Offline policy check for a paired user's self-typed library endpoint.
///
/// The fleet worker runs **inside the cluster** and sends SigV4-signed
/// requests — including `PUT` and `DELETE` — to whatever `sync.endpoint`
/// says. The endpoint comes from the user's own config doc, so without this
/// check any paired user could aim those requests at loopback, RFC1918
/// space, the cloud metadata address, or an in-cluster service name
/// (`*.svc.cluster.local`) from the worker's network position (SSRF), or
/// use plain `http://` and expose their own credentials to a MITM.
///
/// Rules (purely syntactic — no DNS, so it never blocks or leaks a lookup):
/// the URL must parse, use `https`, and have a host. An IP-literal host must
/// be a public unicast address (loopback, private, link-local, unspecified,
/// multicast, broadcast, shared `100.64/10`, unique-local `fc00::/7`, and the
/// IPv4-mapped IPv6 forms of all of those are rejected). A named host must
/// not be `localhost`, a single label (no dot), or end in `.localhost`,
/// `.local`, `.internal`, `.svc`, `.cluster.local`.
///
/// This applies to *user-controlled* endpoints only. The operator-set admin
/// endpoint and the single-tenant worker's `RRCLOUD_ENDPOINT` legitimately
/// point at `http://127.0.0.1:3900`-style Garage addresses in dev/tests, so
/// [`S3Client::new`] itself stays permissive.
pub fn validate_library_endpoint(endpoint: &str) -> Result<(), String> {
    let url = reqwest::Url::parse(endpoint.trim_end_matches('/'))
        .map_err(|e| format!("unparsable URL: {e}"))?;
    if url.scheme() != "https" {
        return Err(format!(
            "scheme {:?} is not allowed; library endpoints must use https://",
            url.scheme()
        ));
    }
    // `host_str()` is the *parsed* host: the url crate has already folded
    // decimal/hex/short IPv4 spellings (`2130706433`, `0x7f000001`,
    // `127.1`) into dotted-quad form and bracketed IPv6 literals, so an IP
    // literal cannot slip past these checks as a "name".
    let host = url.host_str().ok_or_else(|| "no host".to_string())?;
    if let Some(v6) = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .and_then(|h| h.parse::<Ipv6Addr>().ok())
    {
        check_public_v6(v6)
    } else if let Ok(v4) = host.parse::<Ipv4Addr>() {
        check_public_v4(v4)
    } else {
        check_public_name(host)
    }
}

fn check_public_v4(ip: Ipv4Addr) -> Result<(), String> {
    let [a, b, _, _] = ip.octets();
    let bad = ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_broadcast()
        || a == 0 // 0.0.0.0/8 "this network"
        || (a == 100 && (64..=127).contains(&b)) // 100.64.0.0/10 shared (CGNAT)
        || a >= 240; // 240.0.0.0/4 reserved
    if bad {
        Err(format!("IP address {ip} is not a public address"))
    } else {
        Ok(())
    }
}

fn check_public_v6(ip: Ipv6Addr) -> Result<(), String> {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return Err(format!("IP address {ip} is not a public address"));
    }
    // IPv4-mapped (`::ffff:a.b.c.d`) and the deprecated IPv4-compatible
    // (`::a.b.c.d`) forms reach an IPv4 host — apply the IPv4 rules to it.
    if let Some(v4) = ip.to_ipv4() {
        return check_public_v4(v4).map_err(|e| format!("{e} (embedded in {ip})"));
    }
    let seg0 = ip.segments()[0];
    let bad = (seg0 & 0xfe00) == 0xfc00 // fc00::/7 unique local
        || (seg0 & 0xffc0) == 0xfe80; // fe80::/10 link local
    if bad {
        Err(format!("IP address {ip} is not a public address"))
    } else {
        Ok(())
    }
}

fn check_public_name(name: &str) -> Result<(), String> {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    if name.is_empty() || name == "localhost" {
        return Err(format!("host {name:?} is not a public host name"));
    }
    if !name.contains('.') {
        return Err(format!(
            "host {name:?} is a single-label name (not a public host name)"
        ));
    }
    const INTERNAL_SUFFIXES: &[&str] = &[
        ".localhost",
        ".local",
        ".internal",
        ".svc",
        ".cluster.local",
        ".svc.cluster.local",
    ];
    if let Some(suffix) = INTERNAL_SUFFIXES.iter().find(|s| name.ends_with(**s)) {
        return Err(format!(
            "host {name:?} is under the internal suffix {suffix:?}"
        ));
    }
    Ok(())
}

/// Run one backfill cycle for every paired user in the admin bucket.
///
/// Fatal (returns `Err`): the admin bucket cannot be listed. Everything
/// per-user — a missing/corrupt config doc, a user whose library is
/// unreachable, a redb open failure — is captured in the [`FleetReport`] and
/// the loop continues to the next user. Users are processed sequentially so
/// that redb state stores and transfer concurrency never pile up across the
/// whole fleet at once.
pub async fn run_fleet_cycle(
    fleet: &FleetConfig,
    opts: &CycleOptions,
) -> Result<FleetReport, WorkerError> {
    let admin = S3Client::new(fleet.admin_s3.clone())?;
    // Fatal if the admin bucket itself is unreachable — without the config
    // docs there is nothing to do and retrying the whole cycle is correct.
    let objects = admin
        .list_all_objects(&fleet.admin_bucket, Some("users/"))
        .await?;

    let mut report = FleetReport::default();
    for obj in objects {
        let Some(username) = username_from_config_key(&obj.key) else {
            continue; // not a per-user config doc (e.g. a nested key)
        };
        let (outcome, backlog) = run_one_user(fleet, &admin, username, opts).await;
        report.backlog |= backlog;
        report.users.push((username.to_string(), outcome));
    }
    Ok(report)
}

/// Fetch + parse one user's config doc and run their cycle, returning the
/// outcome and whether the cycle left a derivation backlog. Never panics or
/// propagates — every failure becomes a [`UserOutcome::Failed`].
async fn run_one_user(
    fleet: &FleetConfig,
    admin: &S3Client,
    username: &str,
    opts: &CycleOptions,
) -> (UserOutcome, bool) {
    match prepare_and_run_user(fleet, admin, username, opts).await {
        Ok(report) => (UserOutcome::Ran, report.backlog),
        Err(outcome) => (outcome, false),
    }
}

/// [`run_one_user`]'s body: `Err` carries the non-`Ran` outcome.
async fn prepare_and_run_user(
    fleet: &FleetConfig,
    admin: &S3Client,
    username: &str,
    opts: &CycleOptions,
) -> Result<worker::CycleReport, UserOutcome> {
    let key = format!("users/{username}/config.json");
    let bytes = match admin.get_object(&fleet.admin_bucket, &key, None).await {
        Ok(out) => match out.body.collect_capped(CONFIG_DOC_MAX_BYTES).await {
            Ok(b) => b,
            Err(e) => return Err(UserOutcome::Failed(format!("read config doc: {e}"))),
        },
        Err(e) => return Err(UserOutcome::Failed(format!("get config doc: {e}"))),
    };
    let doc: ConfigDoc = match serde_json::from_slice(&bytes) {
        Ok(d) => d,
        Err(e) => return Err(UserOutcome::Failed(format!("parse config doc: {e}"))),
    };
    if !doc.sync.worker_backfill {
        return Err(UserOutcome::SkippedOptedOut);
    }
    if doc.sync.endpoint.is_empty()
        || doc.sync.bucket.is_empty()
        || doc.credentials.access_key_id.is_empty()
        || doc.credentials.secret_access_key.is_empty()
    {
        return Err(UserOutcome::Failed(
            "config doc missing endpoint/bucket/credentials".into(),
        ));
    }
    // SSRF guard: the endpoint is user-typed and the worker is in-cluster.
    // Reject before anything is built or any state dir is created.
    if let Err(reason) = validate_library_endpoint(&doc.sync.endpoint) {
        return Err(UserOutcome::Failed(format!(
            "endpoint rejected ({:?}): {reason}",
            doc.sync.endpoint
        )));
    }

    let cfg = WorkerConfig {
        state_dir: Some(fleet.state_dir.join(username)),
        endpoint: doc.sync.endpoint,
        bucket: doc.sync.bucket,
        region: doc
            .sync
            .region
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_REGION.to_string()),
        access_key_id: doc.credentials.access_key_id,
        secret_access_key: doc.credentials.secret_access_key,
    };
    let worker = match Worker::open(&cfg) {
        Ok(w) => w,
        Err(e) => return Err(UserOutcome::Failed(format!("open worker: {e}"))),
    };
    worker::run_cycle(&worker, opts)
        .await
        .map_err(|e| UserOutcome::Failed(format!("cycle: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn username_parsing_accepts_only_real_config_docs() {
        assert_eq!(
            username_from_config_key("users/alice/config.json"),
            Some("alice")
        );
        assert_eq!(
            username_from_config_key("users/bob.smith_1/config.json"),
            Some("bob.smith_1")
        );
        // Not config docs.
        assert_eq!(username_from_config_key("users/alice/other.json"), None);
        assert_eq!(username_from_config_key("users/config.json"), None);
        assert_eq!(username_from_config_key("library/x/config.json"), None);
        assert_eq!(username_from_config_key("users//config.json"), None);
        // Path-traversal / unsafe segments are rejected so the per-user
        // state_dir join can never escape the base directory.
        assert_eq!(username_from_config_key("users/../config.json"), None);
        assert_eq!(username_from_config_key("users/./config.json"), None);
        // A nested "username" containing a separator (can't come from our
        // own keys, but defended anyway).
        assert_eq!(username_from_config_key("users/a/b/config.json"), None);
    }

    #[test]
    fn config_doc_parses_the_pairing_services_exact_json() {
        // Byte-identical shape to what `pairing/` writes (camelCase).
        let json = br#"{
            "version": 1,
            "updatedAt": "2026-10-07T00:00:00Z",
            "sync": {
                "enabled": true,
                "endpoint": "https://garage.themissing.xyz",
                "bucket": "rapidraw-cloud",
                "region": "garage",
                "forcePathStyle": true,
                "cacheSizeGb": 8,
                "previewBudgetGb": 10,
                "previewPrefetchMonths": 12,
                "autoWatchDcim": false,
                "watchedMediaBuckets": [],
                "workerBackfill": true
            },
            "credentials": {
                "accessKeyId": "GKexample",
                "secretAccessKey": "secretexample"
            }
        }"#;
        let doc: ConfigDoc = serde_json::from_slice(json).expect("parse");
        assert_eq!(doc.sync.endpoint, "https://garage.themissing.xyz");
        assert_eq!(doc.sync.bucket, "rapidraw-cloud");
        assert_eq!(doc.sync.region.as_deref(), Some("garage"));
        assert!(doc.sync.worker_backfill);
        assert_eq!(doc.credentials.access_key_id, "GKexample");
        assert_eq!(doc.credentials.secret_access_key, "secretexample");
    }

    #[test]
    fn config_doc_defaults_worker_backfill_off_when_absent() {
        // A doc without workerBackfill → opted out (skipped), never a parse
        // error, and never an accidental opt-in.
        let json = br#"{
            "sync": { "endpoint": "https://e", "bucket": "b" },
            "credentials": { "accessKeyId": "k", "secretAccessKey": "s" }
        }"#;
        let doc: ConfigDoc = serde_json::from_slice(json).expect("parse");
        assert!(!doc.sync.worker_backfill);
        assert!(doc.sync.region.is_none());
    }

    #[test]
    fn endpoint_validation_accepts_public_https_hosts() {
        for ok in [
            "https://garage.themissing.xyz",
            "https://garage.themissing.xyz/",
            "https://s3.eu-central-003.backblazeb2.com",
            "https://s3.rrcloud-control.test",
            "https://S3.Example.COM:9443",
            "https://8.8.8.8",
            "https://[2606:4700:4700::1111]:443",
            "https://[::ffff:8.8.8.8]",
        ] {
            assert_eq!(validate_library_endpoint(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn endpoint_validation_rejects_plaintext_and_garbage() {
        for bad in [
            "http://s3.example.com",
            "http://garage.themissing.xyz",
            "ftp://s3.example.com",
            "file:///etc/passwd",
            "s3.example.com",
            "",
            "https://",
            "https:///path-only",
        ] {
            assert!(validate_library_endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn endpoint_validation_rejects_non_public_ipv4_literals() {
        for bad in [
            "https://127.0.0.1",
            "https://127.0.0.1:3903",
            "https://127.1.2.3",
            "https://2130706433", // decimal 127.0.0.1
            "https://0x7f000001", // hex 127.0.0.1
            "https://127.1",      // short-form 127.0.0.1
            "https://0.0.0.0",
            "https://0.1.2.3",
            "https://10.0.0.5",
            "https://10.0.0.5:3903",
            "https://172.16.0.1",
            "https://172.31.255.254",
            "https://192.168.1.1",
            "https://169.254.169.254",
            "https://169.254.169.254:80",
            "https://100.64.0.1",
            "https://100.127.255.255",
            "https://224.0.0.1",
            "https://255.255.255.255",
            "https://240.0.0.1",
        ] {
            assert!(validate_library_endpoint(bad).is_err(), "{bad}");
        }
        // Boundaries just outside the private ranges are public.
        for ok in [
            "https://172.15.255.255",
            "https://172.32.0.1",
            "https://100.63.255.255",
            "https://100.128.0.1",
            "https://11.0.0.1",
        ] {
            assert_eq!(validate_library_endpoint(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn endpoint_validation_rejects_non_public_ipv6_literals() {
        for bad in [
            "https://[::1]",
            "https://[::1]:3903",
            "https://[::]",
            "https://[fe80::1]",
            "https://[febf::1]",
            "https://[fc00::1]",
            "https://[fd12:3456::1]",
            "https://[ff02::1]",
            // IPv4-mapped / IPv4-compatible forms of blocked v4 ranges.
            "https://[::ffff:127.0.0.1]",
            "https://[::ffff:10.0.0.5]",
            "https://[::ffff:169.254.169.254]",
            "https://[::ffff:192.168.0.1]",
            "https://[::ffff:7f00:1]",
            "https://[::127.0.0.1]",
        ] {
            assert!(validate_library_endpoint(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn endpoint_validation_rejects_internal_host_names() {
        for bad in [
            "https://localhost",
            "https://localhost:3903",
            "https://LOCALHOST",
            "https://localhost.",
            "https://foo.localhost",
            "https://garage",
            "https://garage:3900",
            "https://garage-admin.garage.svc.cluster.local:3903",
            "https://garage-admin.garage.svc.cluster.local.",
            "https://garage-admin.garage.svc",
            "https://thing.cluster.local",
            "https://printer.local",
            "https://metadata.google.internal",
            "https://db.internal",
        ] {
            assert!(validate_library_endpoint(bad).is_err(), "{bad}");
        }
        // Lookalikes that merely contain the words are fine.
        for ok in [
            "https://localhost.example.com",
            "https://internal.example.com",
            "https://svc.example.com",
            "https://my-local.example.com",
        ] {
            assert_eq!(validate_library_endpoint(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn fleet_report_counts() {
        let report = FleetReport {
            users: vec![
                ("a".into(), UserOutcome::Ran),
                ("b".into(), UserOutcome::SkippedOptedOut),
                ("c".into(), UserOutcome::Failed("boom".into())),
                ("d".into(), UserOutcome::Ran),
            ],
            backlog: false,
        };
        assert_eq!(report.ran(), 2);
        assert_eq!(report.failed(), 1);
    }
}
