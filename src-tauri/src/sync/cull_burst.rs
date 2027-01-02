//! Quick Cull burst detection: the `cull_bursts` command behind the burst
//! card.
//!
//! A run of near-identical burst frames shown one photo at a time gives the
//! user nothing to compare against. This module finds those runs so the
//! overlay can show each as one card with a filmstrip. It only *proposes*
//! groups: it writes nothing beside the photos and no thumbnail (the one
//! side effect is upstream's own EXIF cache dropping a stale entry, see
//! [`exif_lookup`]), and the overlay lets the user split, merge or dissolve any group by hand, so a wrong
//! answer here costs a tap, never a photo.
//!
//! Like [`crate::sync::cull`] it lives under `sync/` because that is where
//! the fork's additive app code goes (root `CLAUDE.md` rule 1) but is **not**
//! sync-gated: it calls no engine code at all, so a `--no-default-features`
//! build behaves the same.
//!
//! **Two stages, cheapest first.**
//!
//! 1. *Candidates, no pixels* ([`parse_name`], [`link`]). Frames are put in
//!    series (same folder, same file-name prefix, same extension), each
//!    series is ordered by time then name, and each neighbouring pair is
//!    classified from the clock and the camera's frame counter alone.
//! 2. *Pixel check, best effort* ([`group_frames`]). A candidate pair is
//!    confirmed or split by a perceptual hash of pixels that are **already
//!    on this device**: the grid's on-disk thumbnail cache. Nothing here
//!    touches the network or decodes an original — 100 MP raws and cloud
//!    stubs are the norm for this feature's user, and a stub's seeded
//!    thumbnail sits in the same cache under the same key, so one lookup
//!    covers local files and stubs alike. A pair whose pixels are missing
//!    stays joined but marks its group `verified = false`, which the overlay
//!    shows as a neutral "Grouped by time".
//!
//! **Time is the file's mtime.** The engine materializes every original,
//! stub or hydrated, at its capture-time mtime (ARCHITECTURE.md §2.2), so
//! this is one `stat` per file. It is not always honest, in two opposite
//! ways:
//!
//! - *Too far apart.* An object adopted before its journal entry arrived can
//!   carry its *upload* time until the earliest-mtime rule converges
//!   (`rrcloud-core/src/mtime.rs`). Hence the third link kind,
//!   [`Link::NeedsPixels`]: two frames whose counters are consecutive but
//!   whose clocks disagree may still be one burst, but only pixels can say
//!   so, and without pixels they are split.
//! - *Too close together.* Upstream's import copies with `fs::copy`, which on
//!   Linux and Android stamps the *copy* time, so a whole imported card can
//!   sit inside one second with consecutive counters. Time alone would call
//!   that one burst. A real burst is short; a run of time-joined frames
//!   longer than [`MAX_UNVERIFIED_RUN`] is therefore treated like the case
//!   above: its pairs hold only where pixels confirm them.
//!
//! **What is read.** One `stat` per path; for a frame in a candidate pair
//! also its `.rrdata` sidecar (the thumbnail cache key folds in the
//! adjustments) and the cached thumbnail itself. The original's bytes are
//! never read: where the grid's cache key would need the camera model from
//! the original's EXIF (per-camera develop defaults, no EXIF sidecar), the
//! frame is treated as having no pixels instead; so is any frame, whatever
//! the settings, where upstream's EXIF sidecar lookup would heal, quarantine
//! or migrate a file as it reads ([`cache_key_needs_original`]).
//!
//! **Bias: split rather than merge.** A missed burst is two ordinary cards;
//! a wrong merge hides an unrelated photo behind a filmstrip tile. Every
//! rule below resolves doubt by splitting, and a group is capped at
//! [`MAX_GROUP_FRAMES`].
//!
//! **Untrusted input (rule 5).** Paths come from the webview. Each goes
//! through [`crate::sync::cull::validate_image_path`]; one that fails, is a
//! video, or is a virtual copy is left out of every group rather than
//! failing the call (the overlay must still open). The call itself is
//! bounded at [`MAX_BURST_PATHS`].

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use image_hasher::{HashAlg, Hasher, HasherConfig};
use once_cell::sync::Lazy;
use rayon::prelude::*;
use serde::Serialize;
use tauri::Manager;

/// Most paths one `cull_bursts` call may carry. The overlay sends the whole
/// library list once at open; this bounds the `stat`s and thumbnail decodes
/// a hostile webview can queue.
pub const MAX_BURST_PATHS: usize = 20_000;

/// Largest gap between two neighbouring frames of one burst, in
/// milliseconds. **Unmeasured starting value**: generous enough for a slow
/// continuous-low drive or a buffer stall, to be tuned against the group
/// sizes this module logs on real shoots.
pub const MAX_FRAME_GAP_MS: i64 = 3_000;

/// Largest forward step of the camera's frame counter between two
/// neighbouring burst frames. A step above one allows for frames deleted
/// in camera or a RAW+JPEG pair's other half. **Unmeasured starting value.**
pub const MAX_COUNTER_STEP: u64 = 3;

/// Longest trailing digit run still read as a frame counter. Cameras count
/// in four to six digits; a longer run is a timestamp (`PXL_…_123456789`),
/// whose steps say nothing about adjacency, so such names fall back to time
/// alone. **Unmeasured starting value.**
pub const MAX_COUNTER_DIGITS: usize = 6;

/// A frame stays in its group only while its hash distance to the
/// **previous** frame is at most this. Upstream's culling uses the same
/// hasher with 28 as its "medium" similarity. **Unmeasured starting value.**
pub const MAX_DISTANCE_TO_PREVIOUS: u32 = 28;

/// Drift guard: a frame stays in its group only while its hash distance to
/// the group's **first** frame is at most this. Without it a slow pan
/// chains frame to frame into one group whose ends share nothing.
/// **Unmeasured starting value.**
pub const MAX_DISTANCE_TO_FIRST: u32 = 38;

/// Most frames in one group; a longer run is split after this many. Bounds
/// the filmstrip the overlay has to lay out, and a run this long is more
/// likely a time-lapse than something to compare frame by frame.
pub const MAX_GROUP_FRAMES: usize = 200;

/// Longest run of frames that time and counter alone may join when no
/// pixels are on the device to confirm it. A longer run looks like a bulk
/// copy (every file stamped with its copy time) rather than a burst, so its
/// pairs need pixels like [`Link::NeedsPixels`] ones and split without them.
/// A long real burst is only lost to this until the grid has cached its
/// thumbnails. **Unmeasured starting value.**
pub const MAX_UNVERIFIED_RUN: usize = 20;

/// Edge of the fixed greyscale square every thumbnail is shrunk to before
/// hashing, so a 480 px and a 1280 px cache file of the same frame hash
/// alike.
const HASH_INPUT_EDGE: u32 = 64;

/// Largest cached thumbnail read for hashing. The grid writes ~50 KB to
/// ~1 MB JPEGs; anything past this is not one of them.
const MAX_THUMBNAIL_BYTES: u64 = 8 * 1024 * 1024;

/// Entries the in-process hash memo may hold before it is dropped whole
/// (two cache keys per path at most — before and after an edit — for the
/// largest accepted call). A hash is ~70 bytes, so this is a few MB.
const MAX_MEMO_ENTRIES: usize = 2 * MAX_BURST_PATHS;

/// One detected burst, as the overlay receives it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CullBurst {
    /// The member paths exactly as the webview sent them, oldest first.
    pub paths: Vec<String>,
    /// `true` only when every neighbouring pair passed the pixel check.
    pub verified: bool,
}

/// A perceptual hash as raw bytes. Kept as plain bytes (not the hasher
/// crate's type) so the grouping logic is testable with hand-made hashes.
pub type PixelHash = Vec<u8>;

/// Hamming distance between two hashes; `None` when their lengths differ
/// (never the case for two hashes from [`hash_thumbnail`]), so a malformed
/// hash reads as "no pixels" rather than as a match.
pub fn hash_distance(a: &[u8], b: &[u8]) -> Option<u32> {
    (a.len() == b.len()).then(|| a.iter().zip(b).map(|(x, y)| (x ^ y).count_ones()).sum())
}

/// The trailing frame counter of a file name: its value and how many digits
/// it was written with (the width decides where it wraps).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counter {
    pub value: u64,
    pub digits: usize,
}

/// A file name split for series matching: `DSC_0042.NEF` is prefix `DSC_`,
/// counter 42 (four digits), extension `nef`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedName {
    /// The stem with its trailing digit run removed. Case-sensitive: `DSC_`
    /// and `dsc_` come from different sources.
    pub prefix: String,
    /// `None` when the stem ends in no digit, or in more than
    /// [`MAX_COUNTER_DIGITS`] of them.
    pub counter: Option<Counter>,
    /// Lower-cased extension, so `.JPG` and `.jpg` are one series.
    pub extension: String,
}

/// Splits a file name into series prefix, frame counter and extension.
///
/// The digit run is removed from the prefix even when it is too long to be
/// a counter, so timestamp-named phone shots still form one series and are
/// then compared on time alone.
pub fn parse_name(file_name: &str) -> ParsedName {
    let (stem, extension) = match file_name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem, ext.to_ascii_lowercase()),
        _ => (file_name, String::new()),
    };
    let digits = stem
        .bytes()
        .rev()
        .take_while(|b| b.is_ascii_digit())
        .count();
    let (prefix, run) = stem.split_at(stem.len() - digits);
    let counter = (1..=MAX_COUNTER_DIGITS)
        .contains(&digits)
        .then(|| run.parse().ok())
        .flatten()
        .map(|value| Counter { value, digits });
    ParsedName {
        prefix: prefix.to_string(),
        counter,
        extension,
    }
}

/// How far the counter moved forward from `a` to `b`; `None` when it did
/// not move forward.
///
/// Cameras count `0001..=9999` and then start again at `0001`, so when both
/// counters have the same width (three digits or more — an unpadded `9`
/// followed by `1` is not a wrap) a smaller value is read as a wrap around a
/// cycle of `10^width - 1`: `9999 -> 0001` is a step of one. A counter that
/// merely ran backwards therefore reads as a step of nearly the whole cycle,
/// which no caller accepts.
pub fn counter_step(a: Counter, b: Counter) -> Option<u64> {
    if b.value > a.value {
        return Some(b.value - a.value);
    }
    if b.value == a.value || a.digits != b.digits || a.digits < 3 {
        return None;
    }
    let cycle = 10u64.pow(a.digits as u32) - 1;
    // `b.value < a.value <= cycle`, so this cannot underflow.
    let step = cycle - a.value + b.value;
    (step > 0).then_some(step)
}

/// One library image as the detector sees it: no pixels, no I/O.
#[derive(Debug, Clone)]
pub struct Frame {
    /// The path string exactly as the webview sent it; echoed back so the
    /// overlay can match it against its own list.
    pub path: String,
    /// The image's folder — part of the series identity.
    pub folder: PathBuf,
    /// The file name, for ordering frames that share a timestamp.
    pub file_name: String,
    pub name: ParsedName,
    /// Capture-order clock, milliseconds since the Unix epoch (file mtime).
    pub time_ms: i64,
}

impl Frame {
    /// Builds a frame for `source` (the validated on-disk path behind the
    /// webview's `path`). `None` when the path has no file name.
    pub fn new(path: &str, source: &Path, time_ms: i64) -> Option<Self> {
        let file_name = source.file_name()?.to_string_lossy().into_owned();
        Some(Self {
            path: path.to_string(),
            folder: source.parent().unwrap_or(Path::new("")).to_path_buf(),
            name: parse_name(&file_name),
            file_name,
            time_ms,
        })
    }
}

/// Name order that reads digit runs as numbers, so `IMG_2` sorts before
/// `IMG_10`. Ties (`IMG_01` vs `IMG_1`) fall back to plain byte order, which
/// keeps the order total and stable.
pub fn compare_names(a: &str, b: &str) -> Ordering {
    let (x, y) = (a.as_bytes(), b.as_bytes());
    let (mut i, mut j) = (0, 0);
    while i < x.len() && j < y.len() {
        if x[i].is_ascii_digit() && y[j].is_ascii_digit() {
            let run = |s: &[u8], from: usize| {
                from + s[from..].iter().take_while(|c| c.is_ascii_digit()).count()
            };
            let (end_i, end_j) = (run(x, i), run(y, j));
            let significant = |s: &[u8]| {
                let zeros = s.iter().take_while(|&&c| c == b'0').count();
                s.len() - zeros
            };
            let (run_a, run_b) = (&x[i..end_i], &y[j..end_j]);
            let (sig_a, sig_b) = (significant(run_a), significant(run_b));
            let by_value = sig_a
                .cmp(&sig_b)
                .then_with(|| run_a[run_a.len() - sig_a..].cmp(&run_b[run_b.len() - sig_b..]));
            if by_value != Ordering::Equal {
                return by_value;
            }
            (i, j) = (end_i, end_j);
        } else if x[i] != y[j] {
            return x[i].cmp(&y[j]);
        } else {
            i += 1;
            j += 1;
        }
    }
    (x.len() - i).cmp(&(y.len() - j)).then_with(|| a.cmp(b))
}

/// Capture order: time, then numeric-aware name, then the full path so the
/// order is total even across folders.
fn capture_order(a: &Frame, b: &Frame) -> Ordering {
    a.time_ms
        .cmp(&b.time_ms)
        .then_with(|| compare_names(&a.file_name, &b.file_name))
        .then_with(|| a.path.cmp(&b.path))
}

/// What the clock and the frame counter say about two neighbouring frames
/// of one series, before any pixel is looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    /// Not the same burst.
    Split,
    /// The same burst unless pixels say otherwise; stays joined
    /// (unverified) when there are no pixels to ask.
    Joined,
    /// Consecutive counters but clocks too far apart (an upload-time
    /// mtime): the same burst **only** if pixels confirm it.
    NeedsPixels,
}

/// Classifies two neighbouring frames (`a` before `b` in capture order).
///
/// - Both names carry a counter: it must step forward by 1 to
///   [`MAX_COUNTER_STEP`] *and* the frames must be at most
///   [`MAX_FRAME_GAP_MS`] apart. A step of exactly one with clocks further
///   apart is [`Link::NeedsPixels`].
/// - Otherwise (either name has no counter): time alone.
pub fn link(a: &Frame, b: &Frame) -> Link {
    let close = a.time_ms.abs_diff(b.time_ms) <= MAX_FRAME_GAP_MS as u64;
    match (a.name.counter, b.name.counter) {
        (Some(ca), Some(cb)) => match counter_step(ca, cb) {
            Some(step) if close && step <= MAX_COUNTER_STEP => Link::Joined,
            Some(1) => Link::NeedsPixels,
            _ => Link::Split,
        },
        _ if close => Link::Joined,
        _ => Link::Split,
    }
}

/// Indexes into `frames`, one list per series (same folder, prefix and
/// extension), each in capture order.
pub fn order_series(frames: &[Frame]) -> Vec<Vec<usize>> {
    let mut series: HashMap<(&Path, &str, &str), Vec<usize>> = HashMap::new();
    for (index, frame) in frames.iter().enumerate() {
        series
            .entry((
                frame.folder.as_path(),
                frame.name.prefix.as_str(),
                frame.name.extension.as_str(),
            ))
            .or_default()
            .push(index);
    }
    let mut series: Vec<Vec<usize>> = series.into_values().collect();
    for members in &mut series {
        members.sort_by(|&a, &b| capture_order(&frames[a], &frames[b]));
        let mut start = 0;
        while start < members.len() {
            let time = frames[members[start]].time_ms;
            let tied = members[start..]
                .iter()
                .take_while(|&&m| frames[m].time_ms == time)
                .count();
            rotate_to_rollover(frames, &mut members[start..start + tied]);
            start += tied;
        }
    }
    series
}

/// Fixes the order of frames that share one timestamp across a counter
/// rollover. `tied` is in name order, which puts `0001` before `9999`; with
/// whole-second mtimes (FAT cards, EXIF-derived times) a burst shot across
/// the wrap would then never have `9999 -> 0001` as a neighbouring pair and
/// would fall apart. When the last counter wraps onto the first within
/// [`MAX_COUNTER_STEP`], the run is rotated to start after its largest
/// counter gap, which is where the shooting order really begins. Any other
/// tied run is left exactly as sorted.
fn rotate_to_rollover(frames: &[Frame], tied: &mut [usize]) {
    let counter = |m: usize| frames[m].name.counter;
    let (Some(&first), Some(&last)) = (tied.first(), tied.last()) else {
        return;
    };
    let wraps = matches!(
        (counter(last), counter(first)),
        (Some(a), Some(b)) if a.value > b.value
            && counter_step(a, b).is_some_and(|step| step <= MAX_COUNTER_STEP)
    );
    if !wraps {
        return;
    }
    let mut widest = (0u64, 0usize);
    for at in 1..tied.len() {
        let (Some(a), Some(b)) = (counter(tied[at - 1]), counter(tied[at])) else {
            return;
        };
        let gap = b.value.saturating_sub(a.value);
        if gap > widest.0 {
            widest = (gap, at);
        }
    }
    if widest.0 > MAX_COUNTER_STEP {
        tied.rotate_left(widest.1);
    }
}

/// The [`link`] between each neighbouring pair of one series (`members` in
/// capture order), with the bulk-copy guard applied: in a run of more than
/// [`MAX_UNVERIFIED_RUN`] frames chained by [`Link::Joined`], every such
/// link becomes [`Link::NeedsPixels`]. Entry `i` links `members[i]` to
/// `members[i + 1]`.
pub fn series_links(frames: &[Frame], members: &[usize]) -> Vec<Link> {
    let mut links: Vec<Link> = members
        .windows(2)
        .map(|pair| link(&frames[pair[0]], &frames[pair[1]]))
        .collect();
    let mut start = 0;
    while start < links.len() {
        let joined = links[start..]
            .iter()
            .take_while(|&&kind| kind == Link::Joined)
            .count();
        // `joined` links chain `joined + 1` frames.
        if joined + 1 > MAX_UNVERIFIED_RUN {
            links[start..start + joined].fill(Link::NeedsPixels);
        }
        start += joined.max(1);
    }
    links
}

/// The frames whose pixels can change the outcome: both ends of every pair
/// that is not already split. Everything else is never hashed, so a library
/// of unrelated single shots costs no thumbnail read at all.
pub fn frames_needing_pixels(frames: &[Frame], series: &[Vec<usize>]) -> Vec<usize> {
    let mut wanted = HashSet::new();
    for members in series {
        for pair in members.windows(2) {
            if link(&frames[pair[0]], &frames[pair[1]]) != Link::Split {
                wanted.extend([pair[0], pair[1]]);
            }
        }
    }
    let mut wanted: Vec<usize> = wanted.into_iter().collect();
    wanted.sort_unstable();
    wanted
}

/// A detected group as indexes into the `frames` slice, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BurstGroup {
    pub members: Vec<usize>,
    pub verified: bool,
}

/// Groups `frames` into bursts. `distance(a, b)` is the pixel check: the
/// hash distance between two frames (indexes into `frames`), or `None` when
/// either has no pixels on this device.
///
/// Walking each series in capture order, a frame joins the open group when
/// its link to the previous frame ([`series_links`]) is not a split and:
/// - pixels for the pair exist, its distance to the previous frame is at
///   most [`MAX_DISTANCE_TO_PREVIOUS`], and its distance to the group's
///   first frame is at most [`MAX_DISTANCE_TO_FIRST`] (skipped only if the
///   first frame has no pixels); or
/// - pixels for the pair are missing, the link is [`Link::Joined`], and the
///   same first-frame check passes (again skipped only when that pair has
///   no pixels either) — the group is then unverified. A
///   [`Link::NeedsPixels`] pair without pixels splits.
///
/// A group is closed at [`MAX_GROUP_FRAMES`]. Only groups of two or more
/// are returned, ordered by the capture order of their first frame; a frame
/// is in at most one group because every frame is in exactly one series and
/// the walk never revisits one.
pub fn group_frames(
    frames: &[Frame],
    distance: &dyn Fn(usize, usize) -> Option<u32>,
) -> Vec<BurstGroup> {
    let mut groups = Vec::new();
    for members in order_series(frames) {
        let mut open: Vec<usize> = Vec::new();
        let mut verified = true;
        let mut close = |open: &mut Vec<usize>, verified: &mut bool| {
            if open.len() >= 2 {
                groups.push(BurstGroup {
                    members: std::mem::take(open),
                    verified: *verified,
                });
            }
            open.clear();
            *verified = true;
        };
        let links = series_links(frames, &members);
        for (position, &index) in members.iter().enumerate() {
            let Some(&previous) = open.last() else {
                open.push(index);
                continue;
            };
            let kind = links[position - 1];
            let joins = kind != Link::Split
                && open.len() < MAX_GROUP_FRAMES
                && match distance(previous, index) {
                    Some(to_previous) => {
                        to_previous <= MAX_DISTANCE_TO_PREVIOUS
                            && distance(open[0], index)
                                .is_none_or(|to_first| to_first <= MAX_DISTANCE_TO_FIRST)
                    }
                    None => {
                        // No pixels for this pair, but the drift guard
                        // still applies when the first frame and this one
                        // both have them.
                        let joined = kind == Link::Joined
                            && distance(open[0], index)
                                .is_none_or(|to_first| to_first <= MAX_DISTANCE_TO_FIRST);
                        if joined {
                            verified = false;
                        }
                        joined
                    }
                };
            if !joins {
                close(&mut open, &mut verified);
            }
            open.push(index);
        }
        close(&mut open, &mut verified);
    }
    groups.sort_by(|a, b| capture_order(&frames[a.members[0]], &frames[b.members[0]]));
    groups
}

/// The hasher upstream's culling uses (`library/culling.rs`, private there):
/// double gradient over a 16×16 grid. Rebuilt here rather than shared so the
/// upstream file stays untouched; the distance thresholds above are on this
/// hash's scale.
fn hasher() -> Hasher {
    HasherConfig::new()
        .hash_alg(HashAlg::DoubleGradient)
        .hash_size(16, 16)
        .to_hasher()
}

/// Hashes one cached thumbnail's encoded bytes: decode, shrink to a fixed
/// greyscale square, perceptual hash. `None` when the bytes do not decode.
pub fn hash_thumbnail(encoded: &[u8]) -> Option<PixelHash> {
    hash_decoded(&hasher(), encoded)
}

fn hash_decoded(hasher: &Hasher, encoded: &[u8]) -> Option<PixelHash> {
    let image = image::load_from_memory(encoded).ok()?;
    let grey = image
        .resize_exact(
            HASH_INPUT_EDGE,
            HASH_INPUT_EDGE,
            image::imageops::FilterType::Triangle,
        )
        .into_luma8();
    Some(hasher.hash_image(&grey).as_bytes().to_vec())
}

/// The two bytes every complete JPEG ends with (the end-of-image marker).
const JPEG_END: [u8; 2] = [0xFF, 0xD9];

/// Reads a cached thumbnail, refusing anything that is not a small regular
/// file holding a whole JPEG.
///
/// "Whole" matters because the grid writes these files in place
/// (`fs::write`, and `fs::copy` for a stub's seeded thumbnail on Android)
/// while detection may be reading them, and a killed app or a full disk
/// leaves a cut-off file behind for good. The decoder accepts a cut-off
/// JPEG and fills in the missing rows, which hashes far from the real
/// picture and would split a burst. Both writers use the `image` encoder,
/// whose output always ends with [`JPEG_END`], so a file without it is
/// treated as not written yet: no pixels.
fn read_thumbnail(path: &Path) -> Option<Vec<u8>> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_THUMBNAIL_BYTES {
        return None;
    }
    let encoded = std::fs::read(path).ok()?;
    encoded.ends_with(&JPEG_END).then_some(encoded)
}

/// Hashes keyed by thumbnail cache key. The key already folds in the path,
/// the file's mtime, its adjustments and the render settings, and only a
/// whole thumbnail is hashed ([`read_thumbnail`]), so an entry does not
/// describe stale or half-written pixels. It exists because the overlay
/// gives up waiting after about a second and opens with single photos: the
/// first call on a large shoot may finish too late to be used, and this
/// makes the next open answer from memory instead of decoding every
/// thumbnail again.
static HASH_MEMO: Lazy<Mutex<HashMap<String, PixelHash>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

/// What upstream's EXIF sidecar lookup (`read_rrexif_sidecar`) would do for
/// one image, worked out without running it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExifLookup {
    /// It answers from a sidecar or the EXIF cache and touches nothing.
    Found,
    /// It finds nothing and touches nothing; upstream then parses the
    /// original itself.
    Missing,
    /// It would change a file beside the image.
    WouldWrite,
}

/// Predicts [`ExifLookup`] for `source` by reading only.
///
/// `read_rrexif_sidecar` is not a pure read, and it is what upstream's
/// camera lookup (`develop_defaults::camera_of`) calls for the cache key:
/// - it loads the `.rrdata` through `load_sidecar`, which rewrites a sidecar
///   it "heals" (an EXIF value over 500 bytes, a legacy `rating` inside
///   `adjustments`) and renames an unparseable one aside;
/// - failing that it migrates a legacy `.rrexif` into the EXIF cache and
///   deletes the file.
///
/// Opening Quick Cull must not do either, and upstream has no lookup that
/// skips them, so this mirrors its decisions step by step and reports
/// [`ExifLookup::WouldWrite`] wherever it would write.
///
/// `probe_cache` runs upstream's EXIF cache probe (`get_exif_from_rrcache`)
/// for real, which is the only way to tell [`ExifLookup::Found`] from
/// [`ExifLookup::Missing`] for an image whose EXIF is not in its `.rrdata`.
/// The probe never touches the library folder, but it is not free of side
/// effects: it drops an entry whose image has since changed, and upstream's
/// flush thread then rewrites that folder's JSON in the app cache directory.
/// So it is only run where the answer is needed (per-camera develop
/// defaults, where upstream runs the same probe anyway). Without it the
/// cache counts as a miss, which errs towards [`ExifLookup::WouldWrite`]
/// for an image that has both a cache entry and a legacy `.rrexif`.
fn exif_lookup(source: &Path, probe_cache: bool) -> ExifLookup {
    use crate::metadata::exif_processing::get_rrexif_path;
    use crate::metadata::sidecar::{ImageMetadata, get_primary_sidecar_path};

    let primary = get_primary_sidecar_path(source);
    if primary.exists() {
        // An unreadable sidecar is only logged upstream; an unparseable one
        // is quarantined.
        if let Ok(content) = std::fs::read_to_string(&primary) {
            let Ok(meta) = serde_json::from_str::<ImageMetadata>(&content) else {
                return ExifLookup::WouldWrite;
            };
            let bloated_exif = meta
                .exif
                .as_ref()
                .is_some_and(|exif| exif.values().any(|value| value.len() > 500));
            let legacy_rating = meta
                .adjustments
                .as_object()
                .is_some_and(|adjustments| adjustments.contains_key("rating"));
            if bloated_exif || legacy_rating {
                return ExifLookup::WouldWrite;
            }
            if meta.exif.is_some() {
                return ExifLookup::Found;
            }
        }
    }
    if probe_cache && crate::metadata::exif_cache::get_exif_from_rrcache(source).is_some() {
        return ExifLookup::Found;
    }
    let migrates_legacy = std::fs::read_to_string(get_rrexif_path(source))
        .ok()
        .is_some_and(|content| serde_json::from_str::<HashMap<String, String>>(&content).is_ok());
    if migrates_legacy {
        ExifLookup::WouldWrite
    } else {
        ExifLookup::Missing
    }
}

/// Whether computing the grid's cache key for `source` would read the
/// original or write beside it. Such a frame is reported as having no pixels
/// instead, because this module promises to do neither.
///
/// *Writing* does not depend on `settings`. Upstream's camera lookup heals
/// and migrates files as it reads (see [`exif_lookup`]), and whether it runs
/// is decided by upstream's own live copy of the develop defaults, which
/// `save_settings` replaces while a detection is still running on an older
/// `settings` snapshot, and which this module cannot read. So a frame whose
/// lookup would write is refused under every setting, not only when the
/// snapshot has per-camera rules.
///
/// *Reading the original* does depend on them. The key folds in the develop
/// defaults, and with per-camera rules configured upstream finds the camera
/// in the image's EXIF: from the EXIF sidecar or cache when there is one,
/// otherwise by mapping the original and parsing it (a 100 MP raw per frame,
/// for every frame of a numbered library). A stub with nothing to look up is
/// exempt: upstream does not read a zero-byte placeholder, and its seeded
/// thumbnail is the whole point. This half follows the snapshot, so a first
/// per-camera rule saved in the middle of a run can still make upstream
/// parse the EXIF of originals that run reaches afterwards; that is a read,
/// once per file, and the next run sees the rule.
pub fn cache_key_needs_original(
    source: &Path,
    settings: &crate::app::settings::AppSettings,
) -> bool {
    let defaults = &settings.develop_defaults;
    let per_camera = !defaults.cameras.is_empty()
        && (defaults.apply_to_non_raw || crate::decode::formats::is_raw_file(source));
    match exif_lookup(source, per_camera) {
        ExifLookup::Found => false,
        ExifLookup::WouldWrite => true,
        ExifLookup::Missing => {
            per_camera && std::fs::metadata(source).is_ok_and(|meta| meta.len() > 0)
        }
    }
}

/// The pixel source the command uses: the grid's on-disk thumbnail cache.
///
/// Looks the frame up under the same key the grid does (so an edited image
/// and a cloud stub's seeded thumbnail are both found), preferring the
/// small variant. It only reads: a frame whose thumbnail has not been
/// generated yet has no pixels, and is neither generated nor fetched here.
fn cached_thumbnail_hash(
    path: &str,
    cache_dir: &Path,
    settings: &crate::app::settings::AppSettings,
    hasher: &Hasher,
) -> Option<PixelHash> {
    if cache_key_needs_original(Path::new(path), settings) {
        return None;
    }
    let key = crate::library::thumbnails::get_cache_key_hash(path, settings)?;
    if let Some(hash) = HASH_MEMO.lock().ok()?.get(&key) {
        return Some(hash.clone());
    }
    let encoded = ["small", "medium"]
        .iter()
        .find_map(|variant| read_thumbnail(&cache_dir.join(format!("{key}_{variant}.jpg"))))?;
    let hash = hash_decoded(hasher, &encoded)?;
    if let Ok(mut memo) = HASH_MEMO.lock() {
        if memo.len() >= MAX_MEMO_ENTRIES {
            memo.clear();
        }
        memo.insert(key, hash.clone());
    }
    Some(hash)
}

/// [`cached_thumbnail_hash`] with a fresh hasher: the pixel source for one
/// path, exposed so the integration suite can prove the lookup uses the
/// grid's own cache key and file names.
pub fn thumbnail_cache_hash(
    path: &str,
    cache_dir: &Path,
    settings: &crate::app::settings::AppSettings,
) -> Option<PixelHash> {
    cached_thumbnail_hash(path, cache_dir, settings, &hasher())
}

/// Validates one webview path and stats it. `None` for anything that must
/// be left out of every group: a virtual copy, a video, a path that fails
/// [`crate::sync::cull::validate_image_path`], or a file with no mtime.
fn load_frame(path: &str) -> Option<(PathBuf, Frame)> {
    if path.contains("?vc=") || crate::decode::formats::is_video_file(path) {
        return None;
    }
    let (source, _) = crate::sync::cull::validate_image_path(path).ok()?;
    let modified = std::fs::metadata(&source).ok()?.modified().ok()?;
    let time_ms = match modified.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_millis()).ok()?,
        Err(before) => -i64::try_from(before.duration().as_millis()).ok()?,
    };
    let frame = Frame::new(path, &source, time_ms)?;
    Some((source, frame))
}

/// Group sizes as a short histogram for the log line.
fn size_distribution(groups: &[BurstGroup]) -> String {
    let buckets: [(&str, std::ops::RangeInclusive<usize>); 5] = [
        ("2", 2..=2),
        ("3-5", 3..=5),
        ("6-10", 6..=10),
        ("11-30", 11..=30),
        ("31+", 31..=usize::MAX),
    ];
    buckets
        .iter()
        .map(|(label, range)| {
            let count = groups
                .iter()
                .filter(|g| range.contains(&g.members.len()))
                .count();
            format!("{label}:{count}")
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Detects bursts among `paths`. `pixels(path)` supplies a frame's hash from
/// pixels already on the device, or `None`; it is only called for frames
/// that are part of a candidate pair, in parallel.
///
/// Errors only when the call is over [`MAX_BURST_PATHS`]. Unusable paths
/// are dropped, and a path sent twice is counted once, so every returned
/// path appears in exactly one group.
pub fn detect_bursts(
    paths: &[String],
    pixels: &(dyn Fn(&str) -> Option<PixelHash> + Sync),
) -> Result<Vec<CullBurst>, String> {
    if paths.len() > MAX_BURST_PATHS {
        return Err(format!("at most {MAX_BURST_PATHS} paths per call"));
    }
    let started = std::time::Instant::now();

    let loaded: Vec<(PathBuf, Frame)> = paths.par_iter().filter_map(|p| load_frame(p)).collect();
    let mut seen = HashSet::with_capacity(loaded.len());
    let frames: Vec<Frame> = loaded
        .into_iter()
        .filter_map(|(source, frame)| seen.insert(source).then_some(frame))
        .collect();

    let wanted = frames_needing_pixels(&frames, &order_series(&frames));
    let hashes: HashMap<usize, PixelHash> = wanted
        .par_iter()
        .filter_map(|&index| pixels(&frames[index].path).map(|hash| (index, hash)))
        .collect();
    let groups = group_frames(&frames, &|a, b| {
        hash_distance(hashes.get(&a)?, hashes.get(&b)?)
    });

    // Counts only: tuning the thresholds on a real shoot needs the shape of
    // the result, not the names of the user's files.
    log::info!(
        "quick cull bursts: {} paths, {} usable, {} hashed of {} wanted, {} groups ({} verified), \
         {} frames grouped, sizes [{}], {} ms",
        paths.len(),
        frames.len(),
        hashes.len(),
        wanted.len(),
        groups.len(),
        groups.iter().filter(|g| g.verified).count(),
        groups.iter().map(|g| g.members.len()).sum::<usize>(),
        size_distribution(&groups),
        started.elapsed().as_millis(),
    );

    Ok(groups
        .into_iter()
        .map(|group| CullBurst {
            paths: group
                .members
                .into_iter()
                .map(|index| frames[index].path.clone())
                .collect(),
            verified: group.verified,
        })
        .collect())
}

/// One detection at a time. The overlay stops waiting after about a second
/// but the blocking task runs on, so reopening Quick Cull a few times would
/// otherwise stack full passes on rayon's global pool (which thumbnail
/// generation shares), each decoding the same thumbnails. A later call waits
/// here and then answers from [`HASH_MEMO`].
static ONE_RUN: Mutex<()> = Mutex::new(());

/// Proposes burst groups for the library's image paths and changes nothing
/// in the library or the thumbnail cache. See the
/// module doc for the rules; the result is empty (never an error) when
/// nothing groups.
#[tauri::command]
pub async fn cull_bursts(
    paths: Vec<String>,
    app_handle: tauri::AppHandle,
) -> Result<Vec<CullBurst>, String> {
    if paths.len() > MAX_BURST_PATHS {
        return Err(format!("at most {MAX_BURST_PATHS} paths per call"));
    }
    // Resolved by hand rather than through `resolve_thumbnail_cache_dir`,
    // which creates the directory: this command creates nothing. No cache
    // directory simply means no pixels, so every group is unverified.
    let cache_dir = app_handle
        .path()
        .app_cache_dir()
        .ok()
        .map(|dir| dir.join("thumbnails"));
    tokio::task::spawn_blocking(move || {
        let _one_run = ONE_RUN.lock().unwrap_or_else(|e| e.into_inner());
        // Loaded only once this run is the one going, not while it queued
        // behind another: the snapshot decides what a cache key may read
        // ([`cache_key_needs_original`]), so it should be as fresh as the
        // run itself.
        let settings = crate::app::settings::load_settings(app_handle).unwrap_or_default();
        let hasher = hasher();
        detect_bursts(&paths, &|path| {
            cached_thumbnail_hash(path, cache_dir.as_deref()?, &settings, &hasher)
        })
    })
    .await
    .map_err(|e| e.to_string())?
}
