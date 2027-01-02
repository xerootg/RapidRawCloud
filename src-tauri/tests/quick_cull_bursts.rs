//! Quick Cull burst detection (`sync::cull_burst`): series and counter
//! parsing, the time/counter candidate rules, the pixel check with its drift
//! guard, the group cap, and the untrusted-path handling of `detect_bursts`.
//!
//! The grouping rules are pure and are driven with hand-made frames and
//! hand-made hashes (a hash with `n` leading bits set, so the distance
//! between two of them is the difference of their `n`). The I/O half is
//! driven with tempdir files whose mtimes are set explicitly.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rapidraw_lib::sync::cull_burst::MAX_UNVERIFIED_RUN;
use rapidraw_lib::sync::cull_burst::{
    BurstGroup, Counter, CullBurst, Frame, Link, MAX_BURST_PATHS, MAX_DISTANCE_TO_FIRST,
    MAX_DISTANCE_TO_PREVIOUS, MAX_GROUP_FRAMES, PixelHash, compare_names, counter_step,
    detect_bursts, frames_needing_pixels, group_frames, hash_distance, hash_thumbnail, link,
    order_series, parse_name, series_links,
};

/// A 512-bit hash with its first `bits` bits set: `distance(bits(a),
/// bits(b)) == |a - b|`.
fn bits(bits: u32) -> PixelHash {
    (0..64u32)
        .map(|byte| {
            let set = bits.saturating_sub(byte * 8).min(8);
            if set == 8 { 0xff } else { (1u8 << set) - 1 }
        })
        .collect()
}

/// A frame in `/shoot` named `name`, taken `ms` milliseconds into the shoot.
fn frame(name: &str, ms: i64) -> Frame {
    let path = format!("/shoot/{name}");
    Frame::new(&path, Path::new(&path), 1_700_000_000_000 + ms).expect("frame")
}

/// Groups `frames` with per-frame hashes (`None` = no pixels on device) and
/// returns each group as its file names plus the verified flag.
fn grouped(frames: &[Frame], hashes: &[Option<PixelHash>]) -> Vec<(Vec<String>, bool)> {
    assert_eq!(frames.len(), hashes.len());
    let groups = group_frames(frames, &|a, b| {
        hash_distance(hashes[a].as_ref()?, hashes[b].as_ref()?)
    });
    groups
        .into_iter()
        .map(|BurstGroup { members, verified }| {
            (
                members
                    .into_iter()
                    .map(|i| frames[i].file_name.clone())
                    .collect(),
                verified,
            )
        })
        .collect()
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

/// `n` copies of the same hash: every pair passes the pixel check.
fn same(n: usize) -> Vec<Option<PixelHash>> {
    vec![Some(bits(0)); n]
}

// ---------------------------------------------------------------------------
// Name parsing: series prefix, counter, extension
// ---------------------------------------------------------------------------

#[test]
fn parse_name_splits_prefix_counter_and_extension() {
    let p = parse_name("DSC_0042.NEF");
    assert_eq!(p.prefix, "DSC_");
    assert_eq!(
        p.counter,
        Some(Counter {
            value: 42,
            digits: 4
        })
    );
    assert_eq!(p.extension, "nef", "extension is case-insensitive");

    // All digits: empty prefix, still a counter.
    let p = parse_name("0007.jpg");
    assert_eq!(
        (p.prefix.as_str(), p.counter.map(|c| c.value)),
        ("", Some(7))
    );

    // No trailing digit: no counter, whole stem is the prefix.
    let p = parse_name("sunset-final.jpg");
    assert_eq!((p.prefix.as_str(), p.counter), ("sunset-final", None));

    // Only the *trailing* run is the counter.
    let p = parse_name("2026-01-01_trip_12.jpeg");
    assert_eq!(
        (p.prefix.as_str(), p.counter.map(|c| c.value)),
        ("2026-01-01_trip_", Some(12))
    );

    // A timestamp-length run is not a frame counter, but is still removed
    // from the prefix so the shots share a series.
    let p = parse_name("PXL_20260101_120000123.jpg");
    assert_eq!((p.prefix.as_str(), p.counter), ("PXL_20260101_", None));

    // No extension at all.
    let p = parse_name("IMG_0001");
    assert_eq!(
        (p.prefix.as_str(), p.extension.as_str()),
        ("IMG_", ""),
        "a name without a dot has no extension"
    );
}

#[test]
fn counter_step_counts_forward_and_wraps_at_rollover() {
    let c = |value, digits| Counter { value, digits };
    assert_eq!(counter_step(c(41, 4), c(42, 4)), Some(1));
    assert_eq!(counter_step(c(41, 4), c(44, 4)), Some(3));
    assert_eq!(counter_step(c(42, 4), c(42, 4)), None, "no step");
    // One back is the long way round the cycle: far past any accepted step.
    assert_eq!(counter_step(c(42, 4), c(41, 4)), Some(9998));
    assert_eq!(counter_step(c(42, 2), c(41, 2)), None, "backwards");
    // 9999 -> 0001 is the camera's rollover: a step of one.
    assert_eq!(counter_step(c(9999, 4), c(1, 4)), Some(1));
    assert_eq!(counter_step(c(9998, 4), c(1, 4)), Some(2));
    assert_eq!(counter_step(c(99_999, 5), c(1, 5)), Some(1));
    // Not a rollover: different widths, or an unpadded short counter.
    assert_eq!(counter_step(c(9999, 4), c(1, 1)), None);
    assert_eq!(counter_step(c(9, 1), c(1, 1)), None);
    // Far from the wrap point a smaller value is just an unrelated file.
    assert_eq!(counter_step(c(5000, 4), c(1, 4)), Some(5000));
}

#[test]
fn rollover_frames_stay_one_burst() {
    let frames = [
        frame("DSC_9998.NEF", 0),
        frame("DSC_9999.NEF", 100),
        frame("DSC_0001.NEF", 200),
        frame("DSC_0002.NEF", 300),
    ];
    assert_eq!(
        grouped(&frames, &same(4)),
        vec![(
            names(&[
                "DSC_9998.NEF",
                "DSC_9999.NEF",
                "DSC_0001.NEF",
                "DSC_0002.NEF"
            ]),
            true
        )]
    );
}

#[test]
fn names_order_numerically() {
    use std::cmp::Ordering::*;
    assert_eq!(compare_names("IMG_9.jpg", "IMG_10.jpg"), Less);
    assert_eq!(compare_names("IMG_10.jpg", "IMG_9.jpg"), Greater);
    assert_eq!(compare_names("IMG_0010.jpg", "IMG_0009.jpg"), Greater);
    assert_eq!(compare_names("a.jpg", "b.jpg"), Less);
    assert_eq!(compare_names("IMG_1.jpg", "IMG_1.jpg"), Equal);
    // Same value, different padding: still a total order.
    assert_ne!(compare_names("IMG_01.jpg", "IMG_1.jpg"), Equal);

    // Frames written within one mtime tick: only a numeric order keeps
    // 9, 10, 11 adjacent (byte order would give 10, 11, 9).
    let frames = [
        frame("IMG_10.jpg", 0),
        frame("IMG_9.jpg", 0),
        frame("IMG_11.jpg", 0),
    ];
    assert_eq!(
        grouped(&frames, &same(3)),
        vec![(names(&["IMG_9.jpg", "IMG_10.jpg", "IMG_11.jpg"]), true)]
    );
}

// ---------------------------------------------------------------------------
// Series: folder + prefix + extension
// ---------------------------------------------------------------------------

#[test]
fn only_frames_of_one_series_group() {
    let other_folder = {
        let path = "/other/DSC_0003.NEF";
        Frame::new(path, Path::new(path), 1_700_000_000_200).unwrap()
    };
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.nef", 100), // same series: extension case differs
        other_folder,               // different folder
        frame("DSC_0004.JPG", 300), // different extension
        frame("IMG_0005.NEF", 400), // different prefix
    ];
    assert_eq!(order_series(&frames).len(), 4);
    assert_eq!(
        grouped(&frames, &same(5)),
        vec![(names(&["DSC_0001.NEF", "DSC_0002.nef"]), true)]
    );
}

// ---------------------------------------------------------------------------
// Candidate rules: time gap and counter step
// ---------------------------------------------------------------------------

#[test]
fn time_gap_splits_a_series() {
    // 0002 -> 0003 is 3.001 s: one millisecond over the limit. Distinct
    // pixels across the gap, as on a real shoot, so the consecutive counter
    // cannot rescue the pair.
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 3_000), // exactly at the limit: still joined
        frame("DSC_0003.NEF", 6_001),
        frame("DSC_0004.NEF", 6_500),
    ];
    assert_eq!(link(&frames[0], &frames[1]), Link::Joined);
    assert_eq!(link(&frames[1], &frames[2]), Link::NeedsPixels);
    let hashes = [
        Some(bits(0)),
        Some(bits(0)),
        Some(bits(200)),
        Some(bits(200)),
    ];
    assert_eq!(
        grouped(&frames, &hashes),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), true),
            (names(&["DSC_0003.NEF", "DSC_0004.NEF"]), true),
        ]
    );
}

#[test]
fn counter_must_step_forward_by_one_to_three() {
    let a = frame("DSC_0010.NEF", 0);
    assert_eq!(link(&a, &frame("DSC_0011.NEF", 100)), Link::Joined);
    assert_eq!(link(&a, &frame("DSC_0013.NEF", 100)), Link::Joined);
    assert_eq!(link(&a, &frame("DSC_0014.NEF", 100)), Link::Split);
    // Counter running backwards in time order is not a burst.
    assert_eq!(link(&frame("DSC_0011.NEF", 0), &a), Link::Split);
    // A step of two or three is never rescued by pixels when the clocks
    // are far apart: only an exactly consecutive counter is.
    assert_eq!(link(&a, &frame("DSC_0012.NEF", 60_000)), Link::Split);

    let frames = [
        frame("DSC_0010.NEF", 0),
        frame("DSC_0011.NEF", 100),
        frame("DSC_0015.NEF", 200), // step of four: split even 100 ms later
        frame("DSC_0016.NEF", 300),
    ];
    assert_eq!(
        grouped(&frames, &same(4)),
        vec![
            (names(&["DSC_0010.NEF", "DSC_0011.NEF"]), true),
            (names(&["DSC_0015.NEF", "DSC_0016.NEF"]), true),
        ]
    );
}

#[test]
fn names_without_a_counter_group_on_time_alone() {
    // Timestamp-named phone shots: the trailing run is too long to be a
    // counter and steps by hundreds, which must not split them.
    let frames = [
        frame("PXL_20260101_120000100.jpg", 0),
        frame("PXL_20260101_120000450.jpg", 350),
        frame("PXL_20260101_120000800.jpg", 700),
        frame("PXL_20260101_120009000.jpg", 8_900), // 8.2 s later
    ];
    assert_eq!(link(&frames[0], &frames[1]), Link::Joined);
    assert_eq!(
        link(&frames[2], &frames[3]),
        Link::Split,
        "no counter: a far-apart pair is never a pixel candidate"
    );
    assert_eq!(
        grouped(&frames, &same(4)),
        vec![(
            names(&[
                "PXL_20260101_120000100.jpg",
                "PXL_20260101_120000450.jpg",
                "PXL_20260101_120000800.jpg"
            ]),
            true
        )]
    );

    // No digits at all.
    let plain = [frame("a.jpg", 0), frame("a.jpeg", 100)];
    assert!(grouped(&plain, &same(2)).is_empty(), "different extension");
}

#[test]
fn upload_time_mtimes_group_only_when_pixels_confirm() {
    // Consecutive counters, but the clocks are an hour apart — what an
    // upload-time mtime looks like.
    let frames = [frame("DSC_0001.NEF", 0), frame("DSC_0002.NEF", 3_600_000)];
    assert_eq!(link(&frames[0], &frames[1]), Link::NeedsPixels);

    // No pixels: never an unverified group.
    assert!(grouped(&frames, &[None, None]).is_empty());
    assert!(grouped(&frames, &[Some(bits(0)), None]).is_empty());
    // Pixels differ: split.
    assert!(grouped(&frames, &[Some(bits(0)), Some(bits(100))]).is_empty());
    // Pixels agree: a verified group.
    assert_eq!(
        grouped(&frames, &[Some(bits(0)), Some(bits(5))]),
        vec![(names(&["DSC_0001.NEF", "DSC_0002.NEF"]), true)]
    );
}

// ---------------------------------------------------------------------------
// Pixel check: distance to previous, drift guard, missing pixels
// ---------------------------------------------------------------------------

#[test]
fn pixel_difference_splits_a_time_candidate() {
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0003.NEF", 200),
        frame("DSC_0004.NEF", 300),
    ];
    let at = MAX_DISTANCE_TO_PREVIOUS;
    // Exactly at the threshold stays; one past it splits.
    let hashes = [
        Some(bits(0)),
        Some(bits(at)),
        Some(bits(2 * at + 1)),
        Some(bits(2 * at + 1)),
    ];
    assert_eq!(
        grouped(&frames, &hashes),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), true),
            (names(&["DSC_0003.NEF", "DSC_0004.NEF"]), true),
        ]
    );
}

#[test]
fn drift_guard_splits_a_slow_pan() {
    // Each frame is 20 from its neighbour (well inside the previous-frame
    // threshold), so only the distance to the group's first frame can split.
    const { assert!(20 <= MAX_DISTANCE_TO_PREVIOUS && 40 > MAX_DISTANCE_TO_FIRST) };
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0003.NEF", 200),
        frame("DSC_0004.NEF", 300),
        frame("DSC_0005.NEF", 400),
    ];
    let hashes = [
        Some(bits(0)),
        Some(bits(20)),
        Some(bits(40)), // 20 from previous, 40 from first: drifted
        Some(bits(60)),
        Some(bits(80)), // 40 from the second group's first frame
    ];
    assert_eq!(
        grouped(&frames, &hashes),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), true),
            (names(&["DSC_0003.NEF", "DSC_0004.NEF"]), true),
        ]
    );
}

#[test]
fn missing_pixels_keep_the_pair_but_mark_the_group_unverified() {
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0003.NEF", 200),
    ];
    // All pixels present and alike: verified.
    assert_eq!(
        grouped(&frames, &same(3)),
        vec![(
            names(&["DSC_0001.NEF", "DSC_0002.NEF", "DSC_0003.NEF"]),
            true
        )]
    );
    // One frame without pixels: still one group, but not verified.
    assert_eq!(
        grouped(&frames, &[Some(bits(0)), Some(bits(0)), None]),
        vec![(
            names(&["DSC_0001.NEF", "DSC_0002.NEF", "DSC_0003.NEF"]),
            false
        )]
    );
    // No pixels anywhere: grouped on name and time only.
    assert_eq!(
        grouped(&frames, &[None, None, None]),
        vec![(
            names(&["DSC_0001.NEF", "DSC_0002.NEF", "DSC_0003.NEF"]),
            false
        )]
    );
    // The unverified flag belongs to its own group, not the next one.
    let two = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0010.NEF", 200),
        frame("DSC_0011.NEF", 300),
    ];
    assert_eq!(
        grouped(&two, &[None, None, Some(bits(0)), Some(bits(0))]),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), false),
            (names(&["DSC_0010.NEF", "DSC_0011.NEF"]), true),
        ]
    );
}

#[test]
fn drift_guard_still_applies_across_a_frame_without_pixels() {
    // The middle frame has no pixels, so neither of its pairs can be
    // checked, but the first and third frames can: a completely different
    // picture must not ride into the group on the gap.
    const { assert!(200 > MAX_DISTANCE_TO_FIRST) };
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0003.NEF", 200),
        frame("DSC_0004.NEF", 300),
    ];
    assert_eq!(
        grouped(
            &frames,
            &[Some(bits(0)), None, Some(bits(200)), Some(bits(200))]
        ),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), false),
            (names(&["DSC_0003.NEF", "DSC_0004.NEF"]), true),
        ]
    );
    // Inside the drift threshold the gap is bridged as before, unverified.
    const { assert!(20 <= MAX_DISTANCE_TO_FIRST) };
    assert_eq!(
        grouped(&frames[..3], &[Some(bits(0)), None, Some(bits(20))]),
        vec![(
            names(&["DSC_0001.NEF", "DSC_0002.NEF", "DSC_0003.NEF"]),
            false
        )]
    );
}

#[test]
fn rollover_frames_with_one_shared_mtime_stay_one_burst() {
    // Whole-second mtimes: name order alone would put 0001 before 9999 and
    // the wrap would never be a neighbouring pair.
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 0),
        frame("DSC_9998.NEF", 0),
        frame("DSC_9999.NEF", 0),
    ];
    assert_eq!(
        grouped(&frames, &same(4)),
        vec![(
            names(&[
                "DSC_9998.NEF",
                "DSC_9999.NEF",
                "DSC_0001.NEF",
                "DSC_0002.NEF"
            ]),
            true
        )]
    );
    // No wrap between the ends: a tied run keeps its name order, and the
    // far-apart counters split as before.
    let apart = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 0),
        frame("DSC_5000.NEF", 0),
        frame("DSC_5001.NEF", 0),
    ];
    assert_eq!(
        grouped(&apart, &same(4)),
        vec![
            (names(&["DSC_0001.NEF", "DSC_0002.NEF"]), true),
            (names(&["DSC_5000.NEF", "DSC_5001.NEF"]), true),
        ]
    );
}

#[test]
fn copy_time_mtimes_do_not_merge_an_import_without_pixels() {
    // A card imported with `fs::copy`: 500 unrelated shots, consecutive
    // counters, mtimes a few milliseconds apart (the copy time).
    let frames: Vec<Frame> = (0..500)
        .map(|i| frame(&format!("DSC_{:04}.NEF", i + 1), i as i64 * 4))
        .collect();
    let members: Vec<usize> = (0..frames.len()).collect();
    assert!(
        series_links(&frames, &members)
            .iter()
            .all(|&kind| kind == Link::NeedsPixels),
        "a time-joined run this long needs pixel confirmation"
    );
    // No thumbnails cached yet: nothing groups.
    assert_eq!(grouped(&frames, &vec![None; 500]), vec![]);
    // Pixels that differ split it too; only pixels that agree group frames.
    let mut hashes: Vec<Option<PixelHash>> = vec![None; 500];
    hashes[10] = Some(bits(0));
    hashes[11] = Some(bits(3));
    hashes[12] = Some(bits(200));
    assert_eq!(
        grouped(&frames, &hashes),
        vec![(names(&["DSC_0011.NEF", "DSC_0012.NEF"]), true)]
    );

    // A run at the limit is still an ordinary (unverified) burst; one frame
    // more is not.
    let run = |n: usize| -> Vec<Frame> {
        (0..n)
            .map(|i| frame(&format!("DSC_{:04}.NEF", i + 1), i as i64 * 100))
            .collect()
    };
    let at_limit = grouped(&run(MAX_UNVERIFIED_RUN), &vec![None; MAX_UNVERIFIED_RUN]);
    assert_eq!(at_limit.len(), 1);
    assert_eq!(at_limit[0].0.len(), MAX_UNVERIFIED_RUN);
    assert!(!at_limit[0].1);
    assert_eq!(
        grouped(
            &run(MAX_UNVERIFIED_RUN + 1),
            &vec![None; MAX_UNVERIFIED_RUN + 1]
        ),
        vec![]
    );
}

#[test]
fn hash_distance_is_hamming_and_refuses_mismatched_lengths() {
    assert_eq!(hash_distance(&bits(0), &bits(0)), Some(0));
    assert_eq!(hash_distance(&bits(7), &bits(45)), Some(38));
    assert_eq!(hash_distance(&[0xff], &[0x0f]), Some(4));
    assert_eq!(hash_distance(&[0xff], &[0xff, 0x00]), None);
}

// ---------------------------------------------------------------------------
// Bounds: group cap, hashing only candidates
// ---------------------------------------------------------------------------

#[test]
fn a_group_is_capped_and_the_run_continues_in_the_next() {
    let total = 2 * MAX_GROUP_FRAMES + 50;
    let frames: Vec<Frame> = (0..total)
        .map(|i| frame(&format!("DSC_{:04}.NEF", i + 1), i as i64 * 50))
        .collect();
    let groups = group_frames(&frames, &|_, _| Some(0));
    let sizes: Vec<usize> = groups.iter().map(|g| g.members.len()).collect();
    assert_eq!(sizes, vec![MAX_GROUP_FRAMES, MAX_GROUP_FRAMES, 50]);
    // Every frame exactly once, in capture order across the groups.
    let flat: Vec<usize> = groups.into_iter().flat_map(|g| g.members).collect();
    assert_eq!(flat, (0..total).collect::<Vec<_>>());
}

#[test]
fn only_candidate_frames_are_hashed() {
    let frames = [
        frame("DSC_0001.NEF", 0),
        frame("DSC_0002.NEF", 100),
        frame("DSC_0050.NEF", 60_000), // alone
        frame("IMG_0001.jpg", 100),    // alone in its series
    ];
    let series = order_series(&frames);
    assert_eq!(frames_needing_pixels(&frames, &series), vec![0, 1]);
}

// ---------------------------------------------------------------------------
// I/O half: real files, real mtimes, untrusted paths
// ---------------------------------------------------------------------------

fn jpeg(pixel: impl Fn(u32, u32) -> u8) -> Vec<u8> {
    let img = image::GrayImage::from_fn(96, 64, |x, y| image::Luma([pixel(x, y)]));
    let mut out = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, 90)
        .encode_image(&img)
        .expect("encode");
    out
}

/// Writes an image file whose mtime is `ms` milliseconds into the shoot.
fn image_at(dir: &Path, name: &str, ms: u64) -> String {
    let path: PathBuf = dir.join(name);
    fs::write(&path, jpeg(|x, _| x as u8)).expect("write image");
    let when = UNIX_EPOCH + Duration::from_millis(1_700_000_000_000 + ms);
    fs::File::options()
        .write(true)
        .open(&path)
        .and_then(|f| f.set_modified(when))
        .expect("set mtime");
    path.to_string_lossy().into_owned()
}

fn no_pixels(_: &str) -> Option<PixelHash> {
    None
}

#[test]
fn detect_groups_real_files_by_mtime_in_capture_order() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    // Two bursts and a loner, handed over newest first as the overlay does.
    let late_b = image_at(d, "DSC_0021.jpg", 60_200);
    let late_a = image_at(d, "DSC_0020.jpg", 60_000);
    let loner = image_at(d, "DSC_0010.jpg", 30_000);
    let early_c = image_at(d, "DSC_0003.jpg", 400);
    let early_b = image_at(d, "DSC_0002.jpg", 200);
    let early_a = image_at(d, "DSC_0001.jpg", 0);
    let input = vec![
        late_b.clone(),
        late_a.clone(),
        loner.clone(),
        early_c.clone(),
        early_b.clone(),
        early_a.clone(),
    ];

    let bursts = detect_bursts(&input, &no_pixels).expect("detect");
    assert_eq!(
        bursts,
        vec![
            CullBurst {
                paths: vec![early_a.clone(), early_b.clone(), early_c.clone()],
                verified: false,
            },
            CullBurst {
                paths: vec![late_a.clone(), late_b.clone()],
                verified: false,
            },
        ],
        "oldest first inside a group, groups by their first frame, loner left out"
    );

    // With pixels: verified, and a differing frame is split off.
    let hashes: HashMap<&str, PixelHash> = HashMap::from([
        (early_a.as_str(), bits(0)),
        (early_b.as_str(), bits(3)),
        (early_c.as_str(), bits(150)),
        (late_a.as_str(), bits(0)),
        (late_b.as_str(), bits(1)),
    ]);
    let bursts = detect_bursts(&input, &|p| hashes.get(p).cloned()).expect("detect");
    assert_eq!(
        bursts,
        vec![
            CullBurst {
                paths: vec![early_a, early_b],
                verified: true,
            },
            CullBurst {
                paths: vec![late_a, late_b],
                verified: true,
            },
        ]
    );
}

#[test]
fn detect_ignores_invalid_virtual_copy_and_video_paths() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let a = image_at(d, "DSC_0001.jpg", 0);
    let b = image_at(d, "DSC_0002.jpg", 100);
    let c = image_at(d, "DSC_0003.jpg", 200);
    let clip = d.join("DSC_0004.mp4");
    fs::write(&clip, b"not really a video").unwrap();
    fs::write(d.join("DSC_0005.txt"), b"x").unwrap();
    fs::create_dir(d.join("DSC_0006.jpg")).unwrap();
    let ds = d.to_string_lossy();

    let input = vec![
        a.clone(),
        format!("{b}?vc=ab12cd"), // a virtual copy of a burst frame: left out
        c.clone(),
        clip.to_string_lossy().into_owned(),    // video
        format!("{ds}/DSC_0005.txt"),           // not an image
        format!("{ds}/DSC_0006.jpg"),           // a directory
        format!("{ds}/DSC_0007.jpg"),           // missing
        format!("{ds}/../{}/DSC_0002.jpg", ds), // parent component
        "DSC_0002.jpg".to_string(),             // relative
        format!("{b}?vc=../../x"),              // hostile vc id
        String::new(),
        a.clone(), // sent twice: counted once
    ];
    let bursts = detect_bursts(&input, &no_pixels).expect("bad paths never fail the call");
    assert_eq!(
        bursts,
        vec![CullBurst {
            paths: vec![a.clone(), c.clone()],
            verified: false,
        }],
        "0001 and 0003 are a step of two apart; 0002 was only offered as a virtual copy"
    );

    // Nothing usable at all is an empty answer, not an error.
    assert_eq!(
        detect_bursts(&[format!("{ds}/nope.jpg")], &no_pixels),
        Ok(vec![])
    );
    assert_eq!(detect_bursts(&[], &no_pixels), Ok(vec![]));
}

#[test]
fn detect_refuses_more_than_the_path_cap() {
    let too_many = vec!["/nowhere/a.jpg".to_string(); MAX_BURST_PATHS + 1];
    assert!(detect_bursts(&too_many, &no_pixels).is_err());
    let at_cap = vec!["/nowhere/a.jpg".to_string(); MAX_BURST_PATHS];
    assert_eq!(detect_bursts(&at_cap, &no_pixels), Ok(vec![]));
}

#[test]
fn detect_writes_nothing_next_to_the_images() {
    let dir = tempfile::tempdir().unwrap();
    let a = image_at(dir.path(), "DSC_0001.jpg", 0);
    let b = image_at(dir.path(), "DSC_0002.jpg", 100);
    let before: Vec<_> = listing(dir.path());
    assert_eq!(detect_bursts(&[a, b], &no_pixels).unwrap().len(), 1);
    assert_eq!(
        listing(dir.path()),
        before,
        "read-only: no sidecar, no mtime change"
    );
}

fn listing(dir: &Path) -> Vec<(String, u64, SystemTime)> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let meta = e.metadata().unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                meta.len(),
                meta.modified().unwrap(),
            )
        })
        .collect();
    entries.sort();
    entries
}

/// Leaves the sidecar the grid leaves after making a thumbnail: EXIF stored,
/// no adjustments.
fn store_exif(image: &str) {
    fs::write(
        format!("{image}.rrdata"),
        r#"{"exif":{"Make":"NIKON CORPORATION","Model":"NIKON Z 8"}}"#,
    )
    .unwrap();
}

#[test]
fn pixels_come_from_the_grids_thumbnail_cache_and_nowhere_else() {
    use rapidraw_lib::sync::cull_burst::thumbnail_cache_hash;
    use rapidraw_lib::sync::{AppSettings, compute_thumbnail_cache_hash};

    let library = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let settings = AppSettings::default();
    let cached = image_at(library.path(), "DSC_0001.jpg", 0);
    let medium_only = image_at(library.path(), "DSC_0002.jpg", 100);
    let uncached = image_at(library.path(), "DSC_0003.jpg", 200);
    // The grid stores a frame's EXIF when it makes the thumbnail; a frame
    // without it would be refused (see the cache-key test below).
    for path in [&cached, &medium_only, &uncached] {
        store_exif(path);
    }

    // Plant thumbnails under the key the grid itself computes for an
    // unedited image (a sidecar with EXIF and no adjustments).
    let thumb = jpeg(|x, y| if (x / 24 + y / 16) % 2 == 0 { 220 } else { 40 });
    let key = |path: &str| compute_thumbnail_cache_hash(path, b"null", &settings).expect("key");
    let small = cache.path().join(format!("{}_small.jpg", key(&cached)));
    fs::write(&small, &thumb).unwrap();
    fs::write(
        cache
            .path()
            .join(format!("{}_medium.jpg", key(&medium_only))),
        &thumb,
    )
    .unwrap();

    let expected = hash_thumbnail(&thumb);
    assert!(expected.is_some());
    assert_eq!(
        thumbnail_cache_hash(&cached, cache.path(), &settings),
        expected
    );
    assert_eq!(
        thumbnail_cache_hash(&medium_only, cache.path(), &settings),
        expected,
        "falls back to the medium variant"
    );
    // No cached thumbnail: no pixels, and nothing is generated to make some
    // (the original on disk is a perfectly decodable JPEG).
    assert_eq!(
        thumbnail_cache_hash(&uncached, cache.path(), &settings),
        None
    );
    assert_eq!(fs::read_dir(cache.path()).unwrap().count(), 2);

    // An undecodable or empty cache file is "no pixels", not an error. A new
    // mtime gives the image a new cache key, so the in-process memo of the
    // good hash above cannot answer for it.
    let touched = image_at(library.path(), "DSC_0001.jpg", 5_000);
    store_exif(&touched);
    fs::write(
        cache.path().join(format!("{}_small.jpg", key(&touched))),
        b"not a jpeg",
    )
    .unwrap();
    assert_eq!(
        thumbnail_cache_hash(&touched, cache.path(), &settings),
        None
    );
}

/// The grid writes thumbnails in place, so detection can read one that is
/// only partly on disk. The decoder accepts a cut-off JPEG, and its hash is
/// far from the real picture's; it must count as "no pixels" and must not be
/// remembered, or the burst stays split for the rest of the session.
#[test]
fn a_partly_written_thumbnail_is_no_pixels_and_is_not_remembered() {
    use rapidraw_lib::sync::cull_burst::thumbnail_cache_hash;
    use rapidraw_lib::sync::{AppSettings, compute_thumbnail_cache_hash};

    let library = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let settings = AppSettings::default();
    let image = image_at(library.path(), "DSC_0001.jpg", 0);
    store_exif(&image);
    let key = compute_thumbnail_cache_hash(&image, b"null", &settings).expect("key");
    let small = cache.path().join(format!("{key}_small.jpg"));

    let img = image::GrayImage::from_fn(480, 320, |x, y| {
        image::Luma([if (x / 60 + y / 40) % 2 == 0 { 220 } else { 40 }])
    });
    let mut thumb = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut thumb, 90)
        .encode_image(&img)
        .expect("encode");
    assert!(thumb.ends_with(&[0xFF, 0xD9]), "encoder ends with EOI");

    // Half the file, as a reader sees it in the middle of the grid's write.
    fs::write(&small, &thumb[..thumb.len() / 2]).unwrap();
    assert_eq!(thumbnail_cache_hash(&image, cache.path(), &settings), None);

    // The write finishes under the same key: the real hash, not a memo of
    // the half picture.
    fs::write(&small, &thumb).unwrap();
    let whole = hash_thumbnail(&thumb);
    assert!(whole.is_some());
    assert_eq!(thumbnail_cache_hash(&image, cache.path(), &settings), whole);
}

#[test]
fn a_cache_key_that_needs_the_original_means_no_pixels() {
    use rapidraw_lib::sync::cull_burst::{cache_key_needs_original, thumbnail_cache_hash};
    use rapidraw_lib::sync::{AppSettings, compute_thumbnail_cache_hash};

    let library = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let plain = AppSettings::default();
    // Per-camera develop defaults that also apply to non-raw files: the
    // grid's cache key now depends on the camera model in the image's EXIF.
    let mut json = serde_json::to_value(&plain).unwrap();
    json["developDefaults"] = serde_json::json!({
        "applyToNonRaw": true,
        "cameras": [{ "make": "NIKON CORPORATION", "model": "NIKON Z 8" }],
    });
    let per_camera: AppSettings = serde_json::from_value(json).unwrap();

    let image = image_at(library.path(), "DSC_0001.jpg", 0);
    let thumb = jpeg(|x, y| if (x / 24 + y / 16) % 2 == 0 { 220 } else { 40 });
    for adjustments in [&[][..], b"null"] {
        for settings in [&plain, &per_camera] {
            let key = compute_thumbnail_cache_hash(&image, adjustments, settings).expect("key");
            fs::write(cache.path().join(format!("{key}_small.jpg")), &thumb).unwrap();
        }
    }

    // No stored EXIF beside the image: if per-camera rules are live, finding
    // the camera means opening the original. Whether they are live is
    // upstream's own state (a rule can be saved while detection runs on an
    // older snapshot), so the frame has no pixels under either snapshot.
    for settings in [&plain, &per_camera] {
        assert!(cache_key_needs_original(Path::new(&image), settings));
        assert_eq!(thumbnail_cache_hash(&image, cache.path(), settings), None);
    }
    // With the EXIF the grid stores when it makes a thumbnail, the lookup is
    // a plain sidecar read and the frame has its pixels.
    store_exif(&image);
    for settings in [&plain, &per_camera] {
        assert!(!cache_key_needs_original(Path::new(&image), settings));
        assert!(thumbnail_cache_hash(&image, cache.path(), settings).is_some());
    }
    // A zero-byte stub is never read by upstream either, so it is exempt.
    let stub = library.path().join("DSC_0002.jpg");
    fs::write(&stub, b"").unwrap();
    assert!(!cache_key_needs_original(&stub, &per_camera));
}

/// Every file in `dir` with its bytes, by name.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    entries.sort();
    entries
}

#[test]
fn per_camera_defaults_never_heal_migrate_or_quarantine_a_sidecar() {
    use rapidraw_lib::sync::cull_burst::{cache_key_needs_original, thumbnail_cache_hash};
    use rapidraw_lib::sync::{AppSettings, compute_thumbnail_cache_hash};

    let library = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    // Per-camera develop defaults: the cache key now wants the camera, and
    // upstream's lookup for it rewrites, renames and deletes sidecars.
    let mut json = serde_json::to_value(AppSettings::default()).unwrap();
    json["developDefaults"] = serde_json::json!({
        "applyToNonRaw": true,
        "cameras": [{ "make": "NIKON CORPORATION", "model": "NIKON Z 8" }],
    });
    let per_camera: AppSettings = serde_json::from_value(json).unwrap();
    // The write guard must not depend on the settings snapshot: upstream
    // decides from its own live develop defaults, which can gain a
    // per-camera rule while a detection holds an older snapshot.
    let plain = AppSettings::default();
    let dir = library.path();
    let sidecar = |image: &str, extension: &str, content: &str| {
        fs::write(format!("{image}.{extension}"), content).unwrap();
    };
    let camera = r#""Make":"NIKON CORPORATION","Model":"NIKON Z 8""#;

    // A sidecar upstream would "heal" by truncating a long EXIF value.
    let bloated = image_at(dir, "DSC_0001.jpg", 0);
    let long = "x".repeat(600);
    sidecar(
        &bloated,
        "rrdata",
        &format!(r#"{{"exif":{{{camera},"MakerNote":"{long}"}}}}"#),
    );
    // One it would heal by dropping a legacy rating from the adjustments.
    let rated = image_at(dir, "DSC_0002.jpg", 100);
    sidecar(
        &rated,
        "rrdata",
        &format!(r#"{{"adjustments":{{"rating":3}},"exif":{{{camera}}}}}"#),
    );
    // One it cannot parse and would rename aside.
    let corrupt = image_at(dir, "DSC_0003.jpg", 200);
    sidecar(&corrupt, "rrdata", "{ not json");
    // A legacy EXIF sidecar it would migrate into its cache and delete.
    let legacy = image_at(dir, "DSC_0004.jpg", 300);
    sidecar(&legacy, "rrexif", &format!("{{{camera}}}"));
    // The same beside a cloud stub, which is otherwise exempt.
    let stub = dir.join("DSC_0005.jpg").to_string_lossy().into_owned();
    fs::write(&stub, b"").unwrap();
    sidecar(&stub, "rrexif", &format!("{{{camera}}}"));
    // A clean sidecar with EXIF: a plain read, so this frame keeps pixels.
    let clean = image_at(dir, "DSC_0006.jpg", 500);
    sidecar(&clean, "rrdata", &format!(r#"{{"exif":{{{camera}}}}}"#));

    let thumb = jpeg(|x, y| if (x / 24 + y / 16) % 2 == 0 { 220 } else { 40 });
    let key = compute_thumbnail_cache_hash(&clean, b"null", &per_camera).expect("key");
    fs::write(cache.path().join(format!("{key}_small.jpg")), &thumb).unwrap();

    let before = contents(dir);
    assert_eq!(before.len(), 12);
    let pixels = |path: &str| thumbnail_cache_hash(path, cache.path(), &per_camera);
    let unsafe_frames = [&bloated, &rated, &corrupt, &legacy, &stub];
    let all: Vec<String> = unsafe_frames
        .iter()
        .map(|path| path.to_string())
        .chain([clean.clone()])
        .collect();
    detect_bursts(&all, &pixels).unwrap();
    let stale_pixels = |path: &str| thumbnail_cache_hash(path, cache.path(), &plain);
    detect_bursts(&all, &stale_pixels).unwrap();
    for path in unsafe_frames {
        assert!(cache_key_needs_original(Path::new(path), &per_camera));
        assert_eq!(pixels(path), None, "{path}: no pixels rather than a write");
        assert!(
            cache_key_needs_original(Path::new(path), &plain),
            "{path}: refused without per-camera rules in the snapshot too"
        );
        assert_eq!(stale_pixels(path), None);
    }
    assert!(!cache_key_needs_original(Path::new(&clean), &per_camera));
    assert_eq!(pixels(&clean), hash_thumbnail(&thumb));

    assert!(
        contents(dir) == before,
        "detection changed, renamed or removed a file beside the photos"
    );
}

#[test]
fn burst_serializes_to_the_contract_shape() {
    let burst = CullBurst {
        paths: vec!["/a/1.jpg".into(), "/a/2.jpg".into()],
        verified: true,
    };
    assert_eq!(
        serde_json::to_value(&burst).unwrap(),
        serde_json::json!({ "paths": ["/a/1.jpg", "/a/2.jpg"], "verified": true })
    );
}

// ---------------------------------------------------------------------------
// The real hash: thumbnails of one scene are close, different scenes are not
// ---------------------------------------------------------------------------

#[test]
fn thumbnail_hash_separates_different_pictures() {
    let scene = |shift: u32| {
        jpeg(move |x, y| {
            let (x, y) = (x + shift, y);
            if (x / 24 + y / 16) % 2 == 0 { 220 } else { 40 }
        })
    };
    let other = jpeg(|x, y| ((x * 2 + y * 3) % 256) as u8);

    let a = hash_thumbnail(&scene(0)).expect("hash");
    let again = hash_thumbnail(&scene(0)).expect("hash");
    let nudged = hash_thumbnail(&scene(1)).expect("hash");
    let different = hash_thumbnail(&other).expect("hash");

    assert_eq!(hash_distance(&a, &again), Some(0), "deterministic");
    let near = hash_distance(&a, &nudged).unwrap();
    let far = hash_distance(&a, &different).unwrap();
    assert!(
        near <= MAX_DISTANCE_TO_PREVIOUS,
        "a one-pixel nudge stays in the burst (distance {near})"
    );
    assert!(
        far > MAX_DISTANCE_TO_FIRST,
        "a different picture is split off (distance {far})"
    );
    assert!(hash_thumbnail(b"not an image").is_none());
}
