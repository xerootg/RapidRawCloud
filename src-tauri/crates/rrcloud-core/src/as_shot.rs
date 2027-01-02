//! The original's as-shot **exposure** a smart preview carries
//! (ARCHITECTURE.md §4.2 step 7, §4.4).
//!
//! The app renders every RAW with an exposure compensation it derives from
//! the original file (upstream `raw_processing::read_as_shot` →
//! `baseline_exposure::read`): the DNG `BaselineExposure` (+ `Offset`),
//! whether the data is scene-referred, and the camera's
//! highlight-preservation bias, read from the maker notes (Nikon Active
//! D-Lighting, Canon ALO/HTP, Fuji DR, Olympus gradation, Pentax DR
//! expansion). Highlight-preservation compensation is on by default.
//!
//! A proxy already carries what the as-shot *white balance* needs — the
//! original's `wb_coeffs` and color matrices (§4.2 step 7) — but not the
//! maker notes: decoded on its own it reports no highlight preservation, so
//! a stub edited through it rendered up to several stops away from its
//! original. Proxy generation therefore computes the original's exposure
//! here and stores it in the proxy as a [`AsShotExposure`] record, which the
//! app's proxy-mode as-shot reader takes in place of the proxy's own.
//!
//! **Parity by construction.** The computation is upstream's own
//! `src-tauri/src/decode/baseline_exposure.rs`, compiled into this crate verbatim
//! (`#[path]`, against the same rawler lineage) and fed exactly what
//! `read_as_shot` feeds it, rather than a port that could drift. Its one
//! app-crate import, `crate::app::settings::AppSettings` (used only by
//! `BaselineOptions::from_settings`, which this crate never calls), is met
//! by a field-only shim in `lib.rs`. If upstream gives the file another
//! app-crate import, this crate stops compiling until the shim covers it;
//! the worker image and the `rrcloud` CI path filter both name the file for
//! that reason.
//!
//! **Record** — IFD0 `DNGPrivateData` (tag 50740, BYTE), the DNG field a
//! writer uses for its own raw converter's data:
//!
//! | bytes | content |
//! |---|---|
//! | `0..14` | `RapidRawCloud\0` — the null-terminated creator id the DNG spec requires |
//! | `14` | record version, `1` |
//! | `15` | flags: bit 0 = `scene_referred`, bit 1 = explicit zero baseline |
//! | `16..20` | `dng_baseline`, f32 little-endian (EV); `0` = no tag |
//! | `20..24` | `highlight_preservation`, f32 little-endian (EV) |
//!
//! Upstream distinguishes "no DNG baseline tag" (`None`: a scene-referred
//! raw gets the user's default baseline) from a tag (`Some(v)`: `v`
//! replaces that default). On the wire `None` is written as `0.0` with no
//! extra flag, which is byte-identical to every record written before the
//! distinction existed, so older app builds keep reading new proxies and
//! new builds read old ones the way the old code rendered them. Only the
//! rare tag that is present and exactly `0.0` sets flag bit 1; an older
//! reader rejects that one record (unknown flag) and falls back to the
//! proxy's own exposure.
//!
//! A proxy without the record (generated before it existed) decodes to
//! `None`. The record is read back from synced, untrusted bytes, so
//! [`AsShotExposure::decode`] accepts only that exact layout with finite,
//! in-range values.

use std::ops::RangeInclusive;

use rawler::decoders::Decoder;
use rawler::rawimage::{RawImage, RawPhotometricInterpretation};

// Upstream's maker-note / baseline-exposure reader, verbatim. Only `read`
// and `RawExposure` are used here (`BaselineOptions` is the app's). Not
// formatted from here: the file is upstream's, in the app crate's edition
// 2024 style, which this edition-2021 crate's rustfmt would rewrite.
#[path = "../../../src/decode/baseline_exposure.rs"]
#[allow(dead_code)]
#[rustfmt::skip]
mod upstream;

/// The DNG spec's null-terminated creator id that opens a `DNGPrivateData`
/// payload.
const RECORD_CREATOR: &[u8] = b"RapidRawCloud\0";
/// Record layout version (see the module table).
const RECORD_VERSION: u8 = 1;
/// Creator id + version + flags + two f32s.
const RECORD_LEN: usize = RECORD_CREATOR.len() + 2 + 4 + 4;
const FLAG_SCENE_REFERRED: u8 = 0b1;
/// `dng_baseline` is `Some(0.0)`, not `None` (module docs).
const FLAG_ZERO_BASELINE: u8 = 0b10;
/// Upstream clamps highlight preservation to this range
/// (`HIGHLIGHT_BIAS_MIN..=HIGHLIGHT_BIAS_MAX`), so a record outside it was
/// not written by this module.
const HIGHLIGHT_PRESERVATION_RANGE: RangeInclusive<f32> = -1.0..=4.0;
/// `BaselineExposure` is a free SRATIONAL and real cameras stay within a few
/// EV; this only stops a hostile record from driving the render to a
/// degenerate exposure.
const DNG_BASELINE_RANGE: RangeInclusive<f32> = -16.0..=16.0;

/// The exposure half of upstream's `AsShot` (field for field its
/// `baseline_exposure::RawExposure`), as computed from an original RAW.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AsShotExposure {
    /// The data is scene-referred (not monochrome): upstream adds the
    /// user's baseline-exposure amount only when this is set.
    pub scene_referred: bool,
    /// DNG `BaselineExposure` + `BaselineExposureOffset` (EV); `None` when
    /// the original has neither tag.
    pub dng_baseline: Option<f32>,
    /// The camera's highlight-preservation bias from the maker notes (EV,
    /// upstream-clamped to `-1..=4`).
    pub highlight_preservation: f32,
}

impl AsShotExposure {
    /// Computes the original's exposure exactly as upstream `read_as_shot`
    /// does: same monochrome test on the decoded `RawImage`, then upstream's
    /// own `baseline_exposure::read` on the decoder and the original bytes.
    pub fn from_original(decoder: &dyn Decoder, raw_bytes: &[u8], raw_image: &RawImage) -> Self {
        let is_monochrome = raw_image.cpp == 1
            && !matches!(raw_image.photometric, RawPhotometricInterpretation::Cfa(_));
        let exposure = upstream::read(decoder, raw_bytes, is_monochrome);
        AsShotExposure {
            scene_referred: exposure.scene_referred,
            dng_baseline: exposure.dng_baseline,
            highlight_preservation: exposure.highlight_preservation,
        }
    }

    /// [`Self::from_original`] from the original's bytes alone, parsing
    /// metadata only (a dry-run `raw_image`, no pixel decode). `None` when
    /// rawler cannot read the file.
    pub fn from_original_bytes(raw_bytes: &[u8]) -> Option<Self> {
        let source = rawler::rawsource::RawSource::new_from_slice(raw_bytes);
        let decoder = rawler::get_decoder(&source).ok()?;
        let raw_image = decoder
            .raw_image(&source, &rawler::decoders::RawDecodeParams::default(), true)
            .ok()?;
        Some(Self::from_original(decoder.as_ref(), raw_bytes, &raw_image))
    }

    /// [`Self::from_original`] from a file on disk using a lazy mapping
    /// (`RawSource::new_lazy`: no populate, no full-file heap buffer), parsing
    /// metadata only. For DNG originals only IFD0 metadata pages are touched,
    /// so even `> 64 MiB` DNGs can verify an ambiguous legacy exposure record
    /// under Low-RAM mode without reading the entire file.
    pub fn from_original_path(path: &std::path::Path) -> Option<Self> {
        use rawler::decoders::{FormatHint, RawDecodeParams, WellKnownIFD};
        use rawler::tags::DngTag;

        std::panic::catch_unwind(|| {
            let source = rawler::rawsource::RawSource::new_lazy(path).ok()?;
            let decoder = rawler::get_decoder(&source).ok()?;
            let params = RawDecodeParams::default();
            let raw_image = decoder.raw_image(&source, &params, true).ok()?;
            let is_monochrome = raw_image.cpp == 1
                && !matches!(raw_image.photometric, RawPhotometricInterpretation::Cfa(_));
            if matches!(decoder.format_hint(), FormatHint::DNG) {
                let dng_baseline = decoder
                    .ifd(&source, &params, WellKnownIFD::Root)
                    .ok()
                    .flatten()
                    .and_then(|tags| {
                        [DngTag::BaselineExposure, DngTag::BaselineExposureOffset]
                            .into_iter()
                            .filter_map(|tag| tags.get_entry(tag)?.value.get_f32(0).ok().flatten())
                            .reduce(|total, value| total + value)
                    });
                return Some(AsShotExposure {
                    scene_referred: !is_monochrome,
                    dng_baseline,
                    highlight_preservation: 0.0,
                });
            }
            let bytes = source.as_vec().ok()?;
            Some(Self::from_original(decoder.as_ref(), &bytes, &raw_image))
        })
        .ok()
        .flatten()
    }

    /// A record that means "no DNG baseline tag" on a scene-referred
    /// original is byte-identical to a record written before upstream made
    /// the baseline optional for an original whose tag was present and
    /// exactly `0.0` (module docs). The two render differently, so such a
    /// record can only be trusted after checking the original.
    pub fn is_ambiguous_legacy(&self) -> bool {
        self.scene_referred && self.dng_baseline.is_none()
    }

    /// The `DNGPrivateData` payload for this record (module table).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(RECORD_LEN);
        out.extend_from_slice(RECORD_CREATOR);
        out.push(RECORD_VERSION);
        let mut flags = 0;
        if self.scene_referred {
            flags |= FLAG_SCENE_REFERRED;
        }
        if self.dng_baseline == Some(0.0) {
            flags |= FLAG_ZERO_BASELINE;
        }
        out.push(flags);
        out.extend_from_slice(&self.dng_baseline.unwrap_or(0.0).to_le_bytes());
        out.extend_from_slice(&self.highlight_preservation.to_le_bytes());
        out
    }

    /// Parses a `DNGPrivateData` payload written by [`Self::encode`]. `None`
    /// for anything else: another writer's private data, a different
    /// version or length, unknown flags, or a non-finite or out-of-range
    /// value.
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() != RECORD_LEN {
            return None;
        }
        let rest = data.strip_prefix(RECORD_CREATOR)?;
        let (&version, rest) = rest.split_first()?;
        let (&flags, rest) = rest.split_first()?;
        if version != RECORD_VERSION || flags & !(FLAG_SCENE_REFERRED | FLAG_ZERO_BASELINE) != 0 {
            return None;
        }
        let dng_baseline = f32::from_le_bytes(rest.get(0..4)?.try_into().ok()?);
        let highlight_preservation = f32::from_le_bytes(rest.get(4..8)?.try_into().ok()?);
        // `RangeInclusive::contains` is false for NaN, so this also rejects
        // non-finite values.
        if !DNG_BASELINE_RANGE.contains(&dng_baseline)
            || !HIGHLIGHT_PRESERVATION_RANGE.contains(&highlight_preservation)
        {
            return None;
        }
        let dng_baseline = if dng_baseline != 0.0 {
            Some(dng_baseline)
        } else if flags & FLAG_ZERO_BASELINE != 0 {
            Some(0.0)
        } else {
            None
        };
        Some(AsShotExposure {
            scene_referred: flags & FLAG_SCENE_REFERRED != 0,
            dng_baseline,
            highlight_preservation,
        })
    }
}

/// Whether a stored proxy's exposure record must be regenerated, given
/// the record it carries (`None`: no valid record) and, only consulted for
/// an [ambiguous](AsShotExposure::is_ambiguous_legacy) record, the
/// original's own exposure (`None`: unknown, keep the record).
pub fn record_is_stale(
    record: Option<AsShotExposure>,
    original: impl FnOnce() -> Option<AsShotExposure>,
) -> bool {
    match record {
        None => true,
        Some(r) if r.is_ambiguous_legacy() => original().is_some_and(|o| o != r),
        Some(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> AsShotExposure {
        AsShotExposure {
            scene_referred: true,
            dng_baseline: Some(-0.35),
            highlight_preservation: 0.66,
        }
    }

    #[test]
    fn record_round_trips() {
        for e in [
            sample(),
            AsShotExposure {
                scene_referred: false,
                dng_baseline: None,
                highlight_preservation: 0.0,
            },
            AsShotExposure {
                scene_referred: true,
                dng_baseline: Some(0.0),
                highlight_preservation: 0.0,
            },
            AsShotExposure {
                scene_referred: true,
                dng_baseline: Some(16.0),
                highlight_preservation: 4.0,
            },
        ] {
            let bytes = e.encode();
            assert_eq!(bytes.len(), RECORD_LEN);
            assert!(bytes.starts_with(b"RapidRawCloud\0"));
            assert_eq!(AsShotExposure::decode(&bytes), Some(e));
        }
    }

    /// Records written before upstream made the baseline optional stored
    /// "no tag" as `0.0` with no extra flag; they must still mean `None`,
    /// and a `None` record must stay byte-identical to them so older app
    /// builds keep reading it.
    #[test]
    fn none_baseline_is_wire_compatible_with_v1_records() {
        let none = AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.66,
        };
        let bytes = none.encode();
        assert_eq!(bytes[RECORD_CREATOR.len() + 1], FLAG_SCENE_REFERRED);
        assert_eq!(&bytes[16..20], &0.0f32.to_le_bytes());
        assert_eq!(AsShotExposure::decode(&bytes), Some(none));
    }

    /// A legacy record of a DNG whose `BaselineExposure` is present and
    /// exactly zero reads back as "no tag", which gives a scene-referred
    /// proxy the user's default baseline while the original renders at
    /// 0 EV. The refresh check must catch exactly that disagreement, and
    /// only consult the original for the ambiguous kind of record.
    #[test]
    fn legacy_zero_baseline_record_is_refreshed_from_the_original() {
        let legacy = AsShotExposure::decode(
            &AsShotExposure {
                scene_referred: true,
                dng_baseline: None,
                highlight_preservation: 0.0,
            }
            .encode(),
        );
        let original = AsShotExposure {
            scene_referred: true,
            dng_baseline: Some(0.0),
            highlight_preservation: 0.0,
        };
        assert!(record_is_stale(legacy, || Some(original)));
        // The same record for an original without the tag is correct.
        assert!(!record_is_stale(legacy, || legacy));
        // Unknown original: keep the record rather than churn.
        assert!(!record_is_stale(legacy, || None));
        // No record at all: always refresh.
        assert!(record_is_stale(None, || unreachable!()));
        // An unambiguous record never reads the original.
        assert!(!record_is_stale(Some(original), || unreachable!()));
        assert!(!record_is_stale(Some(sample()), || unreachable!()));
    }

    /// The record is read from synced bytes: every malformed or foreign
    /// payload must decode to `None`, never to a value the render would use.
    #[test]
    fn decode_rejects_foreign_or_malformed_payloads() {
        let good = sample().encode();

        // Another writer's private data (the spec's "Adobe\0MakN..." form).
        let mut adobe = b"Adobe\0MakN".to_vec();
        adobe.resize(RECORD_LEN, 0);
        assert_eq!(AsShotExposure::decode(&adobe), None);

        // Truncated and over-long payloads.
        assert_eq!(AsShotExposure::decode(&good[..RECORD_LEN - 1]), None);
        let mut long = good.clone();
        long.push(0);
        assert_eq!(AsShotExposure::decode(&long), None);
        assert_eq!(AsShotExposure::decode(&[]), None);

        // Unknown version and unknown flag bits.
        let mut version = good.clone();
        version[RECORD_CREATOR.len()] = 2;
        assert_eq!(AsShotExposure::decode(&version), None);
        let mut flags = good.clone();
        flags[RECORD_CREATOR.len() + 1] = 0b100;
        assert_eq!(AsShotExposure::decode(&flags), None);

        // Non-finite and out-of-range values.
        let at = |off: usize, v: f32| {
            let mut b = good.clone();
            let start = RECORD_CREATOR.len() + 2 + off;
            b[start..start + 4].copy_from_slice(&v.to_le_bytes());
            b
        };
        for v in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 16.5, -17.0] {
            assert_eq!(AsShotExposure::decode(&at(0, v)), None, "dng_baseline {v}");
        }
        for v in [f32::NAN, f32::INFINITY, 4.01, -1.5] {
            assert_eq!(
                AsShotExposure::decode(&at(4, v)),
                None,
                "highlight_preservation {v}"
            );
        }
    }
}
