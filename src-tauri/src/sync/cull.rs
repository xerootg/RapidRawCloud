//! Quick Cull backend: the two commands the swipe-to-cull overlay needs.
//!
//! Lives under `sync/` because that is where the fork's additive app code
//! goes (root `CLAUDE.md` rule 1), but it is **not** sync-gated: culling is
//! a library feature that works on a build without the `sync` feature too.
//! Only the stub/proxy branches go through the always-compiled
//! `sync::hooks` shims, which are identity passes when sync is off.
//!
//! **Data model.** Quick Cull stores no new field. A decision is
//! upstream's own metadata: *keep* = `rating = max(rating, 3)` with any
//! Reject cleared, *archive* = `flag = Reject`. The frontend computes the
//! target `{rating, flag}` (and keeps the pre-swipe snapshot for undo) and
//! sends exact values here, so keep, archive and undo are all one shape.
//! Both fields are written in **one** `update_sidecar` so the pair can
//! never interleave with an AI-tagging read-modify-write (rule 2). The
//! flag reaches other devices because §2.5 now projects it.
//!
//! **Bandwidth.** 100 MP raws are the norm for this feature's user, so
//! [`preview_jpeg`] never downloads an original unless asked with
//! [`PreviewLevel::Full`] — the frontend sends that only after an explicit
//! "Load full" tap. [`PreviewLevel::Local`] uses only bytes already on the
//! device (the original's embedded JPEG when local, or the locally cached §4.4
//! proxy DNG for a stub) and, when a cloud stub has no local proxy, fetches
//! only the small bucket `_medium.jpg` thumbnail (~50 KB, never the original).
//!
//! **Untrusted input (rule 5).** Paths come from the webview. Every path is
//! required to be absolute, free of `..`, an existing regular file with a
//! supported image extension, and any `?vc=` virtual-copy id must be a
//! short alphanumeric token, before a sidecar is touched or a byte read.

use std::collections::HashMap;
use std::io::Cursor;
use std::path::{Component, Path, PathBuf};

use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader};
use rayon::prelude::*;
use serde::Deserialize;

use crate::metadata::sidecar::ImageFlag;

/// Most entries one `cull_apply` call may carry. A group approval in
/// group mode is the largest legitimate batch; a 500-frame burst is far
/// below this, and the cap bounds the work a hostile webview can queue.
pub const MAX_APPLY_ENTRIES: usize = 5_000;

/// Long-edge cap of an encoded preview. Above any embedded camera JPEG
/// (a 100 MP frame is ~12 300 px, but its embedded preview is usually
/// ≤ 8 256 px), and keeps the JPEG we ship over IPC to tens of MB.
pub const MAX_PREVIEW_EDGE: u32 = 8_192;

/// Largest original we will read into memory for a preview. 100 MP
/// lossless raws are ~200 MB; this leaves headroom while refusing a
/// pathological file.
pub const MAX_SOURCE_BYTES: u64 = 1024 * 1024 * 1024;

/// One decision to write: exact target values, not a delta.
#[derive(Debug, Clone, Deserialize)]
pub struct CullEntry {
    pub path: String,
    pub rating: u8,
    #[serde(default)]
    pub flag: Option<ImageFlag>,
}

/// How far [`preview_jpeg`] may go to find pixels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PreviewLevel {
    /// Local original/proxy preview, or a stub's small `_medium.jpg` cloud
    /// thumbnail — never downloads a full original.
    Local,
    /// Hydrate a stub's original first (explicit user request only).
    Full,
}

/// Validates a webview-supplied (possibly virtual) image path and returns
/// `(source_path, sidecar_path)`. See the module doc for the rules.
pub fn validate_image_path(virtual_path: &str) -> Result<(PathBuf, PathBuf), String> {
    if virtual_path.is_empty() || virtual_path.len() > 4096 || virtual_path.contains('\0') {
        return Err("invalid path".into());
    }
    if let Some((_, id)) = virtual_path.rsplit_once("?vc=")
        && (id.is_empty() || id.len() > 32 || !id.chars().all(|c| c.is_ascii_alphanumeric()))
    {
        return Err("invalid virtual copy id".into());
    }
    let (source, sidecar) = crate::library::sidecars::parse_virtual_path(virtual_path);
    if !source.is_absolute() {
        return Err("path must be absolute".into());
    }
    // Checked on the raw string: `Path::components` silently drops interior
    // `.` segments, so it cannot see them.
    if source
        .to_string_lossy()
        .split(['/', '\\'])
        .any(|seg| seg == "." || seg == "..")
        || source
            .components()
            .any(|c| matches!(c, Component::ParentDir))
    {
        return Err("path must not contain '.' or '..' components".into());
    }
    if !crate::decode::formats::is_supported_image_file(&source) {
        return Err("not a supported image".into());
    }
    let meta = std::fs::symlink_metadata(&source).map_err(|_| "no such image".to_string())?;
    if !meta.is_file() {
        return Err("not a regular file".into());
    }
    if sidecar.parent() != source.parent() {
        return Err("sidecar outside the image's directory".into());
    }
    Ok((source, sidecar))
}

/// Writes every entry's `{rating, flag}` atomically per image. All paths
/// are validated before any write, so a single bad path rejects the whole
/// batch (a group approval is all-or-nothing from the user's view).
/// Returns the paths that failed to write (I/O), which the frontend rolls
/// back optimistically.
pub fn apply_entries(
    entries: &[CullEntry],
    xmp: Option<bool>, // Some(create_if_missing) when XMP mirroring is on
) -> Result<Vec<String>, String> {
    if entries.len() > MAX_APPLY_ENTRIES {
        return Err(format!("at most {MAX_APPLY_ENTRIES} entries per call"));
    }
    let mut validated = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.rating > 5 {
            return Err(format!("rating {} out of range 0..=5", entry.rating));
        }
        let (source, sidecar) = validate_image_path(&entry.path)?;
        validated.push((entry, source, sidecar));
    }
    let failed = validated
        .par_iter()
        .filter_map(|(entry, source, sidecar)| {
            let result = crate::metadata::sidecar::update_sidecar(sidecar, source, |m| {
                m.rating = entry.rating;
                m.flag = entry.flag;
            });
            match result {
                Ok(metadata) => {
                    if let Some(create_if_missing) = xmp {
                        crate::metadata::xmp::sync_metadata_to_xmp(
                            source,
                            sidecar,
                            &metadata,
                            create_if_missing,
                        );
                    }
                    None
                }
                Err(e) => {
                    log::error!("quick cull: failed to update {}: {e}", entry.path);
                    Some(entry.path.clone())
                }
            }
        })
        .collect();
    Ok(failed)
}

/// Browser-decodable non-raw formats whose original bytes are returned
/// as-is (the webview applies EXIF orientation itself).
fn is_browser_native(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
        matches!(
            e.to_ascii_lowercase().as_str(),
            "jpg" | "jpeg" | "png" | "webp" | "avif"
        )
    })
}

fn read_bounded(path: &Path) -> Result<Vec<u8>, String> {
    let len = std::fs::metadata(path).map_err(|e| e.to_string())?.len();
    if len == 0 {
        return Err("empty file".into());
    }
    if len > MAX_SOURCE_BYTES {
        return Err("file too large to preview".into());
    }
    std::fs::read(path).map_err(|e| e.to_string())
}

fn read_bounded_proxy(handle: &crate::sync::hooks::ProxyHandle) -> Result<Vec<u8>, String> {
    if let Some(file) = handle._open_file.as_deref() {
        use std::io::{Read, Seek, SeekFrom};
        let len = file.metadata().map_err(|e| e.to_string())?.len();
        if len == 0 {
            return Err("empty file".into());
        }
        if len > MAX_SOURCE_BYTES {
            return Err("file too large to preview".into());
        }
        if let Ok(mut dup) = file.try_clone()
            && dup.seek(SeekFrom::Start(0)).is_ok()
        {
            let mut buf = Vec::with_capacity(len as usize);
            if (&mut dup)
                .take(MAX_SOURCE_BYTES.saturating_add(1))
                .read_to_end(&mut buf)
                .is_ok()
                && !buf.is_empty()
                && (buf.len() as u64) <= MAX_SOURCE_BYTES
            {
                return Ok(buf);
            }
        }
    }
    read_bounded(&handle.dng_path)
}

/// Maximum edge and decoded byte allocation for an embedded preview extracted
/// from a cached `.pxy.dng` smart preview (`<= 2560 px`) vs a local RAW file.
const MAX_PROXY_EMBEDDED_EDGE: u32 = 2_560;
const MAX_PROXY_EMBEDDED_ALLOC_BYTES: u64 = 32 * 1024 * 1024;
const MAX_RAW_EMBEDDED_EDGE: u32 = 16_384;
const MAX_RAW_EMBEDDED_ALLOC_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug)]
enum EmbeddedPreviewOutcome {
    Decoded(DynamicImage),
    LimitExceeded,
    NotFound,
}

/// Returns `true` when `buf` starts with a JPEG stream whose first `SOFn`
/// marker is a lossless JPEG frame (`SOF3` `0xC3`, `SOF7` `0xC7`, `SOF11`
/// `0xCB`, `SOF15` `0xCF`), such as a DNG `LinearRaw` strip.
fn is_lossless_jpeg_stream(buf: &[u8]) -> bool {
    if buf.len() < 4 || buf[0] != 0xFF || buf[1] != 0xD8 {
        return false;
    }
    let mut i = 2usize;
    while i + 1 < buf.len() {
        if buf[i] != 0xFF {
            i += 1;
            continue;
        }
        while i < buf.len() && buf[i] == 0xFF {
            i += 1;
        }
        if i >= buf.len() {
            return false;
        }
        let marker = buf[i];
        i += 1;
        if marker == 0x00 || marker == 0x01 || (0xD0..=0xD8).contains(&marker) {
            continue;
        }
        if marker == 0xD9 || marker == 0xDA {
            return false;
        }
        let Some(seg_bytes) = buf.get(i..i + 2).and_then(|s| <[u8; 2]>::try_from(s).ok()) else {
            return false;
        };
        let seg_len = u16::from_be_bytes(seg_bytes) as usize;
        if seg_len < 2 || i + seg_len > buf.len() {
            return false;
        }
        if (0xC0..=0xCF).contains(&marker) && !matches!(marker, 0xC4 | 0xC8 | 0xCC) {
            return matches!(marker, 0xC3 | 0xC7 | 0xCB | 0xCF);
        }
        i += seg_len;
    }
    false
}

/// Validates a lossy JPEG `SOFn` segment payload starting at `payload` (right
/// after the `0xFF <marker>` bytes), matching `zune-jpeg`'s `parse_start_of_frame`
/// invariants and returning `(width, height, components, seg_len)`.
fn parse_lossy_sof_payload(marker: u8, payload: &[u8]) -> Option<(u32, u32, u8, usize)> {
    if !(0xC0..=0xCF).contains(&marker)
        || matches!(marker, 0xC3 | 0xC4 | 0xC7 | 0xC8 | 0xCB | 0xCC | 0xCF)
    {
        return None;
    }
    let seg_bytes: [u8; 2] = payload.get(..2)?.try_into().ok()?;
    let seg_len = u16::from_be_bytes(seg_bytes) as usize;
    if seg_len < 11 || payload.len() < seg_len {
        return None;
    }
    let precision = payload[2];
    let h = u16::from_be_bytes([payload[3], payload[4]]) as u32;
    let w = u16::from_be_bytes([payload[5], payload[6]]) as u32;
    let comps = payload[7];
    if !matches!(precision, 8 | 12)
        || !(1..=4).contains(&comps)
        || seg_len != 8 + 3 * (comps as usize)
    {
        return None;
    }
    let mut seen_ids = [0u8; 4];
    for c in 0..(comps as usize) {
        let base = 8 + c * 3;
        let id = payload[base];
        let samp = payload[base + 1];
        let qt = payload[base + 2];
        let h_samp = samp >> 4;
        let v_samp = samp & 0x0F;
        if !(1..=4).contains(&h_samp)
            || !(1..=4).contains(&v_samp)
            || qt >= 4
            || seen_ids[..c].contains(&id)
        {
            return None;
        }
        seen_ids[c] = id;
    }
    Some((w, h, comps, seg_len))
}

/// Parses a lossy JPEG stream's `SOFn` header (`0xC0..=0xCF` excluding `DHT`
/// `0xC4`, `JPG` `0xC8`, `DAC` `0xCC`, and lossless DNG raw strips `SOF3`
/// `0xC3` / `0xC7` / `0xCB` / `0xCF`), returning `(width, height, components)`
/// without allocating pixel buffers. Follows `zune-jpeg`'s inter-marker byte
/// synchronization so extra fill/stuffing bytes between headers cannot bypass
/// the pre-decode check.
fn lossy_jpeg_sof_dimensions(buf: &[u8]) -> Option<(u32, u32, u8)> {
    if buf.len() < 4 || buf[0] != 0xFF || buf[1] != 0xD8 {
        return None;
    }
    let mut i = 2usize;
    while i + 1 < buf.len() {
        if buf[i] != 0xFF {
            i += 1;
            continue;
        }
        while i < buf.len() && buf[i] == 0xFF {
            i += 1;
        }
        if i >= buf.len() {
            return None;
        }
        let marker = buf[i];
        i += 1;
        if marker == 0x00 || marker == 0x01 || (0xD0..=0xD8).contains(&marker) {
            continue;
        }
        if marker == 0xD9 || marker == 0xDA {
            return None;
        }
        let seg_bytes: [u8; 2] = buf.get(i..i + 2)?.try_into().ok()?;
        let seg_len = u16::from_be_bytes(seg_bytes) as usize;
        if seg_len < 2 || i + seg_len > buf.len() {
            return None;
        }
        if (0xC0..=0xCF).contains(&marker) && !matches!(marker, 0xC4 | 0xC8 | 0xCC) {
            let (w, h, comps, _) = parse_lossy_sof_payload(marker, &buf[i..])?;
            return Some((w, h, comps));
        }
        i += seg_len;
    }
    None
}

fn decode_jpeg_bounded(bytes: &[u8], max_edge: u32, max_alloc: u64) -> EmbeddedPreviewOutcome {
    if is_lossless_jpeg_stream(bytes) {
        return EmbeddedPreviewOutcome::NotFound;
    }
    if let Some((w, h, comps)) = lossy_jpeg_sof_dimensions(bytes) {
        let est_bytes = u64::from(w)
            .saturating_mul(u64::from(h))
            .saturating_mul(u64::from(comps.max(3)));
        if w == 0 || h == 0 || w > max_edge || h > max_edge || est_bytes > max_alloc {
            return EmbeddedPreviewOutcome::LimitExceeded;
        }
    }

    let mut limits = image::Limits::default();
    limits.max_image_width = Some(max_edge);
    limits.max_image_height = Some(max_edge);
    limits.max_alloc = Some(max_alloc);

    let mut reader = ImageReader::with_format(Cursor::new(bytes), ImageFormat::Jpeg);
    reader.limits(limits.clone());
    let decoder = match reader.into_decoder() {
        Ok(dec) => dec,
        Err(image::ImageError::Limits(_)) => return EmbeddedPreviewOutcome::LimitExceeded,
        Err(_) => return EmbeddedPreviewOutcome::NotFound,
    };
    let (w, h) = decoder.dimensions();
    if w == 0 || h == 0 || w > max_edge || h > max_edge {
        return EmbeddedPreviewOutcome::LimitExceeded;
    }
    if limits.reserve(decoder.total_bytes()).is_err() {
        return EmbeddedPreviewOutcome::LimitExceeded;
    }
    match DynamicImage::from_decoder(decoder) {
        Ok(img) => EmbeddedPreviewOutcome::Decoded(img),
        Err(image::ImageError::Limits(_)) => EmbeddedPreviewOutcome::LimitExceeded,
        Err(_) => EmbeddedPreviewOutcome::NotFound,
    }
}

fn bounded_tiff_embedded_preview(
    buf: &[u8],
    max_edge: u32,
    max_alloc: u64,
) -> EmbeddedPreviewOutcome {
    let le = match buf.get(..4) {
        Some([0x49, 0x49, 0x2A, 0x00])
        | Some([0x49, 0x49, 0x55, 0x00])
        | Some([0x49, 0x49, 0x52, 0x4F])
        | Some([0x49, 0x49, 0x52, 0x53]) => true,
        Some([0x4D, 0x4D, 0x00, 0x2A]) => false,
        _ => return EmbeddedPreviewOutcome::NotFound,
    };
    let rd16 = |o: usize| -> Option<u64> {
        let b: [u8; 2] = buf.get(o..o + 2)?.try_into().ok()?;
        Some(if le {
            u16::from_le_bytes(b)
        } else {
            u16::from_be_bytes(b)
        } as u64)
    };
    let rd32 = |o: usize| -> Option<u64> {
        let b: [u8; 4] = buf.get(o..o + 4)?.try_into().ok()?;
        Some(if le {
            u32::from_le_bytes(b)
        } else {
            u32::from_be_bytes(b)
        } as u64)
    };
    let rd_scalar = |entry_off: usize| -> Option<u64> {
        let ty = rd16(entry_off + 2)?;
        let count = rd32(entry_off + 4)?;
        if count != 1 {
            return None;
        }
        match ty {
            3 => rd16(entry_off + 8),
            4 | 13 => rd32(entry_off + 8),
            _ => None,
        }
    };

    let Some(root_ifd) = rd32(4) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let mut candidates: Vec<(u64, u64)> = Vec::new();
    let mut queue: Vec<u64> = vec![root_ifd];
    let mut seen = HashMap::new();
    let mut saw_limit_exceeded = false;

    while let Some(ifd) = queue.pop() {
        if ifd == 0 || seen.insert(ifd, ()).is_some() {
            continue;
        }
        if seen.len() > 64 {
            return EmbeddedPreviewOutcome::LimitExceeded;
        }
        let Some(n) = rd16(ifd as usize) else {
            continue;
        };

        let mut subfile_type: u64 = 0;
        let mut width: Option<u64> = None;
        let mut height: Option<u64> = None;
        let mut bps: u64 = 8;
        let mut spp: u64 = 3;
        let mut compression: u64 = 0;
        let mut strip: Option<(u64, u64)> = None;
        let mut old_jpeg: Option<(u64, u64)> = None;

        let rd_first = |entry_off: usize| -> Option<u64> {
            let ty = rd16(entry_off + 2)?;
            let count = rd32(entry_off + 4)?;
            if count == 0 {
                return None;
            }
            match ty {
                3 if count <= 2 => rd16(entry_off + 8),
                3 => rd16(rd32(entry_off + 8)? as usize),
                4 | 13 if count == 1 => rd32(entry_off + 8),
                4 | 13 => rd32(rd32(entry_off + 8)? as usize),
                _ => None,
            }
        };

        for i in 0..n {
            let e = ifd as usize + 2 + (i as usize) * 12;
            let (Some(tag), Some(count), Some(val)) = (rd16(e), rd32(e + 4), rd32(e + 8)) else {
                continue;
            };
            match tag {
                254 => subfile_type = rd_scalar(e).unwrap_or(val),
                256 => width = rd_scalar(e),
                257 => height = rd_scalar(e),
                258 => bps = rd_first(e).unwrap_or(8),
                259 => compression = rd_scalar(e).unwrap_or(val),
                277 => spp = rd_scalar(e).unwrap_or(3),
                273 if count == 1 => {
                    let off = rd_scalar(e).unwrap_or(val);
                    strip = Some((off, strip.map_or(0, |s| s.1)));
                }
                279 if count == 1 => {
                    let bc = rd_scalar(e).unwrap_or(val);
                    strip = strip.map(|s| (s.0, bc)).or(Some((0, bc)));
                }
                513 => {
                    let off = rd_scalar(e).unwrap_or(val);
                    old_jpeg = Some((off, old_jpeg.map_or(0, |s| s.1)));
                }
                514 => {
                    let bc = rd_scalar(e).unwrap_or(val);
                    old_jpeg = old_jpeg.map(|s| (s.0, bc)).or(Some((0, bc)));
                }
                0x002E if count > 16 => {
                    candidates.push((val, count));
                }
                330 => {
                    if count == 1 {
                        queue.push(rd_scalar(e).unwrap_or(val));
                    } else if count <= 16 {
                        for j in 0..count {
                            if let Some(p) = rd32(val as usize + (j as usize) * 4) {
                                queue.push(p);
                            }
                        }
                    } else {
                        return EmbeddedPreviewOutcome::LimitExceeded;
                    }
                }
                _ => {}
            }
        }

        // Reduced-resolution preview IFDs (`NewSubFileType & 1 != 0`) can be
        // materialized directly by `rawler` (`dynamic_image_from_ifd`), so
        // enforce the same dimension and decoded-byte caps regardless of IFD
        // compression (including `BitsPerSample` arrays such as `SHORT[3]`).
        if (subfile_type & 1 != 0)
            && let (Some(w), Some(h)) = (width, height)
        {
            let bytes_per_sample = bps.max(8).div_ceil(8).max(1);
            let raw_bytes = w
                .saturating_mul(h)
                .saturating_mul(spp.max(1))
                .saturating_mul(bytes_per_sample);
            if w == 0
                || h == 0
                || w > u64::from(max_edge)
                || h > u64::from(max_edge)
                || raw_bytes > max_alloc
            {
                saw_limit_exceeded = true;
                if let Some(next) = rd32(ifd as usize + 2 + (n as usize) * 12)
                    && next != 0
                {
                    queue.push(next);
                }
                continue;
            }
        }

        if matches!(compression, 6 | 7)
            && let Some(s) = strip
        {
            candidates.push(s);
        }
        if let Some(oj) = old_jpeg {
            candidates.push(oj);
        }
        if let Some(next) = rd32(ifd as usize + 2 + (n as usize) * 12)
            && next != 0
        {
            queue.push(next);
        }
    }

    candidates.sort_by_key(|&(_, len)| std::cmp::Reverse(len));

    let mut img_opt = None;
    for (off, len) in candidates {
        let Some(end) = (off as usize).checked_add(len as usize) else {
            continue;
        };
        let Some(slice) = buf.get(off as usize..end) else {
            continue;
        };
        match decode_jpeg_bounded(slice, max_edge, max_alloc) {
            EmbeddedPreviewOutcome::Decoded(decoded) => {
                img_opt = Some(decoded);
                break;
            }
            EmbeddedPreviewOutcome::LimitExceeded => {
                saw_limit_exceeded = true;
            }
            EmbeddedPreviewOutcome::NotFound => continue,
        }
    }
    let Some(img) = img_opt else {
        return if saw_limit_exceeded {
            EmbeddedPreviewOutcome::LimitExceeded
        } else {
            EmbeddedPreviewOutcome::NotFound
        };
    };

    let orientation = crate::metadata::exif_processing::read_exif(buf)
        .and_then(|exif| {
            exif.get_field(exif::Tag::Orientation, exif::In::PRIMARY)?
                .value
                .get_uint(0)
        })
        .and_then(|o| rawler::Orientation::from_u16(o as u16));
    EmbeddedPreviewOutcome::Decoded(match orientation {
        Some(o) => crate::render::geometry::apply_orientation(img, o),
        None => img,
    })
}

fn apply_exif_orientation_from_bytes(img: DynamicImage, exif_carrier: &[u8]) -> DynamicImage {
    let orientation = crate::metadata::exif_processing::read_exif(exif_carrier)
        .and_then(|exif| {
            exif.get_field(exif::Tag::Orientation, exif::In::PRIMARY)?
                .value
                .get_uint(0)
        })
        .and_then(|o| rawler::Orientation::from_u16(o as u16));
    match orientation {
        Some(o) => crate::render::geometry::apply_orientation(img, o),
        None => img,
    }
}

fn bounded_raf_embedded_preview(
    buf: &[u8],
    max_edge: u32,
    max_alloc: u64,
) -> EmbeddedPreviewOutcome {
    if !buf.starts_with(b"FUJIFILMCCD-RAW ") || buf.len() < 92 {
        return EmbeddedPreviewOutcome::NotFound;
    }
    let Some(off_bytes) = buf.get(84..88).and_then(|s| <[u8; 4]>::try_from(s).ok()) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some(len_bytes) = buf.get(88..92).and_then(|s| <[u8; 4]>::try_from(s).ok()) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let jpeg_off = u32::from_be_bytes(off_bytes) as usize;
    let jpeg_len = u32::from_be_bytes(len_bytes) as usize;
    let Some(end) = jpeg_off.checked_add(jpeg_len) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some(slice) = buf.get(jpeg_off..end).filter(|s| !s.is_empty()) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    match decode_jpeg_bounded(slice, max_edge, max_alloc) {
        EmbeddedPreviewOutcome::Decoded(img) => {
            EmbeddedPreviewOutcome::Decoded(apply_exif_orientation_from_bytes(img, slice))
        }
        other => other,
    }
}

fn bounded_cr3_embedded_preview(
    buf: &[u8],
    max_edge: u32,
    max_alloc: u64,
) -> EmbeddedPreviewOutcome {
    if buf.get(4..12) != Some(b"ftypcrx ") {
        return EmbeddedPreviewOutcome::NotFound;
    }
    let Ok(bmff) = rawler::formats::bmff::Bmff::new(&mut Cursor::new(buf)) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some(cr3desc) = bmff.filebox.moov.cr3desc.as_ref() else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    // `Cr3ImageType::PreviewBig == 2` (`trak_index` in CCTP is 1-based).
    let trak_idx = cr3desc
        .cctp
        .ccdts
        .iter()
        .find(|ccdt| ccdt.image_type == 2)
        .and_then(|rec| rec.trak_index.checked_sub(1))
        .map(|idx| idx as usize)
        .unwrap_or(0);
    let Some(trak) = bmff.filebox.moov.traks.get(trak_idx) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some((offset, size)) = trak.mdia.minf.stbl.get_sample_offset(1) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some(end) = offset.checked_add(size) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    let Some(slice) = buf.get(offset..end).filter(|s| !s.is_empty()) else {
        return EmbeddedPreviewOutcome::NotFound;
    };
    match decode_jpeg_bounded(slice, max_edge, max_alloc) {
        EmbeddedPreviewOutcome::Decoded(img) => EmbeddedPreviewOutcome::Decoded(
            apply_exif_orientation_from_bytes(img, &cr3desc.cmt1.data),
        ),
        other => other,
    }
}

fn extract_raw_embedded_preview_bounded(
    buf: &[u8],
    max_edge: u32,
    max_alloc: u64,
) -> Result<DynamicImage, &'static str> {
    for extractor in [
        bounded_tiff_embedded_preview,
        bounded_raf_embedded_preview,
        bounded_cr3_embedded_preview,
    ] {
        match extractor(buf, max_edge, max_alloc) {
            EmbeddedPreviewOutcome::Decoded(img) => return Ok(img),
            EmbeddedPreviewOutcome::LimitExceeded => {
                return Err("embedded preview exceeds supported dimensions");
            }
            EmbeddedPreviewOutcome::NotFound => {}
        }
    }
    Err("no-local-preview")
}

fn encode_jpeg(img: DynamicImage) -> Result<Vec<u8>, String> {
    let img = if img.width().max(img.height()) > MAX_PREVIEW_EDGE {
        img.resize(
            MAX_PREVIEW_EDGE,
            MAX_PREVIEW_EDGE,
            image::imageops::FilterType::Triangle,
        )
    } else {
        img
    };
    let rgb = img.to_rgb8();
    let mut out = Vec::with_capacity(rgb.len() / 6);
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, 90)
        .encode_image(&rgb)
        .map_err(|e| e.to_string())?;
    Ok(out)
}

/// The best inspection pixels for `virtual_path` at `level`, as encoded
/// image bytes (JPEG, or the original bytes of a browser-native file).
///
/// `Err("no-local-preview")` means nothing better than the grid's 1280 px
/// thumbnail is on this device — the frontend keeps showing that and
/// offers "Load full". A raw whose embedded JPEG is small (some bodies
/// embed ~1600 px) still returns it; the frontend falls back to upstream's
/// full render (`generate_preview_for_path`) when the user zooms past it.
pub fn preview_jpeg(virtual_path: &str, level: PreviewLevel) -> Result<Vec<u8>, String> {
    let (source, _) = validate_image_path(virtual_path)?;

    // Treat a 0-byte placeholder the same as a known stub even if the
    // in-memory `stub_set` mirror has not reseeded yet: it has no local bytes
    // to decode either way.
    let is_empty_source = std::fs::metadata(&source).is_ok_and(|m| m.len() == 0);
    let local = if crate::sync::hooks::is_stub(&source) || is_empty_source {
        match level {
            PreviewLevel::Local => {
                if let Some(handle) = crate::sync::hooks::proxy_handle(&source)
                    && let Ok(bytes) = read_bounded_proxy(&handle)
                {
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        bounded_tiff_embedded_preview(
                            &bytes,
                            MAX_PROXY_EMBEDDED_EDGE,
                            MAX_PROXY_EMBEDDED_ALLOC_BYTES,
                        )
                    })) {
                        Ok(EmbeddedPreviewOutcome::Decoded(preview)) => {
                            return encode_jpeg(preview);
                        }
                        Ok(
                            EmbeddedPreviewOutcome::LimitExceeded
                            | EmbeddedPreviewOutcome::NotFound,
                        )
                        | Err(_) => {}
                    }
                }
                // Fall back directly to the bucket's `_medium.jpg` thumbnail
                // (~50 KB, bypassing the grid's 500-item thumbnail queue) so
                // Quick Cull displays stubs promptly and knows immediately when
                // no cloud preview exists (e.g. a non-RAW JPEG stub).
                if let Some(thumb) = crate::sync::hooks::stub_medium_thumb_bytes(&source) {
                    return Ok(thumb);
                }
                return Err("no-local-preview".into());
            }
            PreviewLevel::Full => {
                crate::sync::hooks::ensure_local(&source, "quick cull: load full")
                    .map_err(|e| e.to_string())?
            }
        }
    } else {
        source
    };

    let bytes = read_bounded(&local)?;
    if is_browser_native(&local) {
        return Ok(bytes);
    }
    let preview = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        extract_raw_embedded_preview_bounded(
            &bytes,
            MAX_RAW_EMBEDDED_EDGE,
            MAX_RAW_EMBEDDED_ALLOC_BYTES,
        )
    }))
    .map_err(|_| "no-local-preview".to_string())?
    .map_err(str::to_string)?;
    encode_jpeg(preview)
}

#[tauri::command]
pub async fn cull_apply(
    entries: Vec<CullEntry>,
    app_handle: tauri::AppHandle,
) -> Result<Vec<String>, String> {
    let settings = crate::app::settings::load_settings(app_handle).unwrap_or_default();
    let xmp = settings
        .enable_xmp_sync
        .unwrap_or(false)
        .then(|| settings.create_xmp_if_missing.unwrap_or(false));
    tokio::task::spawn_blocking(move || apply_entries(&entries, xmp))
        .await
        .map_err(|e| e.to_string())?
}

#[tauri::command]
pub async fn cull_preview(
    path: String,
    level: PreviewLevel,
) -> Result<tauri::ipc::Response, String> {
    tokio::task::spawn_blocking(move || preview_jpeg(&path, level))
        .await
        .map_err(|e| e.to_string())?
        .map(tauri::ipc::Response::new)
}

#[cfg(test)]
mod tests {
    use super::{
        EmbeddedPreviewOutcome, decode_jpeg_bounded, extract_raw_embedded_preview_bounded,
    };
    use image::{DynamicImage, RgbImage};

    #[test]
    fn decode_jpeg_bounded_rejects_dimensions_or_allocations_above_cap() {
        let img = DynamicImage::ImageRgb8(RgbImage::from_pixel(64, 48, image::Rgb([12, 34, 56])));
        let mut jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 80)
            .encode_image(&img)
            .unwrap();

        assert!(matches!(
            decode_jpeg_bounded(&jpeg, 64, 1 << 20),
            EmbeddedPreviewOutcome::Decoded(_)
        ));
        assert!(
            matches!(
                decode_jpeg_bounded(&jpeg, 32, 1 << 20),
                EmbeddedPreviewOutcome::LimitExceeded
            ),
            "JPEG exceeding max_edge must return LimitExceeded before pixel decode"
        );
        assert!(
            matches!(
                decode_jpeg_bounded(&jpeg, 64, 1024),
                EmbeddedPreviewOutcome::LimitExceeded
            ),
            "JPEG exceeding max_alloc must return LimitExceeded before pixel allocation"
        );

        // Container-selected byte range (Fuji `.RAF` header pointing at
        // `padded_jpeg`, followed by trailing post-EOI bytes resembling an
        // oversized `0xFFC0` frame header): rejects when the selected JPEG
        // slice exceeds `max_edge`, and succeeds without false positives from
        // trailing RAW payload bytes when the selected JPEG slice fits.
        let mut padded_jpeg = vec![0xFF, 0xD8, 0x00];
        padded_jpeg.extend_from_slice(&jpeg[2..]);
        assert!(matches!(
            decode_jpeg_bounded(&padded_jpeg, 32, 1 << 20),
            EmbeddedPreviewOutcome::LimitExceeded
        ));
        let mut raf_buf = vec![0u8; 92];
        raf_buf[..16].copy_from_slice(b"FUJIFILMCCD-RAW ");
        let jpeg_off = raf_buf.len() as u32;
        let jpeg_len = padded_jpeg.len() as u32;
        raf_buf[84..88].copy_from_slice(&jpeg_off.to_be_bytes());
        raf_buf[88..92].copy_from_slice(&jpeg_len.to_be_bytes());
        raf_buf.extend_from_slice(&padded_jpeg);
        // Trailing fake 65535x65535 SOF0 bytes outside the container-selected JPEG range:
        raf_buf.extend_from_slice(&[
            0xFF, 0xC0, 0x00, 0x11, 0x08, 0xFF, 0xFF, 0xFF, 0xFF, 0x03, 1, 0x11, 0, 2, 0x11, 0, 3,
            0x11, 0,
        ]);
        assert_eq!(
            extract_raw_embedded_preview_bounded(&raf_buf, 32, 1 << 20).unwrap_err(),
            "embedded preview exceeds supported dimensions"
        );
        let raf_decoded = extract_raw_embedded_preview_bounded(&raf_buf, 64, 1 << 20).expect(
            "trailing RAW bytes after container-selected JPEG slice must not cause false rejection",
        );
        assert_eq!((raf_decoded.width(), raf_decoded.height()), (64, 48));

        // A multi-IFD TIFF holding both an oversized JPEG preview and a smaller
        // bounded JPEG thumbnail must skip the oversized candidate and decode
        // the smaller bounded one.
        let small_img =
            DynamicImage::ImageRgb8(RgbImage::from_pixel(16, 12, image::Rgb([90, 80, 70])));
        let mut small_jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut small_jpeg, 80)
            .encode_image(&small_img)
            .unwrap();
        let mut multi_tiff = Vec::new();
        multi_tiff.extend_from_slice(b"II\x2a\x00");
        multi_tiff.extend_from_slice(&8u32.to_le_bytes()); // IFD0 at 8
        // IFD0: 2 entries (`JPEGInterchangeFormat` 513, `JPEGInterchangeFormatLength` 514) + next IFD1 at 38
        let ifd1_off = 8u32 + 2 + 2 * 12 + 4; // 38
        let big_off = ifd1_off + 2 + 2 * 12 + 4; // 68
        let small_off = big_off + jpeg.len() as u32;
        multi_tiff.extend_from_slice(&2u16.to_le_bytes());
        multi_tiff.extend_from_slice(&513u16.to_le_bytes());
        multi_tiff.extend_from_slice(&4u16.to_le_bytes());
        multi_tiff.extend_from_slice(&1u32.to_le_bytes());
        multi_tiff.extend_from_slice(&big_off.to_le_bytes());
        multi_tiff.extend_from_slice(&514u16.to_le_bytes());
        multi_tiff.extend_from_slice(&4u16.to_le_bytes());
        multi_tiff.extend_from_slice(&(1u32).to_le_bytes());
        multi_tiff.extend_from_slice(&(jpeg.len() as u32).to_le_bytes());
        multi_tiff.extend_from_slice(&ifd1_off.to_le_bytes());
        // IFD1: smaller bounded JPEG
        multi_tiff.extend_from_slice(&2u16.to_le_bytes());
        multi_tiff.extend_from_slice(&513u16.to_le_bytes());
        multi_tiff.extend_from_slice(&4u16.to_le_bytes());
        multi_tiff.extend_from_slice(&1u32.to_le_bytes());
        multi_tiff.extend_from_slice(&small_off.to_le_bytes());
        multi_tiff.extend_from_slice(&514u16.to_le_bytes());
        multi_tiff.extend_from_slice(&4u16.to_le_bytes());
        multi_tiff.extend_from_slice(&1u32.to_le_bytes());
        multi_tiff.extend_from_slice(&(small_jpeg.len() as u32).to_le_bytes());
        multi_tiff.extend_from_slice(&0u32.to_le_bytes());
        multi_tiff.extend_from_slice(&jpeg);
        multi_tiff.extend_from_slice(&small_jpeg);
        let decoded_fallback = extract_raw_embedded_preview_bounded(&multi_tiff, 32, 1 << 20)
            .expect(
                "smaller bounded JPEG candidate must decode when larger candidate exceeds limit",
            );
        assert_eq!(
            (decoded_fallback.width(), decoded_fallback.height()),
            (16, 12)
        );

        #[cfg(feature = "sync")]
        {
            // A TIFF/DNG whose embedded preview JPEG exceeds `max_edge` must
            // fail closed as `LimitExceeded` instead of retrying through
            // `rawler::extract_embedded_preview`.
            let src = rrcloud_core::proxy::synthetic_proxy_dng_with_dims(
                32,
                24,
                &rrcloud_core::as_shot::AsShotExposure {
                    scene_referred: true,
                    dng_baseline: None,
                    highlight_preservation: 0.5,
                },
            );
            let dng = rrcloud_core::proxy::generate_proxy(&src).unwrap().dng;
            assert!(extract_raw_embedded_preview_bounded(&dng, 64, 1 << 20).is_ok());
            assert_eq!(
                extract_raw_embedded_preview_bounded(&dng, 16, 1 << 20).unwrap_err(),
                "embedded preview exceeds supported dimensions"
            );
        }
    }
}
