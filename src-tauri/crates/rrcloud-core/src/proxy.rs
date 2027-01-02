//! Smart-preview (linear-DNG proxy) production — ARCHITECTURE.md §4.2.
//!
//! A *smart preview* is a downscaled, demosaiced, **scene-linear**,
//! **un-white-balanced**, camera-native-space DNG (`RawPhotometricInterpretation::LinearRaw`)
//! carrying the original's `AsShotNeutral` (`wb_coeffs`), `ColorMatrix1/2`,
//! `BlackLevel = 0` and a `WhiteLevel` that preserves above-nominal-white
//! headroom. Decoding it through `raw_processing::develop_internal`'s
//! LinearRaw branch (skips Demosaic + SRgb, keeps WhiteBalance + Calibrate)
//! reproduces the full-resolution develop base at reduced resolution, so
//! every *pointwise global* adjustment (exposure, contrast, shadows,
//! highlights, WB, curves, HSL, color grading) is the same function applied
//! to a resampled version of the same data (§4.1).
//!
//! The original's maker-note **exposure** (highlight preservation, DNG
//! baseline), which no DNG tag of the proxy can reproduce, travels in a
//! `DNGPrivateData` record ([`crate::as_shot`]) so proxy edit mode renders
//! with the same compensation as the original (§4.4).
//!
//! This module is **feature-independent** inside `rrcloud-core`: both the
//! importing client (via the app) and the headless worker (P4) call it. It
//! is built directly against the pinned rawler
//! (`dnglab/dnglab` @ `e3f7cde`, see `Cargo.toml`) — no rawler fork or port.

use std::fmt;
use std::io::Cursor;

use image::codecs::jpeg::JpegEncoder;
use image::DynamicImage;
use rawler::decoders::{Orientation, RawDecodeParams};
use rawler::dng::writer::DngWriter;
use rawler::dng::{
    CompressionParams, CropMode, DngCompression, DngPhotometricConversion, DNG_VERSION_V1_6,
};
use rawler::formats::tiff::reader::{GenericTiffReader, TiffReader};
use rawler::formats::tiff::Value;
use rawler::imgop::develop::{ProcessingStep, RawDevelop};
use rawler::pixarray::PixU16;
use rawler::rawimage::{BlackLevel, RawImage, RawPhotometricInterpretation, WhiteLevel};
use rawler::rawsource::RawSource;
use rawler::tags::{DngTag, ExifTag, TiffCommonTag};
use rayon::prelude::*;

use crate::as_shot::AsShotExposure;

/// DNG `ColorMatrix` rational denominator used by the rawler writer
/// (`matrix_to_tiff_value(.., 10_000)`); the decoder reads each entry back as
/// `numerator / 10000`. Mirrored here so [`decode_matrices`] can predict the
/// exact bits a generated proxy will carry for an original (§4.1/E4b).
const COLOR_MATRIX_DENOM: f32 = 10_000.0;
/// DNG `AsShotNeutral` rational denominator used by the rawler writer
/// (`Rational::new_f32(1.0 / wb, 100_000)`); the decoder reads `wb = 1 /
/// (numerator / 100000)`. Mirrored here for the same reason.
const AS_SHOT_DENOM: f32 = 100_000.0;

/// Proxy long edge, in pixels (§4.2 step 5). Screen previews
/// (`editor_preview_resolution` 1280) never upsample from this.
pub const PROXY_LONG_EDGE: u32 = 2560;
/// `_small` thumbnail long edge (§1.2 / §4.2 step 8).
pub const THUMB_SMALL_EDGE: u32 = 480;
/// `_medium` thumbnail long edge (§1.2 / §4.2 step 8), reusable as the DNG
/// preview IFD.
pub const THUMB_MEDIUM_EDGE: u32 = 1280;
/// JPEG quality for both thumbs, matching upstream `encode_thumbnail` (§4.2
/// step 8).
pub const THUMB_JPEG_QUALITY: u8 = 75;
/// Version of what the proxy generator can decode. Bump it whenever a change
/// could turn a decode failure into a success: a new `rawler` rev (new
/// cameras or formats) or a new input path in [`generate_proxy_with`]. The
/// worker's derivation ledger (§6) keys its "cannot be previewed" verdicts
/// to this value, so a bump makes every such original get one fresh attempt.
/// History: 1 = `CyberTimon/RapidRAW-DngLab` @ b1d102a; 2 = `dnglab/dnglab`
/// @ e3f7cde (upstream merge 2026-11-30).
pub const PROXY_GENERATOR_EPOCH: u32 = 2;
/// DNG `Software` tag marking a RapidRawCloud smart preview. The load path
/// pins `(apply_ungamma = false, apply_calibration = true)` for proxies
/// carrying exactly this tag (§4.1 / §4.4).
pub const PROXY_SOFTWARE_TAG: &str = "RapidRawCloud/pxy1";
/// Proxy filename suffix (§4.2 step 7).
pub const PROXY_FILE_SUFFIX: &str = ".pxy.dng";
/// The proxy's `WhiteLevel`: nominal white is rescaled to `0.5`, so the u16
/// nominal-white code is `32767` and the full `[0, 65535]` range carries 2×
/// (one stop of) above-nominal headroom (§4.2 step 4/7).
pub const PROXY_WHITE_LEVEL: u16 = 32767;
/// The proxy's `BlackLevel` (§4.2 step 7): the develop already rescaled the
/// original black point to zero.
pub const PROXY_BLACK_LEVEL: u16 = 0;

/// Errors from proxy production and the decode seam.
#[derive(Debug)]
pub enum ProxyError {
    /// The raw bytes could not be decoded by rawler.
    Decode(String),
    /// The develop (`Rescale`/`Demosaic`/crop) step failed.
    Develop(String),
    /// Constructing or serializing the proxy DNG failed.
    Write(String),
    /// Encoding a JPEG thumb failed.
    Encode(String),
    /// A format rawler decoded but the proxy pipeline cannot represent.
    Unsupported(String),
}

impl fmt::Display for ProxyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProxyError::Decode(m) => write!(f, "proxy decode: {m}"),
            ProxyError::Develop(m) => write!(f, "proxy develop: {m}"),
            ProxyError::Write(m) => write!(f, "proxy write: {m}"),
            ProxyError::Encode(m) => write!(f, "proxy thumb encode: {m}"),
            ProxyError::Unsupported(m) => write!(f, "proxy unsupported: {m}"),
        }
    }
}

impl std::error::Error for ProxyError {}

/// Output sizes for [`generate_proxy_with`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProxyParams {
    /// Proxy DNG long edge (default [`PROXY_LONG_EDGE`]).
    pub long_edge: u32,
    /// `_small` thumb long edge (default [`THUMB_SMALL_EDGE`]).
    pub small_edge: u32,
    /// `_medium` thumb long edge (default [`THUMB_MEDIUM_EDGE`]).
    pub medium_edge: u32,
    /// JPEG quality (default [`THUMB_JPEG_QUALITY`]).
    pub jpeg_quality: u8,
}

impl Default for ProxyParams {
    fn default() -> Self {
        ProxyParams {
            long_edge: PROXY_LONG_EDGE,
            small_edge: THUMB_SMALL_EDGE,
            medium_edge: THUMB_MEDIUM_EDGE,
            jpeg_quality: THUMB_JPEG_QUALITY,
        }
    }
}

/// The artifacts a single proxy generation produces (§4.2 step 7/8).
#[derive(Clone)]
pub struct ProxyOutput {
    /// The `.pxy.dng` bytes (LinearRaw, LJPEG lossless, 16-bit, 3-component).
    pub dng: Vec<u8>,
    /// `_small` JPEG thumb (q75).
    pub small_jpeg: Vec<u8>,
    /// `_medium` JPEG thumb (q75), also embedded as the DNG preview IFD.
    pub medium_jpeg: Vec<u8>,
    /// Original displayed width — recorded from the full-res develop after
    /// crop/orientation accounting (§2.2 / §4.2 step 3), **never** EXIF.
    /// This is the number journaled and the number proxy-mode load reports.
    pub orig_width: u32,
    /// Original displayed height (same provenance as [`Self::orig_width`]).
    pub orig_height: u32,
    /// Proxy DNG width (`<= long_edge`).
    pub proxy_width: u32,
    /// Proxy DNG height (`<= long_edge`).
    pub proxy_height: u32,
    /// The original's as-shot exposure, as embedded in [`Self::dng`]
    /// ([`crate::as_shot`]).
    pub as_shot_exposure: AsShotExposure,
}

impl fmt::Debug for ProxyOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyOutput")
            .field("dng_len", &self.dng.len())
            .field("small_jpeg_len", &self.small_jpeg.len())
            .field("medium_jpeg_len", &self.medium_jpeg.len())
            .field("orig_width", &self.orig_width)
            .field("orig_height", &self.orig_height)
            .field("proxy_width", &self.proxy_width)
            .field("proxy_height", &self.proxy_height)
            .field("as_shot_exposure", &self.as_shot_exposure)
            .finish()
    }
}

/// Generate a smart preview + thumbs from original raw bytes using
/// [`ProxyParams::default`].
pub fn generate_proxy(raw_bytes: &[u8]) -> Result<ProxyOutput, ProxyError> {
    generate_proxy_with(raw_bytes, &ProxyParams::default())
}

/// Generate a smart preview + thumbs from original raw bytes — the exact
/// ARCHITECTURE.md §4.2 pipeline:
///
/// 1. `RawSource::new_from_slice` → `get_decoder` → `raw_image(default,false)`
///    + `raw_metadata`.
/// 2. Set every `whitelevel` entry to `u32::MAX` (the `develop_internal`
///    trick) so `Rescale` does not clip sensor-above-nominal values.
/// 3. `RawDevelop` with steps `{Rescale, Demosaic, FujiRotate,
///    CropActiveArea, CropDefault}` — **no** `WhiteBalance`, **no**
///    `Calibrate`, **no** `SRgb` → `develop_intermediate` → f32 camera-space
///    RGB at full resolution (orientation **not** applied). Record `(w, h)`
///    here for the journal.
/// 4. Rescale so nominal white = `0.5`; clamp `[0, 1.0]` (2× headroom).
/// 5. Lanczos3 downscale in **linear** space to `long_edge`.
/// 6. Quantize to u16 (`× 65535`).
/// 7. Construct [`rawler::rawimage::RawImage::new`] directly (camera, PixU16,
///    cpp=3, `wb_coeffs` = original's, `LinearRaw`, `BlackLevel`
///    [`PROXY_BLACK_LEVEL`], `WhiteLevel` [`PROXY_WHITE_LEVEL`]); copy the
///    `color_matrix` map from the decoded original; write via
///    `SubFrameWriter::raw_image(.., CropMode::None, DngCompression::Lossless,
///    DngPhotometricConversion::Original, ..)`; embed original EXIF + a
///    medium JPEG preview IFD; tag `Software = PROXY_SOFTWARE_TAG`; and the
///    original's as-shot exposure record (`DNGPrivateData`,
///    [`crate::as_shot`]).
/// 8. Emit `_small` / `_medium` JPEG thumbs (q75).
///
/// The convenience `rgb_image_u16` is **not** used (it hard-codes
/// `wb_coeffs [1,1,1,1]` and a fresh `Camera`).
pub fn generate_proxy_with(
    raw_bytes: &[u8],
    params: &ProxyParams,
) -> Result<ProxyOutput, ProxyError> {
    // 1. Decode the original.
    let source = RawSource::new_from_slice(raw_bytes);
    let decoder = rawler::get_decoder(&source).map_err(|e| ProxyError::Decode(e.to_string()))?;
    let rd = RawDecodeParams::default();
    let mut raw_image = decoder
        .raw_image(&source, &rd, false)
        .map_err(|e| ProxyError::Decode(e.to_string()))?;
    let metadata = decoder
        .raw_metadata(&source, &rd)
        .map_err(|e| ProxyError::Decode(e.to_string()))?;

    // The original's maker-note exposure, which the proxy's own tags cannot
    // reproduce; it rides along as a `DNGPrivateData` record (§4.4).
    let as_shot_exposure = AsShotExposure::from_original(decoder.as_ref(), raw_bytes, &raw_image);

    // The original decode facts the proxy must carry verbatim (§4.2 step 7).
    // rawler 0.8 keeps the color matrices in DNG-shaped camera profiles (one
    // per `ColorMatrix1..3` slot set, plus the per-unit `CameraCalibration`),
    // which its writer emits as-is, so the proxy carries the original's
    // profiles rather than a selection of matrices.
    let orig_wb = raw_image.wb_coeffs;
    let orig_profiles = raw_image.camera_profiles.clone();
    let orig_calibration = raw_image.camera_calibration.clone();
    let orig_analog_balance = raw_image.analog_balance.clone();
    let orig_as_shot_profile_name = raw_image.as_shot_profile_name.clone();
    let orig_camera = raw_image.camera.clone();

    // Original displayed dimensions come from the develop, after orientation
    // accounting — never EXIF (§2.2 / §4.2 step 3). Computed below from the
    // develop output and the EXIF Orientation swap.
    let orientation = metadata
        .exif
        .orientation
        .and_then(Orientation::from_u16)
        .unwrap_or(Orientation::Normal);

    // Levels captured BEFORE the `u32::MAX` trick, exactly as
    // `raw_processing::develop_internal` does, so the generation rescale is the
    // numeric inverse of the decode-time rescale.
    let orig_white = raw_image
        .whitelevel
        .0
        .first()
        .cloned()
        .unwrap_or(u16::MAX as u32) as f32;
    let orig_black = raw_image
        .blacklevel
        .levels
        .first()
        .map(|r| r.as_f32())
        .unwrap_or(0.0);

    // A display-ready (white-balanced, calibrated, sRGB-gamma) image for the
    // JPEG thumbs + embedded preview IFD. Prefer the camera's embedded preview
    // (cheap); fall back to a full default develop.
    let display_image = decoder.full_image(&source, &rd).ok().flatten().or_else(|| {
        RawDevelop::default()
            .develop_image(raw_image.clone())
            .ok()
            .and_then(|i| i.to_dynamic_image())
    });

    // 2. `u32::MAX` trick so `Rescale` does not clip sensor-above-nominal.
    for level in raw_image.whitelevel.0.iter_mut() {
        *level = u32::MAX;
    }

    // 3. Develop to camera-space RGB: Rescale + Demosaic + the crops, but NO
    //    WhiteBalance, NO Calibrate, NO SRgb and NO FujiRotate (the app's own
    //    decode does not rotate X-Trans either; the Fuji crop is handled by
    //    CropActiveArea/CropDefault). `develop_image` consumes the RawImage;
    //    everything the proxy needs from it was captured above.
    let developer = RawDevelop::new_with(&[
        ProcessingStep::Rescale,
        ProcessingStep::Demosaic,
        ProcessingStep::CropActiveArea,
        ProcessingStep::CropDefault,
    ]);
    let intermediate = developer
        .develop_image(raw_image)
        .map_err(|e| ProxyError::Develop(e.to_string()))?;

    let dim = intermediate.dim();
    let (cam_w, cam_h) = (dim.w as u32, dim.h as u32);
    if cam_w == 0 || cam_h == 0 {
        return Err(ProxyError::Develop(
            "develop produced an empty image".into(),
        ));
    }

    // 4. Rescale so nominal white = 0.5 and clamp to [0, 1] (2x headroom). The
    //    generation rescale is half the decode-time rescale, so the decode maps
    //    stored 0.5 back to nominal white = 1.0.
    let denom = (orig_white - orig_black).max(1.0);
    let rescale_gen = 0.5 * (u32::MAX as f32 - orig_black) / denom;
    let pixels = (cam_w as usize) * (cam_h as usize);
    let cam_rgb: Vec<f32> = match intermediate.channels {
        3 => {
            let mut out = vec![0.0f32; pixels * 3];
            out.par_chunks_exact_mut(3)
                .zip(intermediate.data.par_chunks_exact(3))
                .for_each(|(dst, p)| {
                    for c in 0..3 {
                        dst[c] = (p[c].max(0.0) * rescale_gen).clamp(0.0, 1.0);
                    }
                });
            out
        }
        1 => {
            let mut out = vec![0.0f32; pixels * 3];
            out.par_chunks_exact_mut(3)
                .zip(intermediate.data.par_iter())
                .for_each(|(dst, &v)| {
                    let x = (v.max(0.0) * rescale_gen).clamp(0.0, 1.0);
                    dst[0] = x;
                    dst[1] = x;
                    dst[2] = x;
                });
            out
        }
        channels => {
            return Err(ProxyError::Unsupported(format!(
                "{channels}-channel (e.g. CMYG) sensors are not supported by the proxy pipeline"
            )));
        }
    };

    // 5. Lanczos3 downscale in linear light to the proxy long edge.
    let (ds, proxy_w, proxy_h) =
        lanczos3_downscale_linear(&cam_rgb, cam_w, cam_h, params.long_edge);

    // 6. Quantize to u16 (x65535).
    let u16_data: Vec<u16> = ds
        .par_iter()
        .map(|v| (v.clamp(0.0, 1.0) * u16::MAX as f32).round() as u16)
        .collect();

    // 7. Construct the proxy `RawImage` directly and write the DNG.
    let pix = PixU16::new_with(u16_data, (proxy_w * 3) as usize, proxy_h as usize);
    let mut proxy_raw = RawImage::new(
        orig_camera,
        pix,
        3,
        orig_wb,
        RawPhotometricInterpretation::LinearRaw,
        Some(BlackLevel::new(
            &[
                PROXY_BLACK_LEVEL as u32,
                PROXY_BLACK_LEVEL as u32,
                PROXY_BLACK_LEVEL as u32,
            ],
            1,
            1,
            3,
        )),
        Some(WhiteLevel(vec![PROXY_WHITE_LEVEL as u32; 3])),
        false,
    );
    // `RawImage::new` pulls levels/color-matrix/active-area from the source
    // camera; override them so the proxy carries the documented linear levels,
    // the original's matrices, and no sensor crop (the data is already cropped).
    proxy_raw.whitelevel = WhiteLevel(vec![PROXY_WHITE_LEVEL as u32; 3]);
    proxy_raw.blacklevel = BlackLevel::new(
        &[
            PROXY_BLACK_LEVEL as u32,
            PROXY_BLACK_LEVEL as u32,
            PROXY_BLACK_LEVEL as u32,
        ],
        1,
        1,
        3,
    );
    proxy_raw.camera_profiles = orig_profiles;
    proxy_raw.camera_calibration = orig_calibration;
    proxy_raw.analog_balance = orig_analog_balance;
    proxy_raw.as_shot_profile_name = orig_as_shot_profile_name;
    proxy_raw.active_area = None;
    proxy_raw.crop_area = None;
    proxy_raw.blackareas = Vec::new();
    proxy_raw.bps = 16;

    let dng = write_proxy_dng(
        &proxy_raw,
        &metadata,
        orientation,
        display_image.as_ref(),
        &as_shot_exposure,
    )?;

    // 8. JPEG thumbs (q75), matching `encode_thumbnail`.
    let (small_jpeg, medium_jpeg) = match &display_image {
        Some(img) => (
            encode_jpeg_thumb(img, params.small_edge, params.jpeg_quality)?,
            encode_jpeg_thumb(img, params.medium_edge, params.jpeg_quality)?,
        ),
        None => {
            return Err(ProxyError::Encode(
                "no display image available for thumbnails".into(),
            ));
        }
    };

    // Original displayed dims: develop dims with the EXIF orientation swap.
    let (orig_width, orig_height) = if orientation_swaps_axes(orientation) {
        (cam_h, cam_w)
    } else {
        (cam_w, cam_h)
    };

    Ok(ProxyOutput {
        dng,
        small_jpeg,
        medium_jpeg,
        orig_width,
        orig_height,
        proxy_width: proxy_w,
        proxy_height: proxy_h,
        as_shot_exposure,
    })
}

/// Whether an EXIF orientation transposes the width/height axes.
fn orientation_swaps_axes(o: Orientation) -> bool {
    matches!(
        o,
        Orientation::Transpose
            | Orientation::Rotate90
            | Orientation::Transverse
            | Orientation::Rotate270
    )
}

/// Serialize the proxy `RawImage` to an in-memory `.pxy.dng` (LinearRaw, LJPEG
/// lossless, 16-bit, 3-component), embedding the original EXIF (capture date,
/// orientation, camera/lens via `load_metadata`), a medium JPEG preview IFD,
/// the `Software = RapidRawCloud/pxy1` marker (§4.2 step 7), and the
/// original's as-shot exposure record ([`crate::as_shot`]).
fn write_proxy_dng(
    proxy_raw: &RawImage,
    metadata: &rawler::decoders::RawMetadata,
    orientation: Orientation,
    preview: Option<&DynamicImage>,
    as_shot_exposure: &AsShotExposure,
) -> Result<Vec<u8>, ProxyError> {
    let mut buf = Cursor::new(Vec::new());
    {
        let mut dng = DngWriter::new(&mut buf, DNG_VERSION_V1_6)
            .map_err(|e| ProxyError::Write(e.to_string()))?;
        // LJPEG-92 predictor 1 (the writer's default), as before rawler 0.8
        // took the parameters as a struct.
        let compression = CompressionParams::default();
        {
            let mut raw = dng.subframe(0);
            raw.raw_image(
                proxy_raw,
                CropMode::None,
                DngCompression::Lossless,
                DngPhotometricConversion::Original,
                &compression,
            )
            .map_err(|e| ProxyError::Write(e.to_string()))?;
            raw.finalize()
                .map_err(|e| ProxyError::Write(e.to_string()))?;
        }
        if let Some(img) = preview {
            let mut pv = dng.subframe(1);
            pv.preview(img, 0.75, None)
                .map_err(|e| ProxyError::Write(e.to_string()))?;
            pv.finalize()
                .map_err(|e| ProxyError::Write(e.to_string()))?;
        }
        dng.load_base_tags(proxy_raw)
            .map_err(|e| ProxyError::Write(e.to_string()))?;
        dng.load_metadata(metadata)
            .map_err(|e| ProxyError::Write(e.to_string()))?;
        if !dng.root_ifd().contains(ExifTag::Orientation) {
            dng.root_ifd_mut()
                .add_tag(ExifTag::Orientation, orientation.to_u16());
        }
        dng.root_ifd_mut()
            .add_tag(TiffCommonTag::Software, PROXY_SOFTWARE_TAG);
        dng.root_ifd_mut().add_value(
            DngTag::DNGPrivateData,
            Value::Byte(as_shot_exposure.encode()),
        );
        dng.close().map_err(|e| ProxyError::Write(e.to_string()))?;
    }
    Ok(buf.into_inner())
}

/// Resize `img` to `long_edge` (fit, aspect-preserving) and JPEG-encode at
/// `quality` (§4.2 step 8).
fn encode_jpeg_thumb(
    img: &DynamicImage,
    long_edge: u32,
    quality: u8,
) -> Result<Vec<u8>, ProxyError> {
    let resized = img.resize(long_edge, long_edge, image::imageops::FilterType::Lanczos3);
    let rgb = resized.to_rgb8();
    let mut out = Cursor::new(Vec::new());
    JpegEncoder::new_with_quality(&mut out, quality)
        .encode_image(&rgb)
        .map_err(|e| ProxyError::Encode(e.to_string()))?;
    Ok(out.into_inner())
}

/// `proxy_scale = proxy_long_edge / orig_long_edge` (§4.4). Crop/mask/AI-patch
/// geometry is stored in original-pixel space; the render path multiplies by
/// this exactly as `generate_thumbnail_data` does with `total_scale`.
pub fn proxy_scale(orig_long_edge: u32, proxy_long_edge: u32) -> f32 {
    if orig_long_edge == 0 {
        return 1.0;
    }
    proxy_long_edge as f32 / orig_long_edge as f32
}

/// Lanczos3 downscale of an interleaved RGB (cpp = 3) f32 buffer in **linear
/// light** to `target_long_edge` (§4.2 step 5). Returns `(pixels, w, h)`.
///
/// Exposed so the fidelity suite can resample a full-resolution develop base
/// with the **same** resampler the proxy uses — otherwise "original
/// downscaled" vs "proxy decoded" would differ by resampler, not by the
/// proxy round-trip under test (§4.1 fidelity-core).
pub fn lanczos3_downscale_linear(
    rgb: &[f32],
    width: u32,
    height: u32,
    target_long_edge: u32,
) -> (Vec<f32>, u32, u32) {
    let long = width.max(height);
    if long == 0 || width == 0 || height == 0 {
        return (rgb.to_vec(), width, height);
    }
    // Never upsample: a proxy whose source is already <= the target long edge
    // is passed through unchanged (§4.2 step 5 only downscales).
    if long <= target_long_edge {
        return (rgb.to_vec(), width, height);
    }
    let scale = target_long_edge as f64 / long as f64;
    let out_w = ((width as f64 * scale).round() as u32).max(1);
    let out_h = ((height as f64 * scale).round() as u32).max(1);

    // Separable: horizontal pass (width -> out_w) then vertical (height -> out_h).
    let horiz = resample_axis(rgb, width, height, out_w, true);
    let full = resample_axis(&horiz, out_w, height, out_h, false);
    (full, out_w, out_h)
}

/// One separable Lanczos3 pass over a cpp=3 interleaved f32 buffer. When
/// `horizontal`, resamples the X axis from `src_dim.0`(=`width`) to `dst_len`
/// keeping `height` rows; otherwise resamples the Y axis from `height` to
/// `dst_len` keeping `width` columns. Linear-light input is assumed.
fn resample_axis(src: &[f32], width: u32, height: u32, dst_len: u32, horizontal: bool) -> Vec<f32> {
    const A: f64 = 3.0;
    let (src_len, other) = if horizontal {
        (width, height)
    } else {
        (height, width)
    };
    let ratio = src_len as f64 / dst_len as f64;
    let filter_scale = ratio.max(1.0);
    let support = A * filter_scale;

    // Precompute per-output-sample taps (index range + weights).
    let mut taps: Vec<(u32, Vec<f32>)> = Vec::with_capacity(dst_len as usize);
    for o in 0..dst_len {
        let center = (o as f64 + 0.5) * ratio - 0.5;
        let start = ((center - support).ceil() as i64).max(0);
        let end = ((center + support).floor() as i64).min(src_len as i64 - 1);
        let mut weights = Vec::with_capacity((end - start + 1).max(0) as usize);
        let mut wsum = 0.0f64;
        for s in start..=end {
            let x = (s as f64 - center) / filter_scale;
            let w = lanczos3_kernel(x, A);
            weights.push(w);
            wsum += w;
        }
        if wsum != 0.0 {
            for w in &mut weights {
                *w /= wsum;
            }
        }
        let fweights = weights.iter().map(|&w| w as f32).collect();
        taps.push((start as u32, fweights));
    }

    let dst = if horizontal {
        vec![0.0f32; (dst_len * other * 3) as usize]
    } else {
        vec![0.0f32; (other * dst_len * 3) as usize]
    };
    let mut dst = dst;

    if horizontal {
        // Each row independently: out[y][o] = sum_k w[k]*src[y][start+k]
        dst.par_chunks_exact_mut((dst_len * 3) as usize)
            .enumerate()
            .for_each(|(y, row)| {
                let src_row = &src[(y as u32 * width * 3) as usize..][..(width * 3) as usize];
                for (o, (start, weights)) in taps.iter().enumerate() {
                    let mut acc = [0.0f32; 3];
                    for (k, &w) in weights.iter().enumerate() {
                        let sx = (*start + k as u32) as usize * 3;
                        acc[0] += w * src_row[sx];
                        acc[1] += w * src_row[sx + 1];
                        acc[2] += w * src_row[sx + 2];
                    }
                    let d = o * 3;
                    row[d] = acc[0];
                    row[d + 1] = acc[1];
                    row[d + 2] = acc[2];
                }
            });
    } else {
        // Column-wise vertical pass. `width` columns, `dst_len` output rows.
        dst.par_chunks_exact_mut((width * 3) as usize)
            .enumerate()
            .for_each(|(oy, row)| {
                let (start, weights) = &taps[oy];
                for x in 0..width as usize {
                    let mut acc = [0.0f32; 3];
                    for (k, &w) in weights.iter().enumerate() {
                        let sy = (*start + k as u32) as usize;
                        let si = (sy * width as usize + x) * 3;
                        acc[0] += w * src[si];
                        acc[1] += w * src[si + 1];
                        acc[2] += w * src[si + 2];
                    }
                    let d = x * 3;
                    row[d] = acc[0];
                    row[d + 1] = acc[1];
                    row[d + 2] = acc[2];
                }
            });
    }
    dst
}

#[inline]
fn lanczos3_kernel(x: f64, a: f64) -> f64 {
    if x == 0.0 {
        1.0
    } else if x.abs() < a {
        let px = std::f64::consts::PI * x;
        (a * px.sin() * (px / a).sin()) / (px * px)
    } else {
        0.0
    }
}

/// The Calibrate inputs a decode exposes — the matrix round-trip seam (§4.1
/// E4b / §8-P3). For an **original** these come from rawler's camera TOML
/// tables; for a **proxy** they come from the proxy's DNG `ColorMatrix1/2`
/// tags and `AsShotNeutral`. The round-trip test asserts they are bit-equal.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedMatrices {
    /// `AsShotNeutral` → `wb_coeffs` (4 entries; index 3 is 0 or NaN-free
    /// padding depending on cpp).
    pub wb_coeffs: [f32; 4],
    /// The as-shot camera profile's `ColorMatrix1..3` as `(illuminant_debug,
    /// flat_matrix)` pairs in slot order. `flat_matrix` is the row-major
    /// `FlatMatrix` values.
    pub color_matrix: Vec<(String, Vec<f32>)>,
    /// `whitelevel` entries as decoded (pre the `u32::MAX` trick).
    pub white_level: Vec<u32>,
    /// `blacklevel` entries as decoded, as f32.
    pub black_level: Vec<f32>,
    /// Whether `photometric == LinearRaw`.
    pub photometric_is_linear: bool,
    /// Decoded raw width.
    pub width: u32,
    /// Decoded raw height.
    pub height: u32,
}

/// Decode `raw_bytes` and extract the [`DecodedMatrices`] the Calibrate step
/// consumes. Used by the matrix round-trip test on both the original and the
/// generated proxy.
pub fn decode_matrices(raw_bytes: &[u8]) -> Result<DecodedMatrices, ProxyError> {
    let source = RawSource::new_from_slice(raw_bytes);
    let decoder = rawler::get_decoder(&source).map_err(|e| ProxyError::Decode(e.to_string()))?;
    let rd = RawDecodeParams::default();
    let raw = decoder
        .raw_image(&source, &rd, false)
        .map_err(|e| ProxyError::Decode(e.to_string()))?;

    let photometric_is_linear = matches!(raw.photometric, RawPhotometricInterpretation::LinearRaw);
    // A generated proxy is the ONLY tagged LinearRaw input; for it the decoded
    // values are already on the DNG rational grid and must be read verbatim. An
    // original (native raw or foreign DNG) is instead passed through the exact
    // write-side quantization the proxy writer will apply, so the two agree
    // bit-for-bit after the round-trip (§4.1/E4b) — not by luck, but because
    // the same `(c * d) as int / d` is applied to the same decoded numbers.
    let is_proxy = photometric_is_linear
        && read_software_tag(raw_bytes).as_deref() == Some(PROXY_SOFTWARE_TAG);

    let wb_coeffs = if is_proxy {
        raw.wb_coeffs
    } else {
        let mut w = raw.wb_coeffs;
        for c in w.iter_mut().take(3) {
            *c = requantize_as_shot(*c);
        }
        w
    };

    // The as-shot camera profile's calibration slots, in slot order
    // (`ColorMatrix1..3`). The proxy carries the original's profiles verbatim,
    // so both sides enumerate the same slots.
    let slots = raw
        .as_shot_camera_profile()
        .map(|profile| profile.unpack(Some(&raw.camera_calibration)))
        .unwrap_or_default();
    let color_matrix: Vec<(String, Vec<f32>)> = slots
        .iter()
        .map(|slot| {
            let matrix = if is_proxy {
                slot.color_matrix.clone()
            } else {
                slot.color_matrix
                    .iter()
                    .map(|&c| requantize_color_matrix(c))
                    .collect()
            };
            (format!("{:?}", slot.illuminant), matrix)
        })
        .collect();

    Ok(DecodedMatrices {
        wb_coeffs,
        color_matrix,
        white_level: raw.whitelevel.0.clone(),
        black_level: raw.blacklevel.levels.iter().map(|r| r.as_f32()).collect(),
        photometric_is_linear,
        width: raw.width as u32,
        height: raw.height as u32,
    })
}

/// The DNG writer's `AsShotNeutral` round-trip applied to one native wb coeff:
/// `Rational::new_f32(1/w, 100000)` stores `n = (1/w * 100000) as u32`, and the
/// DNG decoder reads `w' = 1 / (n / 100000)`. Reproduced here so a native
/// original's reported wb matches its generated proxy's decoded wb bit-for-bit.
#[inline]
fn requantize_as_shot(w: f32) -> f32 {
    if !w.is_finite() || w == 0.0 {
        return w;
    }
    let n = ((1.0 / w) * AS_SHOT_DENOM) as u32;
    1.0 / (n as f32 / AS_SHOT_DENOM)
}

/// The DNG writer's `ColorMatrix` round-trip applied to one matrix entry
/// (rawler `camera_profile_tags::srationals`): `SRational::new((c * 10000)
/// .round() as i32, 10000)` stored, read back as `n / 10000`.
#[inline]
fn requantize_color_matrix(c: f32) -> f32 {
    (c * COLOR_MATRIX_DENOM).round() / COLOR_MATRIX_DENOM
}

/// Read a DNG's TIFF `Software` (tag 305) string, if present. Used by the
/// structural test to assert a generated proxy is tagged
/// [`PROXY_SOFTWARE_TAG`] (§4.2 step 7), the marker the load path keys the
/// `(apply_ungamma=false, apply_calibration=true)` pin on.
pub fn read_software_tag(dng_bytes: &[u8]) -> Option<String> {
    if dng_bytes.is_empty() {
        return None;
    }
    std::panic::catch_unwind(|| {
        let reader = GenericTiffReader::new_with_buffer(dng_bytes, 0, 0, None).ok()?;
        reader
            .get_entry(TiffCommonTag::Software)
            .and_then(|e| e.value.as_string().cloned())
    })
    .ok()
    .flatten()
}

fn jpeg_sof_dimensions(buf: &[u8]) -> Option<(u32, u32, u8)> {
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
            if seg_len < 8 {
                return None;
            }
            let h = u16::from_be_bytes([buf[i + 3], buf[i + 4]]) as u32;
            let w = u16::from_be_bytes([buf[i + 5], buf[i + 6]]) as u32;
            let comps = buf[i + 7];
            return Some((w, h, comps));
        }
        i += seg_len;
    }
    None
}

/// Validates every TIFF IFD and embedded JPEG stream inside `buf` so a crafted
/// `.pxy.dng` cannot pair a bounded `LinearRaw` IFD with an oversized embedded
/// JPEG preview (which Quick Cull's `cull.rs` inspects directly).
fn validate_tiff_ifds_and_embedded_jpegs(buf: &[u8]) -> Result<(), ProxyError> {
    let le = match buf.get(..4) {
        Some([0x49, 0x49, 0x2A, 0x00]) => true,
        Some([0x4D, 0x4D, 0x00, 0x2A]) => false,
        _ => return Err(ProxyError::Decode("invalid TIFF byte-order header".into())),
    };
    let rd16 = |o: usize| -> Option<u32> {
        let b: [u8; 2] = buf.get(o..o + 2)?.try_into().ok()?;
        Some(u32::from(if le {
            u16::from_le_bytes(b)
        } else {
            u16::from_be_bytes(b)
        }))
    };
    let rd32 = |o: usize| -> Option<u32> {
        let b: [u8; 4] = buf.get(o..o + 4)?.try_into().ok()?;
        Some(if le {
            u32::from_le_bytes(b)
        } else {
            u32::from_be_bytes(b)
        })
    };
    let rd_values = |entry_off: usize| -> Option<Vec<u32>> {
        let ty = rd16(entry_off + 2)?;
        let count = rd32(entry_off + 4)? as usize;
        if count > 4096 {
            return None;
        }
        match ty {
            3 => {
                // SHORT (2 bytes each): inline in value slot when count <= 2.
                if count <= 2 {
                    let mut out = Vec::with_capacity(count);
                    for j in 0..count {
                        out.push(rd16(entry_off + 8 + j * 2)?);
                    }
                    Some(out)
                } else {
                    let base = rd32(entry_off + 8)? as usize;
                    let mut out = Vec::with_capacity(count);
                    for j in 0..count {
                        out.push(rd16(base.checked_add(j * 2)?)?);
                    }
                    Some(out)
                }
            }
            4 | 13 => {
                // LONG / IFD (4 bytes each): inline when count == 1.
                if count == 1 {
                    Some(vec![rd32(entry_off + 8)?])
                } else if count == 0 {
                    Some(Vec::new())
                } else {
                    let base = rd32(entry_off + 8)? as usize;
                    let mut out = Vec::with_capacity(count);
                    for j in 0..count {
                        out.push(rd32(base.checked_add(j * 4)?)?);
                    }
                    Some(out)
                }
            }
            _ => None,
        }
    };

    let root = rd32(4).ok_or_else(|| ProxyError::Decode("truncated TIFF header".into()))?;
    let mut queue = vec![root];
    let mut seen = std::collections::HashSet::new();

    while let Some(ifd) = queue.pop() {
        if ifd == 0 || !seen.insert(ifd) {
            continue;
        }
        if seen.len() > 64 {
            return Err(ProxyError::Decode(
                "proxy DNG exceeds maximum IFD count".into(),
            ));
        }
        let ifd_off = ifd as usize;
        let n = rd16(ifd_off)
            .ok_or_else(|| ProxyError::Decode("truncated TIFF IFD entry count".into()))?
            as usize;

        let mut compression = 0u32;
        let mut strip_offsets: Vec<u32> = Vec::new();
        let mut strip_counts: Vec<u32> = Vec::new();
        let mut tile_offsets: Vec<u32> = Vec::new();
        let mut tile_counts: Vec<u32> = Vec::new();
        let mut old_jpeg_off: Option<u32> = None;
        let mut old_jpeg_len: Option<u32> = None;

        for idx in 0..n {
            let e = ifd_off
                .checked_add(2)
                .and_then(|x| x.checked_add(idx.checked_mul(12)?))
                .ok_or_else(|| ProxyError::Decode("TIFF IFD offset overflow".into()))?;
            let tag =
                rd16(e).ok_or_else(|| ProxyError::Decode("truncated TIFF IFD entry".into()))?;
            match tag {
                256 | 257 => {
                    let vals = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid IFD dimension tag".into()))?;
                    let dim = vals.first().copied().unwrap_or(0);
                    if dim == 0 || dim > PROXY_LONG_EDGE {
                        return Err(ProxyError::Decode(format!(
                            "proxy DNG IFD dimension {dim} exceeds PROXY_LONG_EDGE ({PROXY_LONG_EDGE})"
                        )));
                    }
                }
                259 => {
                    if let Some(vals) = rd_values(e) {
                        compression = vals.first().copied().unwrap_or(0);
                    }
                }
                273 => {
                    strip_offsets = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid StripOffsets tag".into()))?;
                }
                279 => {
                    strip_counts = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid StripByteCounts tag".into()))?;
                }
                324 => {
                    tile_offsets = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid TileOffsets tag".into()))?;
                }
                325 => {
                    tile_counts = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid TileByteCounts tag".into()))?;
                }
                513 => {
                    old_jpeg_off = rd_values(e).and_then(|v| v.first().copied());
                }
                514 => {
                    old_jpeg_len = rd_values(e).and_then(|v| v.first().copied());
                }
                330 => {
                    let subs = rd_values(e)
                        .ok_or_else(|| ProxyError::Decode("invalid SubIFDs tag".into()))?;
                    if subs.len() > 16 {
                        return Err(ProxyError::Decode("too many SubIFDs in proxy DNG".into()));
                    }
                    queue.extend(subs);
                }
                _ => {}
            }
        }

        let check_jpeg_span = |off: u32, len: u32| -> Result<(), ProxyError> {
            let start = off as usize;
            let end = start
                .checked_add(len as usize)
                .ok_or_else(|| ProxyError::Decode("JPEG span overflow".into()))?;
            let slice = buf
                .get(start..end)
                .ok_or_else(|| ProxyError::Decode("JPEG span out of bounds".into()))?;
            let (w, h, comps) = jpeg_sof_dimensions(slice).ok_or_else(|| {
                ProxyError::Decode("malformed JPEG stream inside proxy DNG".into())
            })?;
            if w == 0
                || h == 0
                || w > PROXY_LONG_EDGE
                || h > PROXY_LONG_EDGE
                || !(1..=4).contains(&comps)
            {
                return Err(ProxyError::Decode(format!(
                    "proxy DNG JPEG stream {w}x{h}x{comps} exceeds PROXY_LONG_EDGE ({PROXY_LONG_EDGE})"
                )));
            }
            Ok(())
        };

        if matches!(compression, 6 | 7) {
            if strip_offsets.len() != strip_counts.len() || tile_offsets.len() != tile_counts.len()
            {
                return Err(ProxyError::Decode(
                    "mismatched strip/tile offset and byte-count arrays".into(),
                ));
            }
            for (&off, &len) in strip_offsets.iter().zip(strip_counts.iter()) {
                check_jpeg_span(off, len)?;
            }
            for (&off, &len) in tile_offsets.iter().zip(tile_counts.iter()) {
                check_jpeg_span(off, len)?;
            }
        }
        if old_jpeg_off.is_some() || old_jpeg_len.is_some() {
            let (Some(off), Some(len)) = (old_jpeg_off, old_jpeg_len) else {
                return Err(ProxyError::Decode(
                    "incomplete JPEGInterchangeFormat tags in proxy DNG".into(),
                ));
            };
            check_jpeg_span(off, len)?;
        }

        let next_pos = ifd_off
            .checked_add(2)
            .and_then(|x| x.checked_add(n.checked_mul(12)?))
            .ok_or_else(|| ProxyError::Decode("TIFF next-IFD offset overflow".into()))?;
        let next_ifd = rd32(next_pos)
            .ok_or_else(|| ProxyError::Decode("truncated TIFF next-IFD pointer".into()))?;
        if next_ifd != 0 {
            queue.push(next_ifd);
        }
    }
    Ok(())
}

/// Validates that `dng_bytes` is a structurally bounded RapidRawCloud smart
/// preview DNG before caching or decoding it (§4.2 / §4.3):
/// - `Software` TIFF tag equals [`PROXY_SOFTWARE_TAG`];
/// - every IFD and embedded JPEG stream fits within [`PROXY_LONG_EDGE`];
/// - dry-run `rawler` metadata decode (`dummy = true`, no pixel buffer
///   allocation) parses cleanly without panicking;
/// - 3-channel (`cpp == 3`), 16-bit (`bps == 16`),
///   [`RawPhotometricInterpretation::LinearRaw`];
/// - non-zero dimensions with `width.max(height) <= PROXY_LONG_EDGE`, bounded
///   checked sample count (`width * height * cpp <= PROXY_LONG_EDGE² * 3`),
///   and any crop/active-area rectangles contained within `(width, height)`.
///
/// Returns the validated `(width, height)` of the proxy DNG.
pub fn validate_proxy_dng(dng_bytes: &[u8]) -> Result<(u32, u32), ProxyError> {
    if dng_bytes.is_empty() {
        return Err(ProxyError::Decode("empty proxy DNG".into()));
    }

    let inspected = std::panic::catch_unwind(|| -> Result<(u32, u32), ProxyError> {
        validate_tiff_ifds_and_embedded_jpegs(dng_bytes)?;
        let tiff = GenericTiffReader::new_with_buffer(dng_bytes, 0, 0, None)
            .map_err(|e| ProxyError::Decode(e.to_string()))?;
        let software = tiff
            .get_entry(TiffCommonTag::Software)
            .and_then(|e| e.value.as_string());
        if software.map(String::as_str) != Some(PROXY_SOFTWARE_TAG) {
            return Err(ProxyError::Decode(
                "missing RapidRawCloud/pxy1 Software tag".into(),
            ));
        }
        for ifd in tiff.find_ifds_with_tag(TiffCommonTag::NewSubFileType) {
            if let Some(entry) = ifd.get_entry(TiffCommonTag::NewSubFileType) {
                // Bit 2 (`0x4`) marks transparency (`4`) and semantic (`0x10004`)
                // mask subimages in DNG 1.7. `rawler` skips masks during
                // metadata-only (`dummy = true`) inspection but decodes them on
                // open, and the smart-preview writer never emits mask subimages.
                if entry.force_u32(0) & 0x4 != 0 {
                    return Err(ProxyError::Unsupported(
                        "proxy DNG must not contain mask subimages".into(),
                    ));
                }
            }
        }

        let source = RawSource::new_from_slice(dng_bytes);
        let decoder =
            rawler::get_decoder(&source).map_err(|e| ProxyError::Decode(e.to_string()))?;
        let raw = decoder
            .raw_image(&source, &RawDecodeParams::default(), true)
            .map_err(|e| ProxyError::Decode(e.to_string()))?;

        if !matches!(raw.photometric, RawPhotometricInterpretation::LinearRaw) {
            return Err(ProxyError::Unsupported(
                "proxy DNG must use LinearRaw photometric interpretation".into(),
            ));
        }
        if raw.cpp != 3 || raw.bps != 16 {
            return Err(ProxyError::Unsupported(format!(
                "proxy DNG must be 3-channel 16-bit (got cpp={}, bps={})",
                raw.cpp, raw.bps
            )));
        }
        if raw.width == 0 || raw.height == 0 {
            return Err(ProxyError::Decode("proxy DNG has zero dimensions".into()));
        }
        let max_edge = PROXY_LONG_EDGE as usize;
        if raw.width > max_edge || raw.height > max_edge {
            return Err(ProxyError::Decode(format!(
                "proxy DNG dimensions {}x{} exceed PROXY_LONG_EDGE ({PROXY_LONG_EDGE})",
                raw.width, raw.height
            )));
        }
        let max_samples = max_edge * max_edge * 3;
        let samples = raw
            .width
            .checked_mul(raw.height)
            .and_then(|px| px.checked_mul(raw.cpp))
            .ok_or_else(|| ProxyError::Decode("proxy DNG sample count overflow".into()))?;
        if samples == 0 || samples > max_samples {
            return Err(ProxyError::Decode(format!(
                "proxy DNG sample count {samples} exceeds max {max_samples}"
            )));
        }
        for area in [raw.active_area, raw.crop_area].into_iter().flatten() {
            let end_x = area.p.x.checked_add(area.d.w);
            let end_y = area.p.y.checked_add(area.d.h);
            if area.d.w == 0
                || area.d.h == 0
                || end_x.is_none_or(|x| x > raw.width)
                || end_y.is_none_or(|y| y > raw.height)
            {
                return Err(ProxyError::Decode(
                    "proxy DNG crop/active area exceeds image bounds".into(),
                ));
            }
        }
        Ok((raw.width as u32, raw.height as u32))
    });

    match inspected {
        Ok(res) => res,
        Err(_) => Err(ProxyError::Decode(
            "rawler panicked inspecting proxy DNG header".into(),
        )),
    }
}

/// Validates both the [`validate_proxy_dng`] header bounds and full pixel
/// decompression/develop of `dng_bytes` within [`PROXY_LONG_EDGE`]. Used by
/// worker reconciliation before recording an existing legacy `.pxy.dng` as
/// healthy so corrupt strip payloads trigger regeneration from the verified
/// original instead of poisoning future cycles.
pub fn validate_proxy_dng_decodable(dng_bytes: &[u8]) -> Result<(u32, u32), ProxyError> {
    let header_dims = validate_proxy_dng(dng_bytes)?;
    let decoded = std::panic::catch_unwind(|| -> Result<(u32, u32), ProxyError> {
        let source = RawSource::new_from_slice(dng_bytes);
        let decoder =
            rawler::get_decoder(&source).map_err(|e| ProxyError::Decode(e.to_string()))?;
        let raw = decoder
            .raw_image(&source, &RawDecodeParams::default(), false)
            .map_err(|e| ProxyError::Decode(e.to_string()))?;
        let dims = (raw.width as u32, raw.height as u32);
        if dims != header_dims {
            return Err(ProxyError::Decode(format!(
                "decoded proxy dims {}x{} disagree with header {}x{}",
                dims.0, dims.1, header_dims.0, header_dims.1
            )));
        }
        let developed = RawDevelop::default()
            .develop_image(raw)
            .map_err(|e| ProxyError::Develop(e.to_string()))?;
        let dev_dim = developed.dim();
        let (dw, dh) = (dev_dim.w as u32, dev_dim.h as u32);
        if dw == 0 || dh == 0 || dw.max(dh) > PROXY_LONG_EDGE {
            return Err(ProxyError::Develop(format!(
                "developed proxy dims {dw}x{dh} exceed {PROXY_LONG_EDGE}px limit"
            )));
        }
        Ok((dw, dh))
    });
    match decoded {
        Ok(res) => res,
        Err(_) => Err(ProxyError::Decode(
            "rawler panicked decoding proxy DNG pixels".into(),
        )),
    }
}

/// Measures the original displayed `(orig_width, orig_height)` using the exact
/// §2.2 / §4.2 step 1–3 develop + orientation provenance as
/// [`generate_proxy_with`], without downscaling or encoding `.pxy.dng` / JPEG
/// thumbnails. Used by the worker to reconcile missing dimensions once when a
/// `.pxy.dng` already exists in the bucket from an older build.
pub fn measure_original_dimensions(raw_bytes: &[u8]) -> Result<(u32, u32), ProxyError> {
    let source = RawSource::new_from_slice(raw_bytes);
    let decoder = rawler::get_decoder(&source).map_err(|e| ProxyError::Decode(e.to_string()))?;
    let rd = RawDecodeParams::default();
    let mut raw_image = decoder
        .raw_image(&source, &rd, false)
        .map_err(|e| ProxyError::Decode(e.to_string()))?;
    let metadata = decoder
        .raw_metadata(&source, &rd)
        .map_err(|e| ProxyError::Decode(e.to_string()))?;
    let orientation = metadata
        .exif
        .orientation
        .and_then(Orientation::from_u16)
        .unwrap_or(Orientation::Normal);
    for level in raw_image.whitelevel.0.iter_mut() {
        *level = u32::MAX;
    }
    let developer = RawDevelop::new_with(&[
        ProcessingStep::Rescale,
        ProcessingStep::Demosaic,
        ProcessingStep::CropActiveArea,
        ProcessingStep::CropDefault,
    ]);
    let intermediate = developer
        .develop_image(raw_image)
        .map_err(|e| ProxyError::Develop(e.to_string()))?;
    let dim = intermediate.dim();
    let (cam_w, cam_h) = (dim.w as u32, dim.h as u32);
    if cam_w == 0 || cam_h == 0 {
        return Err(ProxyError::Develop(
            "develop produced an empty image".into(),
        ));
    }
    Ok(if orientation_swaps_axes(orientation) {
        (cam_h, cam_w)
    } else {
        (cam_w, cam_h)
    })
}

/// The original's as-shot exposure a proxy carries ([`crate::as_shot`]), or
/// `None` when `dng_bytes` holds no valid record (a proxy generated before
/// the record existed, or not a proxy). The app's proxy-mode as-shot reader
/// takes this in place of the exposure the proxy itself yields (§4.4).
pub fn read_as_shot_exposure(dng_bytes: &[u8]) -> Option<AsShotExposure> {
    let reader = GenericTiffReader::new_with_buffer(dng_bytes, 0, 0, None).ok()?;
    match &reader.get_entry(DngTag::DNGPrivateData)?.value {
        Value::Byte(data) | Value::Undefined(data) => AsShotExposure::decode(data),
        _ => None,
    }
}

/// Reads the IFD0 `DNGPrivateData` [`AsShotExposure`] record directly from
/// `dng_path` by seeking only through the TIFF header and root IFD table
/// (at most `MAX_TIFF_IFD_ENTRIES` 12-byte entries + 24 payload bytes),
/// avoiding a full-file heap read while distinguishing `Err(io_err)` from a
/// readable file that lacks a valid record (`Ok(None)`).
pub fn read_as_shot_exposure_from_path(
    dng_path: &std::path::Path,
) -> std::io::Result<Option<AsShotExposure>> {
    use std::io::{Read, Seek, SeekFrom};

    const DNG_PRIVATE_DATA_TAG: u16 = 50740;
    const RECORD_BYTES: u32 = 24;
    const MAX_ROOT_IFD_ENTRIES: usize = 4_096;

    let mut file = std::fs::File::open(dng_path)?;
    let file_len = file.metadata()?.len();
    if file_len < 8 {
        return Ok(None);
    }
    let mut hdr = [0u8; 8];
    file.read_exact(&mut hdr)?;
    let le = match (&hdr[0..2], &hdr[2..4]) {
        (b"II", [0x2A, 0x00]) => true,
        (b"MM", [0x00, 0x2A]) => false,
        _ => return Ok(None),
    };
    let rd_u16 = |b: &[u8]| -> u16 {
        let arr = [b[0], b[1]];
        if le {
            u16::from_le_bytes(arr)
        } else {
            u16::from_be_bytes(arr)
        }
    };
    let rd_u32 = |b: &[u8]| -> u32 {
        let arr = [b[0], b[1], b[2], b[3]];
        if le {
            u32::from_le_bytes(arr)
        } else {
            u32::from_be_bytes(arr)
        }
    };

    let ifd0_off = u64::from(rd_u32(&hdr[4..8]));
    if ifd0_off.saturating_add(2) > file_len {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(ifd0_off))?;
    let mut count_buf = [0u8; 2];
    file.read_exact(&mut count_buf)?;
    let entry_count = usize::from(rd_u16(&count_buf));
    if entry_count > MAX_ROOT_IFD_ENTRIES {
        return Ok(None);
    }
    let table_bytes = entry_count * 12;
    if ifd0_off
        .saturating_add(2)
        .saturating_add(table_bytes as u64)
        > file_len
    {
        return Ok(None);
    }
    let mut table = vec![0u8; table_bytes];
    file.read_exact(&mut table)?;
    for entry in table.as_chunks::<12>().0 {
        let tag = rd_u16(&entry[0..2]);
        if tag != DNG_PRIVATE_DATA_TAG {
            continue;
        }
        let typ = rd_u16(&entry[2..4]);
        let count = rd_u32(&entry[4..8]);
        if !matches!(typ, 1 | 7) || count != RECORD_BYTES {
            return Ok(None);
        }
        let data_off = u64::from(rd_u32(&entry[8..12]));
        if data_off.saturating_add(u64::from(RECORD_BYTES)) > file_len {
            return Ok(None);
        }
        file.seek(SeekFrom::Start(data_off))?;
        let mut payload = [0u8; RECORD_BYTES as usize];
        file.read_exact(&mut payload)?;
        return Ok(AsShotExposure::decode(&payload));
    }
    Ok(None)
}

/// A tiny LinearRaw proxy written by the real DNG writer, built the way
/// `generate_proxy_with` builds one (no corpus needed). Exposed for
/// cross-crate integration tests (`src-tauri/tests/`).
#[doc(hidden)]
pub fn synthetic_proxy_dng(as_shot_exposure: &AsShotExposure) -> Vec<u8> {
    synthetic_proxy_dng_with_dims(8, 6, as_shot_exposure)
}

/// Same as [`synthetic_proxy_dng`] with explicit `(w, h)` dimensions (used by
/// validation tests to construct both valid and oversized tagged DNGs).
#[doc(hidden)]
pub fn synthetic_proxy_dng_with_dims(
    w: usize,
    h: usize,
    as_shot_exposure: &AsShotExposure,
) -> Vec<u8> {
    let pix = PixU16::new_with(vec![1000u16; w * h * 3], w * 3, h);
    let mut raw = RawImage::new(
        rawler::decoders::Camera::default(),
        pix,
        3,
        [1.0, 1.0, 1.0, f32::NAN],
        RawPhotometricInterpretation::LinearRaw,
        Some(BlackLevel::new(&[0u32, 0, 0], 1, 1, 3)),
        Some(WhiteLevel(vec![PROXY_WHITE_LEVEL as u32; 3])),
        false,
    );
    raw.bps = 16;
    write_proxy_dng(
        &raw,
        &rawler::decoders::RawMetadata::default(),
        Orientation::Normal,
        None,
        as_shot_exposure,
    )
    .expect("write synthetic proxy")
}

/// Synthetic DNG original carrying an explicit `BaselineExposure` SRATIONAL tag
/// (used by tests covering legacy zero-baseline `AsShotExposure` reconciliation).
#[doc(hidden)]
pub fn synthetic_dng_with_baseline_exposure(
    w: usize,
    h: usize,
    baseline_ev: (i32, i32),
) -> Vec<u8> {
    let pix = PixU16::new_with(vec![1000u16; w * h * 3], w * 3, h);
    let mut raw = RawImage::new(
        rawler::decoders::Camera::default(),
        pix,
        3,
        [1.0, 1.0, 1.0, f32::NAN],
        RawPhotometricInterpretation::LinearRaw,
        Some(BlackLevel::new(&[0u32, 0, 0], 1, 1, 3)),
        Some(WhiteLevel(vec![PROXY_WHITE_LEVEL as u32; 3])),
        false,
    );
    raw.bps = 16;
    let mut buf = Cursor::new(Vec::new());
    {
        let mut dng = DngWriter::new(&mut buf, DNG_VERSION_V1_6).expect("dng writer");
        let compression = CompressionParams::default();
        {
            let mut sub = dng.subframe(0);
            sub.raw_image(
                &raw,
                CropMode::None,
                DngCompression::Lossless,
                DngPhotometricConversion::Original,
                &compression,
            )
            .expect("write subframe");
            sub.finalize().expect("finalize subframe");
        }
        dng.load_base_tags(&raw).expect("load base tags");
        dng.root_ifd_mut()
            .add_tag(ExifTag::Orientation, Orientation::Normal.to_u16());
        dng.root_ifd_mut().add_tag(
            DngTag::BaselineExposure,
            rawler::formats::tiff::SRational::new(baseline_ev.0, baseline_ev.1),
        );
        dng.close().expect("close dng");
    }
    buf.into_inner()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_scale_is_long_edge_ratio() {
        // 6000px original → 2560px proxy.
        let s = proxy_scale(6000, 2560);
        assert!((s - (2560.0 / 6000.0)).abs() < 1e-6, "proxy_scale ratio");
        // Degenerate original long edge is a safe identity, never a divide by
        // zero (no panics in library paths).
        assert_eq!(proxy_scale(0, 2560), 1.0);
    }

    #[test]
    fn default_params_match_documented_constants() {
        let p = ProxyParams::default();
        assert_eq!(p.long_edge, PROXY_LONG_EDGE);
        assert_eq!(p.small_edge, THUMB_SMALL_EDGE);
        assert_eq!(p.medium_edge, THUMB_MEDIUM_EDGE);
        assert_eq!(p.jpeg_quality, THUMB_JPEG_QUALITY);
    }

    #[test]
    fn proxy_white_level_gives_half_nominal_white() {
        // Nominal white quantizes to 32767/65535 ≈ 0.5 → one stop of
        // above-nominal headroom survives in [0, 65535] (§4.2 step 4/7).
        let nominal = PROXY_WHITE_LEVEL as f32 / u16::MAX as f32;
        assert!((nominal - 0.5).abs() < 0.01, "nominal white ≈ 0.5");
        assert_eq!(PROXY_BLACK_LEVEL, 0);
    }

    /// §4.4: the original's as-shot exposure survives the DNG writer and is
    /// found again by `read_as_shot_exposure`, next to the proxy marker.
    #[test]
    fn as_shot_exposure_round_trips_through_the_dng_writer() {
        let exposure = AsShotExposure {
            scene_referred: true,
            dng_baseline: Some(0.5),
            highlight_preservation: 0.66,
        };
        let dng = synthetic_proxy_dng(&exposure);
        assert_eq!(read_software_tag(&dng).as_deref(), Some(PROXY_SOFTWARE_TAG));
        assert_eq!(read_as_shot_exposure(&dng), Some(exposure));
    }

    /// Another writer's `DNGPrivateData`, or bytes that are not a TIFF at
    /// all, yield no record rather than a value the render would use.
    #[test]
    fn foreign_private_data_or_garbage_yields_no_as_shot_exposure() {
        let exposure = AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 1.0,
        };
        let mut dng = synthetic_proxy_dng(&exposure);
        let creator = b"RapidRawCloud\0";
        let at = dng
            .windows(creator.len())
            .position(|w| w == creator)
            .expect("record present");
        dng[at] = b'X';
        assert_eq!(read_as_shot_exposure(&dng), None);
        assert_eq!(read_as_shot_exposure(b"not a tiff"), None);
        assert_eq!(read_as_shot_exposure(&[]), None);
    }

    #[test]
    fn validate_proxy_dng_rejects_mask_subimages() {
        let valid = synthetic_proxy_dng(&AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        });
        assert!(validate_proxy_dng(&valid).is_ok());

        // Locate the root IFD's `NewSubFileType` (TIFF tag 254 = 0x00FE, type
        // LONG = 4, count = 1, inline value = 0) and flip it to a transparency
        // mask (`4`) and a semantic mask (`0x10004`). Because `synthetic_proxy_dng`
        // writes a little-endian TIFF (`II\x2a\x00`), the 12-byte IFD entry is
        // `[0xFE, 0x00, 0x04, 0x00, 0x01, 0x00, 0x00, 0x00, val_le32...]`.
        let needle = [0xFE, 0x00, 0x04, 0x00, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0];
        let pos = valid
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("NewSubFileType entry in synthetic proxy DNG");

        for mask_subfile_type in [4u32, 0x10004u32] {
            let mut mutated = valid.clone();
            mutated[pos + 8..pos + 12].copy_from_slice(&mask_subfile_type.to_le_bytes());
            let err = validate_proxy_dng(&mutated)
                .expect_err("mask NewSubFileType must be rejected by validate_proxy_dng");
            assert!(
                err.to_string().contains("mask"),
                "unexpected error for subfile type {mask_subfile_type:#x}: {err}"
            );
        }
    }

    #[test]
    fn path_exposure_readers_parse_metadata_without_full_buffer() {
        let exp = AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.75,
        };
        let mut dng = synthetic_proxy_dng_with_dims(24, 16, &exp);
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("test.pxy.dng");
        std::fs::write(&p, &dng).unwrap();

        assert_eq!(read_as_shot_exposure_from_path(&p).unwrap(), Some(exp));
        assert_eq!(
            AsShotExposure::from_original_path(&p),
            AsShotExposure::from_original_bytes(&dng),
        );

        let creator = b"RapidRawCloud\0";
        let at = dng
            .windows(creator.len())
            .position(|w| w == creator)
            .unwrap();
        dng[at] = b'X';
        std::fs::write(&p, &dng).unwrap();
        assert_eq!(read_as_shot_exposure_from_path(&p).unwrap(), None);
    }
}
