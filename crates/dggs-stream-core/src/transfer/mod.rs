//! How raster pixels are transferred onto grid cells, independent of the grid.
//!
//! - [`TransferMode::Auto`] (the default): resolves on
//!   the open raster from `cell_area / pixel_area` (bilinear `Interpolate` for continuous
//!   scans below 1:1, weighted `Overlay` otherwise) while respecting scan options such as
//!   spectral formulas, sampling, count-weighted histograms and partitions, which need
//!   `AssignCenters`. Compaction runs in every mode: `Interpolate` and `Overlay` group
//!   their finished cells by parent like the default kernel does.
//! - [`TransferMode::AssignCenters`]: each pixel
//!   (or sub-pixel sample) is indexed to the cell holding its center and aggregated there.
//!   This is the single-pass horizon kernel in [`crate::aggregator::multi_horizon`];
//!   nothing in this module runs for it.
//! - [`TransferMode::Interpolate`]: each cell whose center lies on the raster takes the raster
//!   value interpolated at its center, or across a sub-cell quadrature [`SamplingPattern`](crate::aggregator::SamplingPattern)
//!   inside its projected cell polygon. For cells finer than or comparable to the pixels,
//!   where center assignment leaves empty cells or misses intra-cell spread.
//! - [`TransferMode::Overlay`]: each cell aggregates the pixels it overlaps, weighted by
//!   the overlapped fraction of each pixel, computed exactly from the cell's polygon in
//!   pixel space. With `mass_preserve`, every pixel's weights are normalized to sum to
//!   one, so the cells' `sum` column adds up to the raster's total.
//!
//! Both non-default modes walk the raster in bands of rows, list the cells of each band
//! from the band's bounding box, and hold only that band's pixels and the cells still
//! open across band edges, so memory stays flat in the raster's height.

mod clip;
mod partial;
pub(crate) use partial::OverlayPartial;
pub(crate) use stream::Filters;
mod interp;
mod stream;
mod window;

pub use clip::{pixel_overlaps, polygon_area};
pub use interp::{interpolate, Interpolation};
pub(crate) use stream::{ground_area_overlay, OverlapParallelism};
pub use stream::{
    scan_ground_area_categorical_overlay, scan_ground_area_overlay, OverlapCache,
    TransferAccumulator, TransferBlocks, TransferChunk, TransferStream,
    DEFAULT_OVERLAP_CACHE_BYTES,
};
pub use window::RowWindow;

use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::histogram::HistogramWeight;
use crate::raster::mosaic::MosaicReader;
use tiff::tags::SampleFormat;

/// `cell_area / pixel_area` below which `transfer = "auto"` (the default) interpolates a
/// continuous scan at cell centers (bilinear): cells smaller than pixels would mostly hold
/// no pixel center, and interpolation gives a smooth value per cell at a fraction of
/// overlay's cost. At and above it, and for categorical scans at every ratio, `auto` runs
/// weighted `Overlay`.
///
/// Center assignment is never chosen by ratio (above ~20:1, `overlay` is both more
/// accurate and faster across all four grids — e.g., on CONUS 30 m at ~100 px/cell,
/// `overlay` is 1.29x faster on H3 r9, 2.23x on A5 r14, 1.07x on S2 r15, and tied on
/// HEALPix r14, and 1.38–1.49x faster on H3 r7/r8 at ~785–5,500 px/cell; in the ~1:1–16:1
/// band, `assign_centers` can be faster — e.g., 1.18x at ~16:1 on H3 r10 — at the cost of
/// edge/area accuracy).
pub const AUTO_INTERPOLATE_MAX_RATIO: f64 = 1.0;

/// Above this cell diameter bound (`GridSpec::max_cell_diameter_km`, about four times a
/// typical edge) `overlay` assigns whole pixels to cells by center: the edges of such
/// cells bend by more than a kilometer from the straight lines the polygon clipping
/// assumes, and a pixel is negligible next to the cell.
pub(crate) const COARSE_CELL_DIAMETER_KM: f64 = 500.0;

/// How pixels are transferred onto cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TransferMode {
    /// Aggregate each pixel into the cell holding its center.
    AssignCenters,
    /// Give each cell the raster value interpolated at its center.
    Interpolate(Interpolation),
    /// Aggregate, for each cell, the pixels it overlaps.
    Overlay {
        /// Weight each pixel by the fraction of it the cell covers (`true`, the
        /// default), or count every pixel the cell touches once (`false`).
        weighted: bool,
        /// Normalize each pixel's weights across cells to sum to one, so `sum` is
        /// conserved exactly.
        mass_preserve: bool,
    },
    /// Choose between [`Self::Interpolate`], [`Self::AssignCenters`], and
    /// [`Self::OVERLAY`] automatically from cell-to-pixel area ratio and scan options.
    #[default]
    Auto,
}

impl TransferMode {
    /// The accepted mode names, for error messages.
    pub const EXPECTED: &'static str = "'assign_centers', 'interpolate', 'overlay' or 'auto'";

    /// The area-weighted overlay.
    pub const OVERLAY: Self = Self::Overlay {
        weighted: true,
        mass_preserve: false,
    };

    /// Build a mode from the user-facing options: `transfer` (`auto` when `None`, or
    /// `assign_centers`, `interpolate`, `overlay`), `interpolation` (`nearest`, `bilinear`,
    /// `bicubic`, `lanczos`; default `bilinear`), `overlay_weighted` (default `true`) and
    /// `mass_preserve` (default `false`). An option that does not belong to the chosen
    /// mode is an error.
    pub fn from_options(
        transfer: Option<&str>,
        interpolation: Option<&str>,
        overlay_weighted: Option<bool>,
        mass_preserve: Option<bool>,
    ) -> Result<Self> {
        let invalid = |message: String| DggsStreamError::InvalidParameter(message);
        let name = transfer.map(|t| t.trim().to_ascii_lowercase().replace('-', "_"));
        let mode = match name.as_deref() {
            None | Some("auto") => Self::Auto,
            Some("assign_centers" | "assign" | "centers" | "centres") => Self::AssignCenters,
            Some("interpolate" | "interpolation" | "resample") => {
                Self::Interpolate(match interpolation {
                    None => Interpolation::Bilinear,
                    Some(method) => Interpolation::parse(method).ok_or_else(|| {
                        invalid(format!(
                            "Invalid interpolation '{method}': expected {}",
                            Interpolation::EXPECTED
                        ))
                    })?,
                })
            }
            // The interpolation methods are accepted as transfer names too.
            Some(method) if Interpolation::parse(method).is_some() && interpolation.is_none() => {
                Self::Interpolate(Interpolation::parse(method).unwrap_or_default())
            }
            Some("overlay") => Self::Overlay {
                weighted: overlay_weighted.unwrap_or(true),
                mass_preserve: mass_preserve.unwrap_or(false),
            },
            // Not a name: `sampling` is an option on `'assign_centers'` and `'interpolate'`,
            // while the interpolation transfer mode itself is `'interpolate'`.
            Some("sample" | "sampling") => {
                return Err(invalid(format!(
                    "Invalid transfer '{}': use 'interpolate' to interpolate at each cell \
                     (`sampling` is a separate option that works with 'assign_centers' and \
                     'interpolate'); expected {}",
                    name.as_deref().unwrap_or_default(),
                    Self::EXPECTED
                )))
            }
            Some(other) => {
                return Err(invalid(format!(
                    "Invalid transfer '{other}': expected {}",
                    Self::EXPECTED
                )))
            }
        };
        if interpolation.is_some() && !matches!(mode, Self::Interpolate(_)) {
            return Err(invalid("interpolation needs transfer 'interpolate'".into()));
        }
        if (overlay_weighted.is_some() || mass_preserve.is_some())
            && !matches!(mode, Self::Overlay { .. })
        {
            return Err(invalid(
                "overlay_weighted and mass_preserve need transfer 'overlay'".into(),
            ));
        }
        if let Self::Overlay {
            weighted: false,
            mass_preserve: true,
        } = mode
        {
            return Err(invalid(
                "mass_preserve needs area weights: it cannot be combined with \
                 overlay_weighted false"
                    .into(),
            ));
        }
        Ok(mode)
    }

    /// Whether this is pixel-center assignment (`AssignCenters`).
    pub fn is_assign_centers(&self) -> bool {
        matches!(self, Self::AssignCenters)
    }

    /// Whether this mode asks the engine to choose a concrete transfer mode automatically.
    pub fn is_auto(&self) -> bool {
        matches!(self, Self::Auto)
    }

    /// Resolve `Self::Auto` for a standard single-band continuous or categorical mosaic
    /// scan, returning concrete modes unchanged.
    pub fn resolve_for_mosaic(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
        categorical: bool,
    ) -> Self {
        self.resolve_for_mosaic_with(mosaic, config, categorical, true, 1, false)
    }

    /// Resolve `Self::Auto` for a continuous `ground_area` scan (`Interpolate` is
    /// unsupported there, so resolution stays between [`Self::AssignCenters`] and
    /// [`Self::OVERLAY`]).
    pub fn resolve_for_ground_area(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
    ) -> Self {
        self.resolve_for_ground_area_with(mosaic, config, false)
    }

    /// Resolve `Self::Auto` for a categorical `ground_area` scan (`Interpolate` is
    /// unsupported there, so resolution stays between [`Self::AssignCenters`] and
    /// [`Self::OVERLAY`], while respecting exact 64-bit class IDs).
    pub fn resolve_for_ground_area_categorical(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
    ) -> Self {
        self.resolve_for_ground_area_with(mosaic, config, true)
    }

    fn resolve_for_ground_area_with(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
        categorical: bool,
    ) -> Self {
        if !self.is_auto() {
            return *self;
        }
        // Ground-area overlay does not compact.
        if config.should_compact_children() {
            return Self::AssignCenters;
        }
        let resolved = self.resolve_for_mosaic_with(mosaic, config, categorical, false, 1, true);
        if matches!(resolved, Self::Overlay { .. })
            && config.valid_coverage_threshold.is_none()
            && ground_area_needs_center_fallback(mosaic, config)
        {
            return Self::AssignCenters;
        }
        resolved
    }

    /// Resolve `Self::Auto` for a multi-band continuous scan (`Interpolate` is
    /// unsupported there, so resolution stays between [`Self::AssignCenters`] and
    /// [`Self::OVERLAY`]).
    pub fn resolve_for_multiband(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
    ) -> Self {
        // The number of bands matters only for whether there is more than one.
        self.resolve_for_mosaic_with(mosaic, config, false, false, 2, false)
    }

    fn resolve_for_mosaic_with(
        &self,
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
        categorical: bool,
        allow_interpolate: bool,
        band_count: usize,
        ground_area: bool,
    ) -> Self {
        if !self.is_auto() {
            return *self;
        }
        let mode = Self::choose_for_mosaic(mosaic, config, categorical, allow_interpolate);
        // Options that need overlap areas have no other mode to fall back to.
        if mode.is_assign_centers()
            || needs_overlap_areas(config)
            || stream::cell_lists_fit(mosaic, config, mode, band_count, ground_area)
        {
            mode
        } else {
            Self::AssignCenters
        }
    }

    fn choose_for_mosaic(
        mosaic: &MosaicReader,
        config: &MultiResolutionConfig,
        categorical: bool,
        allow_interpolate: bool,
    ) -> Self {
        if config.spectral_formula.is_some()
            || config.strict_transforms
            || (config.should_compact_children()
                && (config.require_aggregation_budget || compaction_needs_centers(mosaic)))
        {
            return Self::AssignCenters;
        }
        // Overlay reads categorical windows as f64. A coverage filter must never
        // override the native integer path and silently merge distinct classes.
        if categorical && categorical_needs_exact_i64(mosaic, config) {
            return Self::AssignCenters;
        }
        if needs_overlap_areas(config) {
            return Self::OVERLAY;
        }
        if config
            .histogram
            .as_ref()
            .is_some_and(|h| h.weight == HistogramWeight::Count)
        {
            return Self::AssignCenters;
        }
        if config.partition.is_some() {
            return Self::AssignCenters;
        }
        let Ok(pixel_area_m2) =
            crate::resolution::mosaic_pixel_ground_area_m2_in_bbox(mosaic, config.bbox)
        else {
            return Self::AssignCenters;
        };
        if config.auto_overview {
            if allow_interpolate
                && !categorical
                && !config.resolutions.is_empty()
                && pixel_area_m2.is_finite()
                && pixel_area_m2 > 0.0
                && cells_finer_than_pixels(config.grid, &config.resolutions, pixel_area_m2)
            {
                return Self::Interpolate(Interpolation::Bilinear);
            }
            return Self::AssignCenters;
        }
        let resolve = if config.sampling.is_single_point() {
            resolve_auto_transfer
        } else {
            resolve_auto_transfer_sampled
        };
        resolve(
            config.grid,
            &config.resolutions,
            pixel_area_m2,
            categorical,
            allow_interpolate,
        )
    }

    /// `"assign_centers"`, `"interpolate"`, `"overlay"` or `"auto"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AssignCenters => "assign_centers",
            Self::Interpolate(_) => "interpolate",
            Self::Overlay { .. } => "overlay",
            Self::Auto => "auto",
        }
    }
}

/// Whether an overlay scan with `mode` on `grid` may clip only its finest resolution and
/// roll those cells up into the coarser ones (strictly nested grids, weighted overlay
/// without mass preservation, categorical statistics). Engines that push resolution
/// predicates into a scan must not do so then: dropping the finest resolution changes
/// how the coarser cells are clipped.
pub fn nested_overlay_rollup(grid: GridKind, mode: TransferMode, categorical: bool) -> bool {
    categorical
        && matches!(grid, GridKind::S2 | GridKind::Healpix)
        && matches!(
            mode,
            TransferMode::Overlay {
                weighted: true,
                mass_preserve: false
            }
        )
}

/// Whether every requested resolution's mean cell is smaller than a pixel of
/// `pixel_area_m2` (`cell_area / pixel_area` below [`AUTO_INTERPOLATE_MAX_RATIO`]).
fn cells_finer_than_pixels(grid: GridKind, resolutions: &[u8], pixel_area_m2: f64) -> bool {
    resolutions
        .iter()
        .all(|&r| grid.area_m2(r) / pixel_area_m2 < AUTO_INTERPOLATE_MAX_RATIO)
}

/// [`resolve_auto_transfer`] for a scan with a non-`center` `sampling` preset, which
/// `Overlay` refuses, so `auto` chooses between the two modes that accept it:
///
/// - When every resolution's cells are finer than the pixels and `allow_interpolate`,
///   `Interpolate` with sub-cell samples (`Nearest` when `categorical`, `Bilinear`
///   otherwise). Center assignment with sub-pixel samples leaves cells empty there
///   (`rgss` left 13–23% of cells empty at a quarter of a pixel per cell), and for
///   classes, nearest-neighbor sub-cell samples came 1.5–3x closer to overlay's class
///   shares than sub-pixel samples with the same preset.
/// - Otherwise `AssignCenters` with sub-pixel samples, which were as close to overlay as
///   sub-cell samples or closer for classes at every ratio from 1:1 measured, and closer
///   for continuous scans at 2:1.
///
/// Measured with `benchmarks/benchmark_transfer_modes.py` (see `docs/transfer-modes.md`).
pub fn resolve_auto_transfer_sampled(
    grid: GridKind,
    resolutions: &[u8],
    pixel_area_m2: f64,
    categorical: bool,
    allow_interpolate: bool,
) -> TransferMode {
    if resolutions.is_empty() || !pixel_area_m2.is_finite() || pixel_area_m2 <= 0.0 {
        return TransferMode::AssignCenters;
    }
    if allow_interpolate && cells_finer_than_pixels(grid, resolutions, pixel_area_m2) {
        TransferMode::Interpolate(if categorical {
            Interpolation::Nearest
        } else {
            Interpolation::Bilinear
        })
    } else {
        TransferMode::AssignCenters
    }
}

/// Choose a concrete [`TransferMode`] for `grid` at `resolutions` given `pixel_area_m2`.
///
/// - A continuous scan (`!categorical`) whose resolutions all have
///   `cell_area / pixel_area` below [`AUTO_INTERPOLATE_MAX_RATIO`] selects bilinear
///   `Interpolate` when `allow_interpolate`.
/// - Resolutions whose cell diameter bounds are all above `500 km` select
///   [`TransferMode::AssignCenters`]: overlay takes whole pixels by center there anyway.
///   Mixed with finer resolutions they select overlay, which assigns the coarse ones'
///   pixels by center and clips the rest, so coarse levels no longer cost the fine ones
///   their overlay.
/// - Everything else selects weighted [`TransferMode::OVERLAY`]: continuous scans at or
///   above 1:1 (or spanning it), categorical scans at every ratio (`Nearest` is only a
///   center lookup, while overlay gives each class its share of the cell), and scans
///   that cannot interpolate (ground area, several bands) below 1:1.
/// - A missing or invalid pixel area selects [`TransferMode::AssignCenters`].
pub fn resolve_auto_transfer(
    grid: GridKind,
    resolutions: &[u8],
    pixel_area_m2: f64,
    categorical: bool,
    allow_interpolate: bool,
) -> TransferMode {
    if resolutions.is_empty() || !pixel_area_m2.is_finite() || pixel_area_m2 <= 0.0 {
        return TransferMode::AssignCenters;
    }
    let spec = grid.spec();
    let all_coarse = resolutions
        .iter()
        .all(|&r| spec.max_cell_diameter_km(r) > COARSE_CELL_DIAMETER_KM);
    if allow_interpolate
        && !categorical
        && cells_finer_than_pixels(grid, resolutions, pixel_area_m2)
    {
        TransferMode::Interpolate(Interpolation::Bilinear)
    } else if all_coarse {
        TransferMode::AssignCenters
    } else {
        TransferMode::OVERLAY
    }
}

/// Whether options of `config` work only with `Overlay`.
fn needs_overlap_areas(config: &MultiResolutionConfig) -> bool {
    config.valid_coverage_threshold.is_some()
        || config
            .histogram
            .as_ref()
            .is_some_and(|h| h.weight == HistogramWeight::Area)
}

/// Whether `ground_area` overlay would hit a coarse resolution (> 500 km) or an
/// interior-pole cell, both of which `ground_area` overlay rejects in favor of
/// center assignment.
fn ground_area_needs_center_fallback(
    mosaic: &MosaicReader,
    config: &MultiResolutionConfig,
) -> bool {
    let spec = config.grid.spec();
    let finest = config.grid.max_resolution();
    for &res in &config.resolutions {
        if res > finest {
            continue;
        }
        if spec.max_cell_diameter_km(res) > COARSE_CELL_DIAMETER_KM {
            return true;
        }
        let pad_deg = spec.max_cell_diameter_km(res) / 110.0;
        for pole_lat in [90.0_f64, -90.0_f64] {
            let Some(cell) = config.grid.cell_at(pole_lat, 0.0, res) else {
                continue;
            };
            if config.grid.interior_pole(cell).is_none() {
                continue;
            }
            let Some([_, cell_south, _, cell_north]) = config.grid.wgs84_bbox(cell) else {
                continue;
            };
            for tile in &mosaic.tiles {
                let mut south = tile.bounds_wgs84[1];
                let mut north = tile.bounds_wgs84[3];
                if let Some(b) = config.bbox {
                    south = south.max(b[1]);
                    north = north.min(b[3]);
                }
                if south <= north
                    && ((pole_lat > 0.0 && north >= cell_south - pad_deg)
                        || (pole_lat < 0.0 && south <= cell_north + pad_deg))
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Whether a categorical scan carries 64-bit integer source values or remapped targets
/// outside the exact integer range of `f64` (`±2^53`), which overlay would round.
fn categorical_needs_exact_i64(mosaic: &MosaicReader, config: &MultiResolutionConfig) -> bool {
    if config
        .remapper
        .as_ref()
        .is_some_and(|r| r.has_large_targets())
    {
        return true;
    }
    mosaic.tiles.iter().any(|tile| {
        tile.reader
            .sample_format_and_bits()
            .is_some_and(|(fmt, bits)| {
                bits >= 64 && matches!(fmt, SampleFormat::Uint | SampleFormat::Int)
            })
    })
}

/// Whether compaction of `mosaic` needs `AssignCenters`: under `OverlapRule::Average`
/// every overlapping file emits its own record of a cell, so a transfer stream could
/// complete a parent from another file's copies of the same children.
pub(crate) fn compaction_needs_centers(mosaic: &MosaicReader) -> bool {
    mosaic.tiles.len() > 1 && mosaic.overlap_rule == crate::raster::mosaic::OverlapRule::Average
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_build_modes() {
        let build = TransferMode::from_options;
        assert_eq!(build(None, None, None, None).unwrap(), TransferMode::Auto);
        assert_eq!(
            build(Some("Assign-Centers"), None, None, None).unwrap(),
            TransferMode::AssignCenters
        );
        assert_eq!(
            build(Some("interpolate"), None, None, None).unwrap(),
            TransferMode::Interpolate(Interpolation::Bilinear)
        );
        assert_eq!(
            build(Some("interpolate"), Some("Lanczos"), None, None).unwrap(),
            TransferMode::Interpolate(Interpolation::Lanczos)
        );
        assert_eq!(
            build(Some("bicubic"), None, None, None).unwrap(),
            TransferMode::Interpolate(Interpolation::Bicubic)
        );
        assert_eq!(
            build(Some("overlay"), None, None, None).unwrap(),
            TransferMode::OVERLAY
        );
        assert_eq!(
            build(Some("overlay"), None, Some(true), Some(true)).unwrap(),
            TransferMode::Overlay {
                weighted: true,
                mass_preserve: true
            }
        );
        assert_eq!(
            build(Some("overlay"), None, Some(false), None).unwrap(),
            TransferMode::Overlay {
                weighted: false,
                mass_preserve: false
            }
        );
        assert_eq!(
            build(Some("auto"), None, None, None).unwrap(),
            TransferMode::Auto
        );
        assert_eq!(
            build(Some("AUTO"), None, None, None).unwrap(),
            TransferMode::Auto
        );
        assert!(TransferMode::Auto.is_auto());
        assert!(!TransferMode::AssignCenters.is_auto());
        assert_eq!(TransferMode::Auto.as_str(), "auto");
        for bad in [
            build(Some("smear"), None, None, None),
            build(Some("interpolate"), Some("cubic9"), None, None),
            build(None, Some("bilinear"), None, None),
            build(Some("overlay"), Some("bilinear"), None, None),
            build(Some("auto"), Some("bilinear"), None, None),
            build(Some("auto"), None, Some(true), None),
            build(Some("auto"), None, None, Some(true)),
            build(Some("interpolate"), None, None, Some(true)),
            build(None, None, Some(true), None),
            build(Some("overlay"), None, Some(false), Some(true)),
        ] {
            assert!(bad.is_err());
        }
        assert_eq!(
            build(Some("Interpolation"), Some("nearest"), None, None).unwrap(),
            TransferMode::Interpolate(Interpolation::Nearest)
        );
        let err = build(Some("sample"), None, None, None)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("'interpolate'") && err.contains("sampling"),
            "{err}"
        );
        assert!(TransferMode::default().is_auto());
        assert_eq!(
            TransferMode::Interpolate(Interpolation::Bicubic).as_str(),
            "interpolate"
        );
        assert_eq!(TransferMode::OVERLAY.as_str(), "overlay");
    }

    #[test]
    fn resolve_auto_respects_histogram_weight() {
        use crate::histogram::{HistogramBins, HistogramSpec};

        let tmp = tempfile::NamedTempFile::new().unwrap();
        let file = std::fs::File::create(tmp.path()).unwrap();
        let mut encoder = tiff::encoder::TiffEncoder::new(file).unwrap();
        let mut image = encoder
            .new_image::<tiff::encoder::colortype::Gray32Float>(8, 8)
            .unwrap();
        image
            .encoder()
            .write_tag(
                tiff::tags::Tag::ModelPixelScaleTag,
                &[0.001, 0.001, 0.0][..],
            )
            .unwrap();
        image
            .encoder()
            .write_tag(
                tiff::tags::Tag::ModelTiepointTag,
                &[0.0, 0.0, 0.0, -122.0, 38.0, 0.0][..],
            )
            .unwrap();
        image
            .encoder()
            .write_tag(
                tiff::tags::Tag::Unknown(34735),
                &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
            )
            .unwrap();
        image.write_data(&[1.0f32; 64]).unwrap();
        let mosaic = MosaicReader::open(
            &[tmp.path().to_path_buf()],
            None,
            None,
            crate::raster::mosaic::OverlapRule::Cutline,
        )
        .unwrap();

        let mut count_cfg = MultiResolutionConfig::single(8);
        count_cfg
            .set_histogram(HistogramSpec {
                bins: HistogramBins::Values,
                weight: HistogramWeight::Count,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            count_cfg
                .transfer
                .resolve_for_mosaic(&mosaic, &count_cfg, true),
            TransferMode::AssignCenters
        );

        let mut area_cfg = MultiResolutionConfig::single(8);
        area_cfg
            .set_histogram(HistogramSpec {
                bins: HistogramBins::Values,
                weight: HistogramWeight::Area,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            area_cfg
                .transfer
                .resolve_for_mosaic(&mosaic, &area_cfg, true),
            TransferMode::OVERLAY
        );

        let mut strict_cfg = MultiResolutionConfig::single(8);
        strict_cfg.strict_transforms = true;
        assert_eq!(
            strict_cfg
                .transfer
                .resolve_for_mosaic(&mosaic, &strict_cfg, false),
            TransferMode::AssignCenters
        );

        // Compaction runs in transfer modes, unless the scan also sets the aggregation
        // budget of the center kernel or overlapping files are averaged.
        let mut compact_cfg = MultiResolutionConfig::single(8);
        compact_cfg.compact_children = true;
        let compact_mode = compact_cfg
            .transfer
            .resolve_for_mosaic(&mosaic, &compact_cfg, false);
        assert_ne!(compact_mode, TransferMode::AssignCenters);
        let mut budget_cfg = compact_cfg.clone();
        budget_cfg.require_aggregation_budget = true;
        assert_eq!(
            budget_cfg
                .transfer
                .resolve_for_mosaic(&mosaic, &budget_cfg, false),
            TransferMode::AssignCenters
        );
        let copy = tempfile::NamedTempFile::new().unwrap();
        std::fs::copy(tmp.path(), copy.path()).unwrap();
        let averaged = MosaicReader::open(
            &[tmp.path().to_path_buf(), copy.path().to_path_buf()],
            None,
            None,
            crate::raster::mosaic::OverlapRule::Average,
        )
        .unwrap();
        assert_eq!(averaged.tiles.len(), 2);
        assert_eq!(
            compact_cfg
                .transfer
                .resolve_for_mosaic(&averaged, &compact_cfg, false),
            TransferMode::AssignCenters
        );

        let mut overview_coarse = MultiResolutionConfig::single(8);
        overview_coarse.auto_overview = true;
        assert_eq!(
            overview_coarse
                .transfer
                .resolve_for_mosaic(&mosaic, &overview_coarse, false),
            TransferMode::AssignCenters
        );

        let mut overview_fine = MultiResolutionConfig::single(15);
        overview_fine.auto_overview = true;
        assert_eq!(
            overview_fine
                .transfer
                .resolve_for_mosaic(&mosaic, &overview_fine, false),
            TransferMode::Interpolate(Interpolation::Bilinear)
        );
        assert_eq!(
            overview_fine
                .transfer
                .resolve_for_mosaic(&mosaic, &overview_fine, true),
            TransferMode::AssignCenters
        );

        let mut conflict = MultiResolutionConfig::single(8);
        conflict.strict_transforms = true;
        conflict.valid_coverage_threshold = Some(0.5);
        assert!(conflict.validate().is_err());

        let mut overview_conflict = MultiResolutionConfig::single(8);
        overview_conflict.auto_overview = true;
        overview_conflict.valid_coverage_threshold = Some(0.5);
        assert!(overview_conflict.validate().is_err());
    }

    #[test]
    fn resolve_auto_transfer_thresholds() {
        for grid in GridKind::ALL {
            let res = 8u8.min(grid.max_resolution());
            let cell = grid.area_m2(res);

            // Continuous scans below 1:1 interpolate bilinearly.
            assert_eq!(
                resolve_auto_transfer(grid, &[res], cell * 2.0, false, true),
                TransferMode::Interpolate(Interpolation::Bilinear)
            );
            // Categorical scans overlay at every ratio, and so do scans that cannot
            // interpolate (ground area, several bands) below 1:1.
            for pixel in [cell * 2.0, cell, cell / 10.0, cell / 100.0] {
                assert_eq!(
                    resolve_auto_transfer(grid, &[res], pixel, true, true),
                    TransferMode::OVERLAY,
                    "{grid} categorical, cell/pixel {}",
                    cell / pixel
                );
            }
            assert_eq!(
                resolve_auto_transfer(grid, &[res], cell * 2.0, false, false),
                TransferMode::OVERLAY
            );

            // Continuous scans overlay from exactly 1:1 up; center assignment is never
            // chosen by ratio.
            for pixel in [cell, cell / 1.5, cell / 10.0, cell / 16.0, cell / 1000.0] {
                assert_eq!(
                    resolve_auto_transfer(grid, &[res], pixel, false, true),
                    TransferMode::OVERLAY,
                    "{grid} continuous, cell/pixel {}",
                    cell / pixel
                );
            }
        }

        // Mixed resolutions spanning across 1:1 choose Overlay when below 500 km.
        let r10 = 10u8;
        let pixel_at_11 = GridKind::H3.area_m2(11);
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[r10, 12], pixel_at_11, false, true),
            TransferMode::OVERLAY
        );
        // Coarse global resolutions (> 500 km diameter bound) fall back to AssignCenters,
        // for categorical scans too; mixed with fine resolutions they overlay.
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[0], 1e6, false, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[0], 1e6, true, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[0, 1], 1e6, false, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[0, 8], 1e6, false, true),
            TransferMode::OVERLAY
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[0, 8], 1e6, true, true),
            TransferMode::OVERLAY
        );
        // Degenerate or empty inputs fall back safely to AssignCenters.
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[], 100.0, false, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[8], 0.0, false, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer(GridKind::H3, &[8], f64::NAN, false, true),
            TransferMode::AssignCenters
        );
    }

    #[test]
    fn sampled_auto_interpolates_finer_cells_and_assigns_centres_otherwise() {
        for grid in GridKind::ALL {
            let res = 8u8.min(grid.max_resolution());
            let cell = grid.area_m2(res);
            // Cells finer than the pixels: sub-cell samples, nearest for classes.
            assert_eq!(
                resolve_auto_transfer_sampled(grid, &[res], cell * 2.0, false, true),
                TransferMode::Interpolate(Interpolation::Bilinear),
                "{grid}"
            );
            assert_eq!(
                resolve_auto_transfer_sampled(grid, &[res], cell * 2.0, true, true),
                TransferMode::Interpolate(Interpolation::Nearest),
                "{grid}"
            );
            // Scans that cannot interpolate fall back to sub-pixel samples.
            assert_eq!(
                resolve_auto_transfer_sampled(grid, &[res], cell * 2.0, true, false),
                TransferMode::AssignCenters,
                "{grid}"
            );
            // From 1:1 up, sub-pixel samples for both kinds; never overlay.
            for pixel in [cell, cell / 16.0, cell / 1000.0] {
                for categorical in [false, true] {
                    assert_eq!(
                        resolve_auto_transfer_sampled(grid, &[res], pixel, categorical, true),
                        TransferMode::AssignCenters,
                        "{grid} categorical={categorical} cell/pixel {}",
                        cell / pixel
                    );
                }
            }
        }
        // Mixed resolutions interpolate only when every one is finer than the pixels.
        let pixel_at_11 = GridKind::H3.area_m2(11);
        assert_eq!(
            resolve_auto_transfer_sampled(GridKind::H3, &[10, 12], pixel_at_11, true, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            resolve_auto_transfer_sampled(GridKind::H3, &[12, 13], pixel_at_11, true, true),
            TransferMode::Interpolate(Interpolation::Nearest)
        );
        assert_eq!(
            resolve_auto_transfer_sampled(GridKind::H3, &[8], f64::NAN, false, true),
            TransferMode::AssignCenters
        );
    }

    #[test]
    fn resolve_auto_falls_back_on_poles_and_large_i64_classes() {
        use crate::aggregator::multi_horizon::categorical_streamer::MultiCategoricalHorizonStreamer;
        use crate::aggregator::remap::{CategoryRemapper, RemapRule, UnmappedAction};
        use crate::columnar::ground_area::GroundAreaBatchReader;

        let write_u8 = |origin_lon: f64, origin_lat: f64, values: &[u8]| {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            let file = std::fs::File::create(tmp.path()).unwrap();
            let mut encoder = tiff::encoder::TiffEncoder::new(file).unwrap();
            let mut image = encoder
                .new_image::<tiff::encoder::colortype::Gray8>(8, 8)
                .unwrap();
            image
                .encoder()
                .write_tag(
                    tiff::tags::Tag::ModelPixelScaleTag,
                    &[0.001, 0.001, 0.0][..],
                )
                .unwrap();
            image
                .encoder()
                .write_tag(
                    tiff::tags::Tag::ModelTiepointTag,
                    &[0.0, 0.0, 0.0, origin_lon, origin_lat, 0.0][..],
                )
                .unwrap();
            image
                .encoder()
                .write_tag(
                    tiff::tags::Tag::Unknown(34735),
                    &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
                )
                .unwrap();
            image.write_data(values).unwrap();
            tmp
        };

        // North-pole raster with H3 r8 (contains an interior pole cell).
        let pole_tif = write_u8(0.0, 90.0, &[1u8; 64]);
        let pole_mosaic = MosaicReader::open(
            &[pole_tif.path().to_path_buf()],
            None,
            None,
            crate::raster::mosaic::OverlapRule::Cutline,
        )
        .unwrap();
        let pole_cfg = MultiResolutionConfig::single(8);
        assert_eq!(
            pole_cfg
                .transfer
                .resolve_for_ground_area(&pole_mosaic, &pole_cfg),
            TransferMode::AssignCenters
        );
        let reader = GroundAreaBatchReader::open(
            crate::raster::geotiff::GeoTiffStreamReader::open(pole_tif.path()).unwrap(),
            &pole_cfg,
            vec![0, 3, 4],
            128,
            None,
        )
        .unwrap();
        let rows: usize = reader.map(|b| b.unwrap().num_rows).sum();
        assert!(rows > 0);
        // Explicit overlay continues to reject the pole cell.
        let mut explicit_overlay = pole_cfg.clone();
        explicit_overlay.transfer = TransferMode::OVERLAY;
        let explicit_res = GroundAreaBatchReader::open(
            crate::raster::geotiff::GeoTiffStreamReader::open(pole_tif.path()).unwrap(),
            &explicit_overlay,
            vec![0],
            128,
            None,
        )
        .and_then(|r| r.collect::<Result<Vec<_>>>());
        assert!(explicit_res.is_err());

        // Mid-latitude raster with remapped class IDs above 2^53 stays exact via AssignCenters.
        let high_a = 1i64 << 53;
        let high_b = high_a + 1;
        let mut pixels = vec![1u8; 64];
        for px in &mut pixels[32..] {
            *px = 2;
        }
        let class_tif = write_u8(-122.0, 38.0, &pixels);
        let class_mosaic = MosaicReader::open(
            &[class_tif.path().to_path_buf()],
            None,
            None,
            crate::raster::mosaic::OverlapRule::Cutline,
        )
        .unwrap();

        // Coarse ground-area resolution (> 500 km diameter) falls back to AssignCenters under Auto.
        let coarse_cfg = MultiResolutionConfig::single(1);
        assert_eq!(
            coarse_cfg
                .transfer
                .resolve_for_ground_area(&class_mosaic, &coarse_cfg),
            TransferMode::AssignCenters
        );
        let coarse_rows: usize = GroundAreaBatchReader::open(
            crate::raster::geotiff::GeoTiffStreamReader::open(class_tif.path()).unwrap(),
            &coarse_cfg,
            vec![0, 3, 4],
            128,
            None,
        )
        .unwrap()
        .map(|b| b.unwrap().num_rows)
        .sum();
        assert!(coarse_rows > 0);
        let mut coarse_explicit = coarse_cfg.clone();
        coarse_explicit.transfer = TransferMode::OVERLAY;
        assert!(GroundAreaBatchReader::open(
            crate::raster::geotiff::GeoTiffStreamReader::open(class_tif.path()).unwrap(),
            &coarse_explicit,
            vec![0],
            128,
            None,
        )
        .is_err());

        let mut class_cfg = MultiResolutionConfig::single(8);
        class_cfg.remapper = Some(std::sync::Arc::new(CategoryRemapper::new(
            vec![
                RemapRule::Exact(1, Some(high_a)),
                RemapRule::Exact(2, Some(high_b)),
            ],
            UnmappedAction::Drop,
        )));
        assert_eq!(
            class_cfg
                .transfer
                .resolve_for_mosaic(&class_mosaic, &class_cfg, true),
            TransferMode::AssignCenters
        );
        assert_eq!(
            class_cfg
                .transfer
                .resolve_for_ground_area_categorical(&class_mosaic, &class_cfg),
            TransferMode::AssignCenters
        );
        let mut stream = MultiCategoricalHorizonStreamer::new(
            crate::raster::geotiff::GeoTiffStreamReader::open(class_tif.path()).unwrap(),
            &class_cfg,
        )
        .unwrap();
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let batch = stream.fetch_next_batch(128).unwrap();
            if batch.is_empty() {
                break;
            }
            for rec in batch {
                rec.accumulator.for_each_class(|cat, _| {
                    seen.insert(cat);
                });
            }
        }
        assert!(seen.contains(&high_a) && seen.contains(&high_b), "{seen:?}");
    }
}
