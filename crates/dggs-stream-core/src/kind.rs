//! What a raster's pixel values hold: measurements or class codes.
//!
//! Every binding exposes this as one `kind` option (`'continuous'`, `'categorical'` or
//! `'auto'`) so that the same scan reads the same way in SQL and Python. The option names
//! that belong to only one kind of scan live here too, so each binding rejects an option
//! that the chosen kind would ignore with the same message.

use std::fmt;
use std::path::PathBuf;

use tiff::tags::{PhotometricInterpretation, SampleFormat};

use crate::error::{DggsStreamError, Result};
use crate::io::http_range::RemoteSourceFactory;
use crate::raster::geotiff::GeoTiffStreamReader;

/// The kind of scan a raster gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RasterKind {
    /// Measurements (elevation, reflectance, temperature): per-cell mean, stddev, min, max, sum.
    Continuous,
    /// Class codes (land cover): per-cell majority class, class fractions and diversity.
    Categorical,
}

impl RasterKind {
    /// The option value naming this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Continuous => "continuous",
            Self::Categorical => "categorical",
        }
    }

    /// The options that only this kind of scan accepts.
    pub fn only_options(self) -> &'static [&'static str] {
        match self {
            Self::Continuous => CONTINUOUS_ONLY_OPTIONS,
            Self::Categorical => CATEGORICAL_ONLY_OPTIONS,
        }
    }

    /// The other kind.
    fn other(self) -> Self {
        match self {
            Self::Continuous => Self::Categorical,
            Self::Categorical => Self::Continuous,
        }
    }
}

impl fmt::Display for RasterKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `kind` option as asked for: a kind, or `auto` to read it from the raster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KindSpec {
    /// `'continuous'` (the default).
    #[default]
    Continuous,
    /// `'categorical'`.
    Categorical,
    /// `'auto'`: decided from the raster header by [`infer_kind`].
    Auto,
}

impl KindSpec {
    /// The accepted option values, for error messages.
    pub const EXPECTED: &'static str = "'continuous', 'categorical' or 'auto'";

    /// Parse an option value (case-insensitive, surrounding blanks ignored).
    pub fn parse(text: &str) -> Result<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "continuous" => Ok(Self::Continuous),
            "categorical" => Ok(Self::Categorical),
            "auto" => Ok(Self::Auto),
            _ => Err(DggsStreamError::InvalidParameter(format!(
                "Invalid kind '{text}': expected {}",
                Self::EXPECTED
            ))),
        }
    }

    /// The fixed kind, or `None` for `auto`.
    pub fn fixed(self) -> Option<RasterKind> {
        match self {
            Self::Continuous => Some(RasterKind::Continuous),
            Self::Categorical => Some(RasterKind::Categorical),
            Self::Auto => None,
        }
    }

    /// The kind of scan, opening the first raster of `paths` for `auto`.
    pub fn resolve(
        self,
        paths: &[PathBuf],
        band: usize,
        factory: Option<&RemoteSourceFactory>,
    ) -> Result<RasterKind> {
        if let Some(kind) = self.fixed() {
            return Ok(kind);
        }
        let path = paths.first().ok_or_else(|| {
            DggsStreamError::InvalidParameter("kind = 'auto' needs an input raster".into())
        })?;
        let reader = GeoTiffStreamReader::open_with_remote_source_factory(path, factory)?;
        infer_kind(&reader, band)
    }
}

/// Options only a continuous scan reads.
pub const CONTINUOUS_ONLY_OPTIONS: &[&str] = &[
    "bands",
    "formula",
    "nir_band",
    "red_band",
    "green_band",
    "blue_band",
    "swir_band",
    "min_mean",
    "max_mean",
    "quantiles",
    "percentiles",
];

/// Options only a categorical scan reads.
pub const CATEGORICAL_ONLY_OPTIONS: &[&str] = &[
    "format",
    "remap",
    "min_majority_fraction",
    "histogram",
    "histogram_weight",
    "histogram_normalize",
];

/// Refuse an option that the `kind` of scan would ignore.
///
/// `present` lists the options the caller set.
pub fn check_options_for<'a>(
    kind: RasterKind,
    present: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let other = kind.other();
    let misplaced: Vec<&str> = present
        .into_iter()
        .filter(|name| other.only_options().contains(name))
        .collect();
    if misplaced.is_empty() {
        return Ok(());
    }
    let list = misplaced.join(", ");
    let verb = if misplaced.len() == 1 {
        "applies"
    } else {
        "apply"
    };
    Err(DggsStreamError::InvalidParameter(format!(
        "{list} {verb} only to kind = '{other}', but this scan is kind = '{kind}'"
    )))
}

/// Decide whether a raster band holds measurements or class codes from its header.
///
/// - Floating-point samples are measurements.
/// - A GDAL `SCALE`/`OFFSET` on the band converts stored integers to physical units, so
///   they are measurements.
/// - A colour palette (TIFF `PhotometricInterpretation` = palette) maps class codes to
///   colours, so the samples are classes.
///
/// Any other integer band (a DEM stored as `Int16`, land cover stored as `UInt8` without a
/// palette) cannot be told apart and is refused, naming both explicit choices.
pub fn infer_kind(reader: &GeoTiffStreamReader, band: usize) -> Result<RasterKind> {
    let fmt_bits = reader.sample_format_and_bits();
    if fmt_bits.is_some_and(|(fmt, _)| fmt == SampleFormat::IEEEFP) {
        return Ok(RasterKind::Continuous);
    }
    if !reader.metadata.band_scaling(band).is_identity() {
        return Ok(RasterKind::Continuous);
    }
    if reader
        .chunk_info
        .as_deref()
        .is_some_and(|i| i.photometric == PhotometricInterpretation::RGBPalette)
    {
        return Ok(RasterKind::Categorical);
    }
    Err(DggsStreamError::InvalidParameter(format!(
        "kind = 'auto' cannot tell whether {} holds measurements or class codes: \
         its integer band {band} has no colour palette and no scale/offset. \
         Pass kind = 'continuous' or kind = 'categorical'",
        reader.file_path.display()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_option_values() {
        assert_eq!(
            KindSpec::parse(" Categorical ").unwrap(),
            KindSpec::Categorical
        );
        assert_eq!(KindSpec::parse("AUTO").unwrap(), KindSpec::Auto);
        assert_eq!(KindSpec::parse("continuous").unwrap(), KindSpec::Continuous);
        let err = KindSpec::parse("classes").unwrap_err().to_string();
        assert!(
            err.contains("'continuous', 'categorical' or 'auto'"),
            "{err}"
        );
    }

    #[test]
    fn refuses_options_of_the_other_kind() {
        assert!(check_options_for(RasterKind::Continuous, ["band", "min_mean"]).is_ok());
        let err = check_options_for(RasterKind::Continuous, ["remap", "band", "format"])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("remap, format apply only to kind = 'categorical'"),
            "{err}"
        );
        let err = check_options_for(RasterKind::Categorical, ["formula"])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("formula applies only to kind = 'continuous'"),
            "{err}"
        );
    }

    #[test]
    fn kind_only_option_lists_are_disjoint() {
        for name in CONTINUOUS_ONLY_OPTIONS {
            assert!(!CATEGORICAL_ONLY_OPTIONS.contains(name), "{name}");
        }
    }
}
