//! Ground-area scans for the `{grid}_raster_ground_area` set-returning functions and their
//! categorical counterparts: each pixel is weighed by its ground area in m².

use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, ground_area_schema, GroundAreaBatchReader,
};
use dggs_stream_core::columnar::{ColumnArray, RecordBatch};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;

/// Rows held between calls.
const BATCH_SIZE: usize = 2048;

/// One value of a ground-area row in PostgreSQL types.
#[derive(Debug, Clone, PartialEq)]
pub enum PgValue {
    /// `bigint` or `smallint`; a cell id is the signed reading of its 64 bits.
    Int(i64),
    /// `double precision`
    Float(f64),
    /// `text`
    Text(String),
    /// `bytea`
    Bytes(Vec<u8>),
}

/// Options of a ground-area scan beyond its raster, grid and resolutions.
#[derive(Debug, Clone, Default)]
pub struct PgGroundAreaOptions {
    /// Overrides the raster's CRS, which must be known one way or the other.
    pub source_crs: Option<String>,
    pub nodata: Option<f64>,
    /// `[min_lon, min_lat, max_lon, max_lat]`
    pub bbox: Option<[f64; 4]>,
    /// [`TransferMode::Auto`] unless set.
    pub transfer: TransferMode,
    /// Least share of a cell's overlapping area that must hold values (overlay only).
    pub valid_coverage_threshold: Option<f64>,
    /// Round areas and statistics to this many decimals.
    pub decimals: Option<u8>,
}

/// Iterator over the rows of a ground-area scan, whose values follow
/// [`ground_area_schema`] (`{grid}_index`, `{grid}_hex`, `resolution`, `pixel_count`,
/// `retained_area_m2`, `area_weighted_sum`, `area_weighted_mean`, `wkb`) or
/// [`categorical_ground_area_schema`].
pub struct PgGroundAreaSrf {
    reader: GroundAreaBatchReader,
    batch: Option<RecordBatch>,
    row: usize,
}

impl PgGroundAreaSrf {
    /// Scan the raster at `raster_path` onto `grid`, weighing values, or with `categorical`
    /// the area of each class.
    pub fn open(
        grid: GridKind,
        categorical: bool,
        raster_path: &str,
        resolutions: Vec<u8>,
        options: PgGroundAreaOptions,
    ) -> Result<Self> {
        let paths = resolve_raster_sources(raster_path)?;
        if paths.len() != 1 {
            return Err(DggsStreamError::InvalidParameter(
                "ground area scans require one raster".into(),
            ));
        }
        let mut config = MultiResolutionConfig::new_or_default(resolutions)
            .with_grid(grid)
            .with_transfer(options.transfer);
        config.custom_crs = options.source_crs;
        config.custom_nodata = options.nodata;
        config.bbox = options.bbox;
        config.valid_coverage_threshold = options.valid_coverage_threshold;
        config.decimals = options.decimals;
        let mosaic = Arc::new(MosaicReader::open(
            &paths,
            config.bbox,
            config.custom_crs.as_deref(),
            OverlapRule::Cutline,
        )?);
        let reader = if categorical {
            let columns = categorical_ground_area_schema(grid, true).fields.len();
            let projection = (0..columns).collect();
            GroundAreaBatchReader::open_mosaic_categorical(
                mosaic, &config, projection, BATCH_SIZE, None,
            )?
        } else {
            let columns = ground_area_schema(grid, true).fields.len();
            let projection = (0..columns).collect();
            GroundAreaBatchReader::open_mosaic(mosaic, &config, projection, BATCH_SIZE, None)?
        };
        Ok(Self {
            reader,
            batch: None,
            row: 0,
        })
    }

    /// Valid sample points dropped by failed coordinate transforms so far.
    pub fn transform_failures(&self) -> u64 {
        self.reader.transform_failures()
    }

    /// The next row's values in column order, or `None` at the end of the scan.
    pub fn next_row(&mut self) -> Result<Option<Vec<PgValue>>> {
        loop {
            if let Some(batch) = &self.batch {
                if self.row < batch.num_rows {
                    let row = self.row;
                    self.row += 1;
                    return batch
                        .columns
                        .iter()
                        .map(|c| value(c, row))
                        .collect::<Result<_>>()
                        .map(Some);
                }
            }
            match self.reader.next().transpose()? {
                None => return Ok(None),
                next => {
                    self.batch = next;
                    self.row = 0;
                }
            }
        }
    }
}

impl Iterator for PgGroundAreaSrf {
    type Item = Result<Vec<PgValue>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_row().transpose()
    }
}

fn value(column: &ColumnArray, row: usize) -> Result<PgValue> {
    Ok(match column {
        ColumnArray::UInt64 { values, .. } => PgValue::Int(values[row] as i64),
        ColumnArray::Int64 { values, .. } => PgValue::Int(values[row]),
        ColumnArray::UInt8 { values, .. } => PgValue::Int(i64::from(values[row])),
        ColumnArray::Float64 { values, .. } => PgValue::Float(values[row]),
        ColumnArray::Utf8 { values, .. } => PgValue::Text(values[row].clone()),
        ColumnArray::Binary { values, .. } => PgValue::Bytes(values[row].clone()),
        other => {
            return Err(DggsStreamError::InvalidParameter(format!(
                "unexpected ground-area column type {:?}",
                other.data_type()
            )))
        }
    })
}
