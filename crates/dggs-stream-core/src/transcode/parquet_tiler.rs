//! Parquet to PMTiles v3 Transcoding Engine
//!
//! Streams any cell-indexed Parquet dataset directly into an optimized,
//! multi-zoom PMTiles v3 vector cell archive with streaming latitude
//! horizon eviction to maintain a bounded memory footprint.

use parquet::basic::ConvertedType;
use parquet::file::reader::{FileReader, RowGroupReader, SerializedFileReader};
use serde_json::json;
use std::borrow::Cow;
use std::fs::File;
use std::path::Path;

use crate::encoding::parse_hex_u64;
use crate::grid::GridKind;
use crate::pmtiles::features::{indexed_metadata, PmtilesExportSummary, TilePyramidAccumulator};
use crate::pmtiles::mvt::{MercatorPoint, MvtValue};
use crate::pmtiles::pyramid::{
    cell_boundary_mercator_for, max_cell_radius_deg, zoom_band_extent,
    zoom_bands_for_grid_resolutions, zoom_extent_for_grid_resolutions, Wgs84BoundsAccumulator,
};
use crate::pmtiles::writer::PmtilesWriter;

/// The tile property name for a Parquet column. The categorical scan's `majority_class` and
/// `total_count` become `majority` and `count`, the names raster PMTiles archives use and
/// PMTiles Grid Studio reads, unless the file already has a column of that name.
fn tile_property_name<'a>(column: &'a str, columns: &[&str]) -> &'a str {
    let alias = match column {
        "majority_class" => "majority",
        "total_count" => "count",
        _ => return column,
    };
    if columns.contains(&alias) {
        column
    } else {
        alias
    }
}

/// Extent and statistics for a Parquet row group discovered during pre-scan
#[derive(Debug, Clone, Copy)]
pub struct RowGroupExtent {
    pub rg_idx: usize,
    pub min_lat: f64,
    pub max_lat: f64,
    pub min_lon: f64,
    pub max_lon: f64,
    pub min_zoom: u8,
    pub max_zoom: u8,
    pub min_res: u8,
    /// Bit `r` set when the row group holds cells at grid resolution `r`.
    pub resolutions: u32,
    pub bounds: Wgs84BoundsAccumulator,
}

/// Pre-scanned geographical and resolution extent of a Parquet row group
pub fn scan_row_group_h3_extent(
    rg: &dyn RowGroupReader,
    cell_col_idx: usize,
    rg_idx: usize,
) -> Result<Option<RowGroupExtent>, Box<dyn std::error::Error + Send + Sync>> {
    scan_row_group_grid_extent(GridKind::H3, rg, cell_col_idx, rg_idx)
}

/// Pre-scanned geographical and resolution extent of a Parquet row group for `grid`
pub fn scan_row_group_grid_extent(
    grid: GridKind,
    rg: &dyn RowGroupReader,
    cell_col_idx: usize,
    rg_idx: usize,
) -> Result<Option<RowGroupExtent>, Box<dyn std::error::Error + Send + Sync>> {
    let col_reader = match rg.get_column_reader(cell_col_idx) {
        Ok(c) => c,
        Err(_) => return Ok(None),
    };

    let mut bounds = Wgs84BoundsAccumulator::new();
    let mut min_res = 255u8;
    let mut resolutions = 0u32;

    let mut record_cell = |cell_id: u64| {
        if let Some(res) = grid.resolution(cell_id) {
            bounds.record_cell_for(grid, cell_id);
            if res < min_res {
                min_res = res;
            }
            resolutions |= 1u32 << res;
        }
    };

    // A nullable (OPTIONAL) column, as Polars, PyArrow and DuckDB write by default, needs
    // a definition-level buffer: without one `read_records` fails. `vals` receives only the
    // non-null values either way.
    let mut def_levels: Vec<i16> = Vec::with_capacity(8192);
    match col_reader {
        parquet::column::reader::ColumnReader::Int64ColumnReader(mut r) => {
            let mut vals = Vec::with_capacity(8192);
            loop {
                vals.clear();
                def_levels.clear();
                let (read, _, _) = r.read_records(8192, Some(&mut def_levels), None, &mut vals)?;
                if read == 0 {
                    break;
                }
                for &v in &vals {
                    record_cell(v as u64);
                }
            }
        }
        parquet::column::reader::ColumnReader::Int32ColumnReader(mut r) => {
            let unsigned = rg
                .metadata()
                .schema_descr()
                .column(cell_col_idx)
                .converted_type()
                == ConvertedType::UINT_32;
            let mut vals = Vec::with_capacity(8192);
            loop {
                vals.clear();
                def_levels.clear();
                let (read, _, _) = r.read_records(8192, Some(&mut def_levels), None, &mut vals)?;
                if read == 0 {
                    break;
                }
                for &v in &vals {
                    record_cell(if unsigned {
                        u64::from(v as u32)
                    } else {
                        v as u64
                    });
                }
            }
        }
        parquet::column::reader::ColumnReader::ByteArrayColumnReader(mut r) => {
            let mut vals = Vec::with_capacity(8192);
            loop {
                vals.clear();
                def_levels.clear();
                let (read, _, _) = r.read_records(8192, Some(&mut def_levels), None, &mut vals)?;
                if read == 0 {
                    break;
                }
                for v in &vals {
                    if let Ok(s) = std::str::from_utf8(v.data()) {
                        if let Some(cell_id) = parse_hex_u64(s) {
                            record_cell(cell_id);
                        }
                    }
                }
            }
        }
        parquet::column::reader::ColumnReader::FixedLenByteArrayColumnReader(mut r) => {
            let mut vals = Vec::with_capacity(8192);
            loop {
                vals.clear();
                def_levels.clear();
                let (read, _, _) = r.read_records(8192, Some(&mut def_levels), None, &mut vals)?;
                if read == 0 {
                    break;
                }
                for v in &vals {
                    if let Ok(s) = std::str::from_utf8(v.data()) {
                        if let Some(cell_id) = parse_hex_u64(s) {
                            record_cell(cell_id);
                        }
                    }
                }
            }
        }
        _ => return Ok(None),
    }

    if bounds.count == 0 {
        Ok(None)
    } else {
        let resolved = bounds.finish([-180.0, -85.0, 180.0, 85.0]);
        let (min_zoom, max_zoom) =
            zoom_extent_for_grid_resolutions(grid, resolutions).unwrap_or((0, 0));
        Ok(Some(RowGroupExtent {
            rg_idx,
            min_lat: resolved[1],
            max_lat: resolved[3],
            min_lon: resolved[0],
            max_lon: resolved[2],
            min_zoom,
            max_zoom,
            min_res,
            resolutions,
            bounds,
        }))
    }
}

/// Convert any cell-indexed Parquet file directly into a PMTiles v3 archive with streaming horizon eviction
pub fn process_parquet_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
    parquet_path: P1,
    pmtiles_path: P2,
    cell_column_name: Option<&str>,
) -> Result<PmtilesExportSummary, Box<dyn std::error::Error + Send + Sync>> {
    process_parquet_to_pmtiles_for(parquet_path, pmtiles_path, cell_column_name, None)
}

/// [`process_parquet_to_pmtiles`] for a file whose cells belong to `grid`. `None` takes
/// the grid from the cell column's name (`s2_index`, `healpix_hex`, ...) and rejects
/// ambiguous names (`cell`, `id`, ...); pass the grid for those columns.
pub fn process_parquet_to_pmtiles_for<P1: AsRef<Path>, P2: AsRef<Path>>(
    parquet_path: P1,
    pmtiles_path: P2,
    cell_column_name: Option<&str>,
    grid: Option<GridKind>,
) -> Result<PmtilesExportSummary, Box<dyn std::error::Error + Send + Sync>> {
    let grid_override = grid;
    let file = File::open(parquet_path)?;
    let reader = SerializedFileReader::new(file)?;
    let num_rgs = reader.num_row_groups();
    let schema = reader.metadata().file_metadata().schema_descr();

    // Identify the cell index column
    let cell_col_idx = if let Some(target) = cell_column_name {
        schema
            .columns()
            .iter()
            .position(|field| field.name().eq_ignore_ascii_case(target))
            .ok_or_else(|| {
                let available = schema
                    .columns()
                    .iter()
                    .map(|field| field.name())
                    .collect::<Vec<_>>()
                    .join(", ");
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "Cell column '{target}' not found in Parquet file; available columns: {available}"
                    ),
                )
            })?
    } else {
        let generic = || {
            schema.columns().iter().position(|field| {
                matches!(field.name().to_ascii_lowercase().as_str(), "cell" | "hex")
            })
        };
        let selected = if let Some(g) = grid_override {
            // With a grid given, prefer its own columns, then generic columns;
            // never choose another grid's named column or an unrelated property.
            schema
                .columns()
                .iter()
                .position(|field| GridKind::from_cell_column_name(field.name()) == Some(g))
                .or_else(generic)
        } else {
            // Without one, a grid-specific name anywhere is unambiguous evidence;
            // use it before generic names, which will fail below without an override.
            schema
                .columns()
                .iter()
                .position(|field| GridKind::from_cell_column_name(field.name()).is_some())
                .or_else(generic)
        };
        selected.ok_or_else(|| {
            let available = schema
                .columns()
                .iter()
                .map(|field| field.name())
                .collect::<Vec<_>>()
                .join(", ");
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                if grid_override.is_some() {
                    format!(
                        "No identifiable cell column found in Parquet file; pass the cell column explicitly (available columns: {available})"
                    )
                } else {
                    format!(
                        "No identifiable cell column found in Parquet file; pass the cell column and grid explicitly (available columns: {available})"
                    )
                },
            )
        })?
    };
    let column_name = schema
        .columns()
        .get(cell_col_idx)
        .map(|field| field.name())
        .unwrap_or("<unknown>");
    let grid = match grid_override.or_else(|| GridKind::from_cell_column_name(column_name)) {
        Some(grid) => grid,
        None => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "Cell column '{column_name}' does not identify its grid; pass the grid explicitly ({})",
                    GridKind::EXPECTED
                ),
            )
            .into())
        }
    };

    // Pre-scan row group extents to compute global bounds and row group horizons
    let mut rg_extents = Vec::with_capacity(num_rgs);
    for rg_i in 0..num_rgs {
        if let Ok(rg) = reader.get_row_group(rg_i) {
            if let Ok(Some(ext)) = scan_row_group_grid_extent(grid, &*rg, cell_col_idx, rg_i) {
                rg_extents.push(ext);
            }
        }
    }

    // If no extents found or empty file, fallback to empty summary
    if rg_extents.is_empty() {
        let metadata = indexed_metadata(grid, 0, 0, json!({}), 0);
        let writer = PmtilesWriter::new(0, 0, [-180.0, -85.0, 180.0, 85.0], metadata.to_string())?;
        writer.finish(pmtiles_path)?;
        return Ok(PmtilesExportSummary {
            total_features: 0,
            valid_features: 0,
            invalid_features_dropped: 0,
            total_tiles: 0,
            capped_cells: 0,
            min_zoom: 0,
            max_zoom: 0,
        });
    }

    let mut global_bounds = Wgs84BoundsAccumulator::new();
    for ext in &rg_extents {
        global_bounds.merge(&ext.bounds);
    }
    let global_bbox = global_bounds.finish([-180.0, -85.0, 180.0, 85.0]);
    // Zoom bands come from the resolutions present in the whole file, so every
    // zoom between the coarsest and finest band has tiles.
    let all_resolutions = rg_extents.iter().fold(0u32, |m, e| m | e.resolutions);
    let zoom_bands = zoom_bands_for_grid_resolutions(grid, all_resolutions);
    let (min_zoom, max_zoom) = zoom_band_extent(&zoom_bands).unwrap_or((0, 0));
    let min_res = rg_extents.iter().map(|e| e.min_res).min().unwrap_or(0);
    let max_cell_radius = max_cell_radius_deg(grid, min_res);
    let safety_margin = 2.5 * max_cell_radius;

    // Schedule row groups North-to-South (descending max_lat)
    let mut scheduled_rgs: Vec<RowGroupExtent> = rg_extents;
    scheduled_rgs.sort_by(|a, b| b.max_lat.total_cmp(&a.max_lat));

    // Compute future horizons
    let n_rgs = scheduled_rgs.len();
    let mut future_horizons = vec![-90.0f64; n_rgs];
    let mut max_future = -90.0f64;
    for k in (0..n_rgs).rev() {
        future_horizons[k] = max_future;
        max_future = max_future.max(scheduled_rgs[k].max_lat);
    }

    // Build dynamic fields metadata for vector layer
    let idx_col = grid.index_column_name();
    let hex_col = grid.hex_column_name();
    let column_names: Vec<&str> = schema.columns().iter().map(|c| c.name()).collect();
    let mut fields_map = serde_json::Map::new();
    fields_map.insert(idx_col.to_string(), json!("Number"));
    fields_map.insert(hex_col.to_string(), json!("String"));
    fields_map.insert("resolution".to_string(), json!("Number"));
    for (idx, col) in schema.columns().iter().enumerate() {
        if idx == cell_col_idx {
            continue;
        }
        let type_str = match col.physical_type() {
            parquet::basic::Type::INT32
            | parquet::basic::Type::INT64
            | parquet::basic::Type::INT96 => "Number",
            parquet::basic::Type::FLOAT | parquet::basic::Type::DOUBLE => "Number",
            parquet::basic::Type::BYTE_ARRAY | parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => {
                "String"
            }
            parquet::basic::Type::BOOLEAN => "Boolean",
        };
        fields_map.insert(
            tile_property_name(col.name(), &column_names).to_string(),
            json!(type_str),
        );
    }

    let mut writer = PmtilesWriter::new(min_zoom, max_zoom, global_bbox, String::new())?;

    let mut accumulator = TilePyramidAccumulator::new(safety_margin);

    let mut total_features = 0usize;
    let mut valid_features = 0usize;
    let mut invalid_dropped = 0usize;

    // Pre-extract column names once so we don't allocate String per field per row
    let col_names: Vec<Cow<'static, str>> = schema
        .columns()
        .iter()
        .map(|f| Cow::Owned(tile_property_name(f.name(), &column_names).to_string()))
        .collect();

    for (k, rg_ext) in scheduled_rgs.iter().enumerate() {
        let rg = reader.get_row_group(rg_ext.rg_idx)?;
        let row_iter = rg.get_row_iter(None)?;

        for row_result in row_iter {
            total_features += 1;
            let row = match row_result {
                Ok(r) => r,
                Err(_) => {
                    invalid_dropped += 1;
                    continue;
                }
            };

            let mut parsed_cell_id = None;
            if let Some((_, field_val)) = row.get_column_iter().nth(cell_col_idx) {
                match field_val {
                    parquet::record::Field::ULong(u) => parsed_cell_id = Some(*u),
                    parquet::record::Field::Long(i) => parsed_cell_id = Some(*i as u64),
                    parquet::record::Field::UInt(u) => parsed_cell_id = Some(u64::from(*u)),
                    parquet::record::Field::Int(i) => parsed_cell_id = Some(*i as u64),
                    parquet::record::Field::UShort(u) => parsed_cell_id = Some(u64::from(*u)),
                    parquet::record::Field::Short(i) => parsed_cell_id = Some(*i as u64),
                    parquet::record::Field::UByte(u) => parsed_cell_id = Some(u64::from(*u)),
                    parquet::record::Field::Byte(i) => parsed_cell_id = Some(*i as u64),
                    parquet::record::Field::Str(s) => {
                        parsed_cell_id = parse_hex_u64(s);
                    }
                    parquet::record::Field::Bytes(b) => {
                        if let Ok(s) = std::str::from_utf8(b.data()) {
                            parsed_cell_id = parse_hex_u64(s);
                        }
                    }
                    _ => {}
                }
            }

            let cell_id = match parsed_cell_id {
                Some(cell_id) => cell_id,
                None => {
                    invalid_dropped += 1;
                    continue;
                }
            };

            let Some((c_lat, c_lon)) = grid.center_lat_lng(cell_id) else {
                invalid_dropped += 1;
                continue;
            };
            let Some((v_merc, v_count)) = cell_boundary_mercator_for(grid, cell_id) else {
                invalid_dropped += 1;
                continue;
            };
            let Some(res_u8) = grid.resolution(cell_id) else {
                invalid_dropped += 1;
                continue;
            };
            valid_features += 1;

            let center_merc = MercatorPoint::from_lat_lng(c_lat, c_lon);
            let vertices_merc = &v_merc[..v_count];

            // Present in the prescan, so the band exists.
            let Some(zooms) = zoom_bands[usize::from(res_u8)] else {
                continue;
            };

            let mut properties = Vec::with_capacity(col_names.len().saturating_sub(1) + 3);
            for (col_i, (_, field_val)) in row.get_column_iter().enumerate() {
                if col_i == cell_col_idx {
                    continue;
                }
                let mvt_val = match field_val {
                    parquet::record::Field::Double(d) => MvtValue::Double(*d),
                    parquet::record::Field::Float(f) => MvtValue::Float(*f),
                    parquet::record::Field::Long(i) => MvtValue::Int(*i),
                    parquet::record::Field::ULong(u) => MvtValue::UInt(*u),
                    parquet::record::Field::Int(i) => MvtValue::Int(*i as i64),
                    parquet::record::Field::UInt(u) => MvtValue::UInt(*u as u64),
                    parquet::record::Field::Short(s) => MvtValue::Int(*s as i64),
                    parquet::record::Field::UShort(u) => MvtValue::UInt(*u as u64),
                    parquet::record::Field::Byte(b) => MvtValue::Int(*b as i64),
                    parquet::record::Field::UByte(u) => MvtValue::UInt(*u as u64),
                    parquet::record::Field::Str(s) => MvtValue::String(s.clone()),
                    parquet::record::Field::Bool(b) => MvtValue::Bool(*b),
                    _ => continue,
                };
                if let Some(col_name) = col_names.get(col_i) {
                    properties.push((col_name.clone(), mvt_val));
                }
            }

            if !properties.iter().any(|(k, _)| k == idx_col) {
                properties.push((Cow::Borrowed(idx_col), MvtValue::UInt(cell_id)));
            }
            if !properties.iter().any(|(k, _)| k == hex_col) {
                properties.push((Cow::Borrowed(hex_col), MvtValue::from_hex_u64(cell_id)));
            }
            if !properties.iter().any(|(k, _)| k == "resolution") {
                properties.push((Cow::Borrowed("resolution"), MvtValue::UInt(res_u8 as u64)));
            }

            accumulator.add_cell_mercator_zooms(
                cell_id,
                center_merc,
                vertices_merc,
                zooms,
                properties,
            );
        }

        // Streaming Horizon Eviction: Evict and compress all tiles completed prior to the remaining horizon
        let lat_horizon = future_horizons[k];
        accumulator.evict_and_write_tiles(lat_horizon, &mut writer)?;
    }

    let capped_cells = accumulator.capped_cells;
    accumulator.flush_all(&mut writer)?;
    let metadata = indexed_metadata(
        grid,
        min_zoom,
        max_zoom,
        serde_json::Value::Object(fields_map),
        capped_cells,
    );

    writer.set_metadata(global_bbox, metadata.to_string());
    let total_tiles = writer.tile_count();
    writer.finish(pmtiles_path)?;

    Ok(PmtilesExportSummary {
        total_features,
        valid_features,
        invalid_features_dropped: invalid_dropped,
        total_tiles,
        capped_cells,
        min_zoom,
        max_zoom,
    })
}

#[cfg(test)]
mod tests {
    use super::tile_property_name;

    #[test]
    fn categorical_scan_columns_take_the_tile_property_names() {
        let columns = ["h3_index", "majority_class", "total_count", "entropy"];
        assert_eq!(tile_property_name("majority_class", &columns), "majority");
        assert_eq!(tile_property_name("total_count", &columns), "count");
        assert_eq!(tile_property_name("entropy", &columns), "entropy");
        // A file that already has the tile name keeps both columns as they are.
        let both = ["majority_class", "majority", "total_count", "count"];
        assert_eq!(
            tile_property_name("majority_class", &both),
            "majority_class"
        );
        assert_eq!(tile_property_name("total_count", &both), "total_count");
    }
}
