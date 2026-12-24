//! Parquet to PMTiles v3 Transcoding Engine
//!
//! Streams any cell-indexed Parquet dataset directly into an optimized,
//! multi-zoom PMTiles v3 vector cell archive with streaming latitude
//! horizon eviction to maintain a bounded memory footprint.

use parquet::basic::ConvertedType;
use parquet::file::reader::{FileReader, RowGroupReader, SerializedFileReader};
use parquet::schema::types::Type;
use serde_json::json;
use std::borrow::Cow;
use std::fs::File;
use std::path::Path;

use crate::grid::GridKind;
use crate::pmtiles::features::{indexed_metadata, PmtilesExportSummary, TilePyramidAccumulator};
use crate::pmtiles::mvt::{MercatorPoint, MvtValue};
use crate::pmtiles::pyramid::{
    cell_boundary_mercator_for, max_cell_radius_deg, zoom_band_extent,
    zoom_bands_for_grid_resolutions, zoom_extent_for_grid_resolutions, Wgs84BoundsAccumulator,
};
use crate::pmtiles::writer::PmtilesWriter;

use super::columns::{
    cell_id, check_cell_column, holds_cell_ids, parse_cell_text, TranscodeColumns,
};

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
    let col_reader = rg.get_column_reader(cell_col_idx)?;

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
                        if let Some(cell_id) = parse_cell_text(s) {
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
                        if let Some(cell_id) = parse_cell_text(s) {
                            record_cell(cell_id);
                        }
                    }
                }
            }
        }
        _ => {
            let descr = rg.metadata().schema_descr().column(cell_col_idx);
            check_cell_column(descr.self_type())?;
        }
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

    // Identify the cell column among the top-level columns. Rows are read by top-level
    // column, and a nested column has a leaf column per member.
    let fields = schema.root_schema().get_fields();
    let cell_field = if let Some(target) = cell_column_name {
        fields
            .iter()
            .position(|field| field.name().eq_ignore_ascii_case(target))
            .ok_or_else(|| {
                let available = fields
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
        let detect = |usable: fn(&Type) -> bool| {
            let named = |matches: &dyn Fn(&str) -> bool| {
                fields.iter().position(|f| matches(f.name()) && usable(f))
            };
            // With a grid given, prefer its own columns, then generic columns; never choose
            // another grid's named column or an unrelated property. Without one, a
            // grid-specific name anywhere is unambiguous evidence; use it before generic
            // names, which will fail below without an override.
            named(&|name| {
                GridKind::from_cell_column_name(name)
                    .is_some_and(|g| grid_override.is_none_or(|wanted| g == wanted))
            })
            .or_else(|| named(&|name| matches!(name.to_ascii_lowercase().as_str(), "cell" | "hex")))
        };
        // A column that cannot hold cells is chosen only to say so.
        let selected = detect(holds_cell_ids).or_else(|| detect(|_| true));
        selected.ok_or_else(|| {
            let available = fields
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
    let column_name = fields[cell_field].name();
    check_cell_column(&fields[cell_field])?;
    let cell_col_idx = (0..schema.num_columns())
        .find(|&leaf| schema.get_column_root_idx(leaf) == cell_field)
        .ok_or("the cell column has no data column")?;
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
    // Rows of the row groups that hold no valid cell, which are not read again.
    let mut rows_without_cells = 0usize;
    for rg_i in 0..num_rgs {
        let rg = reader.get_row_group(rg_i)?;
        match scan_row_group_grid_extent(grid, &*rg, cell_col_idx, rg_i)? {
            Some(extent) => rg_extents.push(extent),
            None => rows_without_cells += usize::try_from(rg.metadata().num_rows())?,
        }
    }
    if rg_extents.is_empty() && rows_without_cells > 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "None of the {rows_without_cells} rows has a valid {grid} cell in column \
                 '{column_name}'"
            ),
        )
        .into());
    }

    // A file without rows gives an empty archive.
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
            omitted_columns: Vec::new(),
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
    let columns = TranscodeColumns::new(schema, cell_field)?;
    let mut fields_map = serde_json::Map::new();
    fields_map.insert(idx_col.to_string(), json!("Number"));
    fields_map.insert(hex_col.to_string(), json!("String"));
    fields_map.insert("resolution".to_string(), json!("Number"));
    for property in &columns.properties {
        fields_map.insert(property.name.to_string(), json!(property.field_type));
    }

    let mut writer = PmtilesWriter::new(min_zoom, max_zoom, global_bbox, String::new())?;

    let mut accumulator = TilePyramidAccumulator::new(safety_margin);

    let mut total_features = rows_without_cells;
    let mut valid_features = 0usize;
    let mut invalid_dropped = rows_without_cells;

    for (k, rg_ext) in scheduled_rgs.iter().enumerate() {
        let rg = reader.get_row_group(rg_ext.rg_idx)?;
        let row_iter = rg.get_row_iter(Some(columns.projection.clone()))?;

        let mut int96_columns = columns.int96_readers(&*rg)?;

        for row_result in row_iter {
            total_features += 1;
            // A row that cannot be decoded is a damaged file, not a row without a cell.
            let row = row_result?;
            for column in &mut int96_columns {
                column.advance()?;
            }
            let mut row_fields = row.get_column_iter().map(|(_, field)| field);
            let Some(cell_id) = row_fields.next().and_then(cell_id) else {
                invalid_dropped += 1;
                continue;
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

            let mut properties = Vec::with_capacity(columns.properties.len() + 3);
            for (column, field) in columns.properties.iter().zip(row_fields) {
                if let Some(value) = column.value(field) {
                    properties.push((column.name.clone(), value));
                }
            }
            for column in &int96_columns {
                if let Some(text) = column.text() {
                    properties.push((column.name.clone(), MvtValue::String(text)));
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
    let mut metadata = indexed_metadata(
        grid,
        min_zoom,
        max_zoom,
        serde_json::Value::Object(fields_map),
        capped_cells,
    );
    if !columns.omitted.is_empty() {
        metadata["omitted_columns"] = json!(columns.omitted);
    }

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
        omitted_columns: columns.omitted,
    })
}
