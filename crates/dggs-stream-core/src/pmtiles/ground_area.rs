//! Ground-area scans written straight to a PMTiles archive.
use std::path::Path;

use super::{CellFeature, ExternalFeatureExport, MvtValue, PmtilesExportSummary};
use crate::columnar::ground_area::GroundAreaBatchReader;
use crate::columnar::{ArrowDataType, ColumnArray};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;

/// Write every row of `reader` as a cell feature of a PMTiles archive at `path`, holding at
/// most about `memory_budget` bytes of rows before spilling to disk. Every projected column
/// except WKB becomes a property, and the archive metadata names the weighting and the
/// unit of each area under `ground_area`. The scan must project the cell index first and
/// must not be partitioned.
pub fn write_ground_area_pmtiles(
    reader: &mut GroundAreaBatchReader,
    grid: GridKind,
    path: &Path,
    memory_budget: usize,
) -> Result<PmtilesExportSummary> {
    let schema = reader.schema();
    if schema.fields.first().map(|f| f.name.as_str()) != Some(grid.index_column_name()) {
        return Err(DggsStreamError::InvalidParameter(format!(
            "a ground-area PMTiles export needs the {} column first",
            grid.index_column_name()
        )));
    }
    if schema
        .index_of(crate::columnar::PARTIAL_STATE_COLUMN)
        .is_some()
    {
        return Err(DggsStreamError::InvalidParameter(
            "a partitioned scan holds parts of cells: merge the partitions before exporting".into(),
        ));
    }
    let columns: Vec<(usize, String)> = schema
        .fields
        .iter()
        .enumerate()
        .filter(|(_, f)| f.data_type != ArrowDataType::Binary)
        .map(|(i, f)| (i, f.name.clone()))
        .collect();
    let kinds = columns.iter().map(|(i, name)| {
        let kind = match schema.fields[*i].data_type {
            ArrowDataType::Utf8 => "String",
            _ => "Number",
        };
        (name.clone(), kind)
    });
    let mut export = ExternalFeatureExport::new(memory_budget, None)
        .with_grid(grid)
        .with_layer_fields(kinds);
    for batch in reader {
        let batch = batch?;
        let Some(ColumnArray::UInt64 { values: cells, .. }) = batch.columns.first() else {
            return Err(DggsStreamError::StreamFailed(
                "a ground-area scan returned no cell ids".into(),
            ));
        };
        for (row, &cell) in cells.iter().enumerate() {
            let properties = columns
                .iter()
                .filter_map(|(i, name)| Some((name.clone(), property(&batch.columns[*i], row)?)))
                .collect();
            export.push(CellFeature::new(cell, properties))?;
        }
    }
    Ok(export.finish(path)?)
}

/// The value at `row`, or `None` where it is null.
fn property(column: &ColumnArray, row: usize) -> Option<MvtValue> {
    Some(match column {
        ColumnArray::UInt64 { values, .. } => MvtValue::UInt(values[row]),
        ColumnArray::UInt8 { values, .. } => MvtValue::UInt(u64::from(values[row])),
        ColumnArray::Int64 { values, .. } => MvtValue::Int(values[row]),
        ColumnArray::Float64 { values, validity } => {
            if validity.as_ref().is_some_and(|v| !v[row]) {
                return None;
            }
            MvtValue::Double(values[row])
        }
        ColumnArray::Utf8 { values, .. } => MvtValue::String(values[row].clone()),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_values_are_left_out_of_a_feature() {
        let column = ColumnArray::Float64 {
            values: vec![1.5, 0.0, 2.5],
            validity: Some(vec![true, false, true]),
        };
        let found: Vec<_> = (0..3).map(|row| property(&column, row)).collect();
        assert_eq!(
            found,
            [
                Some(MvtValue::Double(1.5)),
                None,
                Some(MvtValue::Double(2.5))
            ]
        );
        let whole = ColumnArray::Float64 {
            values: vec![1.5],
            validity: None,
        };
        assert_eq!(property(&whole, 0), Some(MvtValue::Double(1.5)));
    }
}
