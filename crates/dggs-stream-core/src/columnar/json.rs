//! Shared JSON serialization for columnar [`RecordBatch`] output.
//!
//! Both newline-delimited row output and Python's column-oriented JSON export use the
//! same scalar conversions: invalid rows are null, non-finite floats are null, binary
//! values are lowercase hexadecimal strings, and histogram rows use their structured
//! object/array representation.

use crate::columnar::{ColumnArray, ColumnSchema, RecordBatch};
use crate::error::{DggsStreamError, Result};

/// Convert one row of `column` to its JSON representation.
pub fn column_json_value(column: &ColumnArray, row: usize) -> serde_json::Value {
    if let Some(validity) = column.validity() {
        if !validity[row] {
            return serde_json::Value::Null;
        }
    }
    match column {
        ColumnArray::UInt64 { values, .. } => serde_json::json!(values[row]),
        ColumnArray::Int64 { values, .. } => serde_json::json!(values[row]),
        ColumnArray::UInt8 { values, .. } => serde_json::json!(values[row]),
        ColumnArray::Float64 { values, .. } => {
            let value = values[row];
            if value.is_finite() {
                serde_json::json!(value)
            } else {
                serde_json::Value::Null
            }
        }
        ColumnArray::Boolean { values, .. } => serde_json::json!(values[row]),
        ColumnArray::Utf8 { values, .. } => serde_json::json!(values[row]),
        ColumnArray::Binary { values, .. } => {
            let mut hex = String::with_capacity(values[row].len() * 2);
            for &byte in &values[row] {
                use std::fmt::Write as _;
                let _ = write!(&mut hex, "{byte:02x}");
            }
            serde_json::Value::String(hex)
        }
        ColumnArray::Histogram(column) => {
            serde_json::from_str(&column.row_json(row)).unwrap_or(serde_json::Value::Null)
        }
    }
}

/// Convert one row of `batch` to a JSON object keyed by schema field name.
pub fn row_json_object(batch: &RecordBatch, row: usize) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(batch.columns.len());
    for (col_idx, field) in batch.schema.fields.iter().enumerate() {
        map.insert(
            field.name.clone(),
            column_json_value(&batch.columns[col_idx], row),
        );
    }
    serde_json::Value::Object(map)
}

/// Serialize batches as a column-oriented JSON object:
/// `{"column_name": [row0, row1, ...], ...}`.
///
/// `schema` must match every batch's field order and column count; it is the schema
/// returned with the batches by the scan or stream being serialized.
pub fn batches_to_columnar_json(schema: &ColumnSchema, batches: &[RecordBatch]) -> Result<String> {
    let total_rows: usize = batches.iter().map(|batch| batch.num_rows).sum();
    let mut map = serde_json::Map::with_capacity(schema.fields.len());

    for (col_idx, field) in schema.fields.iter().enumerate() {
        let mut values = Vec::with_capacity(total_rows);
        for batch in batches {
            let column = &batch.columns[col_idx];
            values.extend((0..batch.num_rows).map(|row| column_json_value(column, row)));
        }
        map.insert(field.name.clone(), serde_json::Value::Array(values));
    }

    serde_json::to_string(&serde_json::Value::Object(map))
        .map_err(|error| DggsStreamError::StreamFailed(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columnar::{ArrowDataType, ColumnField, HistogramColumn};
    use crate::histogram::HistogramEntry;
    use std::sync::Arc;

    #[test]
    fn scalar_and_null_conversions_match_json_contract() {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("valid", ArrowDataType::Float64, true),
            ColumnField::new("invalid", ArrowDataType::Float64, true),
            ColumnField::new("nan", ArrowDataType::Float64, false),
            ColumnField::new("bytes", ArrowDataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::Float64 {
                    values: vec![1.25],
                    validity: Some(vec![true]),
                },
                ColumnArray::Float64 {
                    values: vec![2.5],
                    validity: Some(vec![false]),
                },
                ColumnArray::Float64 {
                    values: vec![f64::NAN],
                    validity: None,
                },
                ColumnArray::Binary {
                    values: vec![vec![0, 15, 255]],
                    validity: None,
                },
            ],
        )
        .unwrap();

        assert_eq!(
            row_json_object(&batch, 0),
            serde_json::json!({
                "valid": 1.25,
                "invalid": null,
                "nan": null,
                "bytes": "000fff",
            })
        );
    }

    #[test]
    fn columnar_json_flattens_batches_and_preserves_histogram_rows() {
        let schema = ColumnSchema::new(vec![
            ColumnField::new("class", ArrowDataType::Int64, false),
            ColumnField::new("histogram", ArrowDataType::ValueHistogram, false),
        ]);
        let arc_schema = Arc::new(schema.clone());
        let batch = |class, entries: &[HistogramEntry]| {
            let mut histogram = HistogramColumn::new(false);
            histogram.push(entries);
            RecordBatch::try_new(
                Arc::clone(&arc_schema),
                vec![
                    ColumnArray::Int64 {
                        values: vec![class],
                        validity: None,
                    },
                    ColumnArray::Histogram(histogram),
                ],
            )
            .unwrap()
        };
        let first = batch(
            1,
            &[HistogramEntry {
                class: 7,
                lower: 7.0,
                upper: 7.0,
                weight: 2.5,
            }],
        );
        let second = batch(2, &[]);

        let json = batches_to_columnar_json(&schema, &[first, second]).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap(),
            serde_json::json!({
                "class": [1, 2],
                "histogram": [{"7": 2.5}, {}],
            })
        );
    }
}
