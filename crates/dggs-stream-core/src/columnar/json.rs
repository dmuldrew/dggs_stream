//! Shared JSON serialization for columnar [`RecordBatch`] output.
//!
//! Both newline-delimited row output and Python's column-oriented JSON export use the
//! same scalar conversions: invalid rows are null, non-finite floats are null, binary
//! values are lowercase hexadecimal strings, and histogram rows use their structured
//! object/array representation.

use std::collections::BTreeMap;
use std::io::Write;
use std::ops::Range;

use rayon::prelude::*;

use crate::columnar::{ColumnArray, ColumnSchema, RecordBatch};
use crate::encoding::{fast_hex_str, fast_hex_u64};
use crate::error::{DggsStreamError, Result};

/// Most rows of a batch formatted together by one thread in [`write_jsonl_batch`].
const JSONL_CHUNK_ROWS: usize = 2048;

/// Most text, by estimate, in one chunk of [`write_jsonl_batch`], unless one row is longer.
const JSONL_CHUNK_BYTES: usize = 1 << 20;

/// Chunks formatted per thread before [`write_jsonl_batch`] writes them, which bounds the
/// text held in memory at once.
const JSONL_CHUNKS_PER_THREAD: usize = 4;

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
        ColumnArray::CellHex(cells) => serde_json::json!(fast_hex_str(cells[row], &mut [0; 16])),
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
    // zarrs enables serde_json's preserve_order feature. Keep the original
    // sorted output identical to the streaming JSON Lines writer.
    map.sort_keys();
    serde_json::Value::Object(map)
}

/// The columns of `batch` in sorted key order (a name
/// given twice keeps its last column, as [`row_json_object`] does), each with its key
/// already written out as `"name":`.
fn json_keys(batch: &RecordBatch) -> Result<Vec<(usize, Vec<u8>)>> {
    let names: BTreeMap<&str, usize> = batch
        .schema
        .fields
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name.as_str(), index))
        .collect();
    names
        .into_iter()
        .map(|(name, index)| {
            let mut key = Vec::with_capacity(name.len() + 3);
            write_json(&mut key, name)?;
            key.push(b':');
            Ok((index, key))
        })
        .collect()
}

/// Append `value` as `serde_json` writes it.
fn write_json<T: serde::Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<()> {
    serde_json::to_writer(out, value)
        .map_err(|error| DggsStreamError::StreamFailed(error.to_string()))
}

/// Append row `row` of `column`, exactly as `serde_json` writes [`column_json_value`].
fn write_column_value(out: &mut Vec<u8>, column: &ColumnArray, row: usize) -> Result<()> {
    if column.validity().is_some_and(|validity| !validity[row]) {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    match column {
        ColumnArray::UInt64 { values, .. } => write_json(out, &values[row]),
        ColumnArray::Int64 { values, .. } => write_json(out, &values[row]),
        ColumnArray::UInt8 { values, .. } => write_json(out, &values[row]),
        ColumnArray::Float64 { values, .. } if !values[row].is_finite() => {
            out.extend_from_slice(b"null");
            Ok(())
        }
        ColumnArray::Float64 { values, .. } => write_json(out, &values[row]),
        ColumnArray::Boolean { values, .. } => {
            out.extend_from_slice(if values[row] { b"true" } else { b"false" });
            Ok(())
        }
        ColumnArray::Utf8 { values, .. } => write_json(out, values[row].as_str()),
        ColumnArray::CellHex(cells) => write_json(out, fast_hex_str(cells[row], &mut [0; 16])),
        ColumnArray::Binary { values, .. } => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.reserve(values[row].len() * 2 + 2);
            out.push(b'"');
            for &byte in &values[row] {
                out.push(HEX[usize::from(byte >> 4)]);
                out.push(HEX[usize::from(byte & 15)]);
            }
            out.push(b'"');
            Ok(())
        }
        ColumnArray::Histogram(_) => write_json(out, &column_json_value(column, row)),
    }
}

/// Append `rows` of `batch` as JSON Lines, each line exactly as `serde_json` writes
/// [`row_json_object`].
fn write_json_lines(
    out: &mut Vec<u8>,
    batch: &RecordBatch,
    keys: &[(usize, Vec<u8>)],
    rows: Range<usize>,
) -> Result<()> {
    for row in rows {
        out.push(b'{');
        for (position, (index, key)) in keys.iter().enumerate() {
            if position > 0 {
                out.push(b',');
            }
            out.extend_from_slice(key);
            write_column_value(out, &batch.columns[*index], row)?;
        }
        out.extend_from_slice(b"}\n");
    }
    Ok(())
}

/// About how many bytes row `row` of `column` takes as JSON, or `None` for a column whose
/// values all take about the same.
fn variable_json_bytes(column: &ColumnArray, row: usize) -> Option<usize> {
    match column {
        ColumnArray::Utf8 { values, .. } => Some(values[row].len() + 2),
        ColumnArray::CellHex(cells) => Some(fast_hex_u64(cells[row], &mut [0; 16]).len() + 2),
        ColumnArray::Binary { values, .. } => Some(values[row].len() * 2 + 2),
        ColumnArray::Histogram(histogram) => {
            let entries = histogram.offsets[row + 1].abs_diff(histogram.offsets[row]) as usize;
            Some(entries * if histogram.binned { 72 } else { 48 } + 2)
        }
        _ => None,
    }
}

/// The rows of `batch` cut into chunks of at most [`JSONL_CHUNK_ROWS`] rows and about
/// [`JSONL_CHUNK_BYTES`] of text (a longer row is a chunk of its own).
fn jsonl_chunks(batch: &RecordBatch, keys: &[(usize, Vec<u8>)]) -> Vec<Range<usize>> {
    let rows = batch.num_rows;
    // Each key, and a fixed-width value at most 24 characters (an f64 or i64).
    let fixed: usize = keys.iter().map(|(_, key)| key.len() + 25).sum();
    let variable: Vec<&ColumnArray> = keys
        .iter()
        .map(|(index, _)| &batch.columns[*index])
        .filter(|column| rows > 0 && variable_json_bytes(column, 0).is_some())
        .collect();
    let mut chunks = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for row in 0..rows {
        let row_bytes = fixed
            + variable
                .iter()
                .filter_map(|column| variable_json_bytes(column, row))
                .sum::<usize>();
        if row > start && (row - start >= JSONL_CHUNK_ROWS || bytes + row_bytes > JSONL_CHUNK_BYTES)
        {
            chunks.push(start..row);
            (start, bytes) = (row, 0);
        }
        bytes += row_bytes;
    }
    if start < rows {
        chunks.push(start..rows);
    }
    chunks
}

/// Write every row of `batch` to `writer` as a line of JSON: the object [`row_json_object`]
/// gives, byte for byte as `serde_json` writes it, and a newline. Rows are formatted in
/// chunks of a few thousand rows or about a megabyte of text, several at a time on the
/// rayon pool, and written in order, so the text held at once stays a few megabytes per
/// thread.
pub fn write_jsonl_batch<W: Write + ?Sized>(writer: &mut W, batch: &RecordBatch) -> Result<()> {
    let keys = json_keys(batch)?;
    let chunks = jsonl_chunks(batch, &keys);
    let format = |rows: &Range<usize>| -> Result<Vec<u8>> {
        let mut out = Vec::new();
        write_json_lines(&mut out, batch, &keys, rows.clone())?;
        Ok(out)
    };
    if chunks.len() <= 1 {
        for rows in &chunks {
            writer.write_all(&format(rows)?)?;
        }
        return Ok(());
    }
    let round = JSONL_CHUNKS_PER_THREAD * rayon::current_num_threads();
    for round_chunks in chunks.chunks(round) {
        let texts = round_chunks
            .par_iter()
            .map(format)
            .collect::<Result<Vec<_>>>()?;
        for text in texts {
            writer.write_all(&text)?;
        }
    }
    Ok(())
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

    map.sort_keys();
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

    /// Serializes a `serde_json::Value` with object keys in sorted order, whether or not
    /// another crate in the build (e.g. zarrs) turns on serde_json's `preserve_order`.
    struct SortedKeys<'a>(&'a serde_json::Value);

    impl serde::Serialize for SortedKeys<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
            use serde::ser::{SerializeMap, SerializeSeq};
            match self.0 {
                serde_json::Value::Object(map) => {
                    let mut entries: Vec<_> = map.iter().collect();
                    entries.sort_by(|a, b| a.0.cmp(b.0));
                    let mut m = s.serialize_map(Some(entries.len()))?;
                    for (k, v) in entries {
                        m.serialize_entry(k, &SortedKeys(v))?;
                    }
                    m.end()
                }
                serde_json::Value::Array(items) => {
                    let mut seq = s.serialize_seq(Some(items.len()))?;
                    for v in items {
                        seq.serialize_element(&SortedKeys(v))?;
                    }
                    seq.end()
                }
                other => other.serialize(s),
            }
        }
    }

    /// Every line as `serde_json` writes `row_json_object` with sorted keys.
    fn reference_lines(batch: &RecordBatch) -> Vec<u8> {
        let mut out = Vec::new();
        for row in 0..batch.num_rows {
            let obj = row_json_object(batch, row);
            serde_json::to_writer(&mut out, &SortedKeys(&obj)).unwrap();
            out.push(b'\n');
        }
        out
    }

    /// `rows` rows of every column type, with nulls, non-finite floats, escapes and a
    /// repeated name.
    fn every_type_batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("z_float", ArrowDataType::Float64, true),
            ColumnField::new("a_uint", ArrowDataType::UInt64, false),
            ColumnField::new("int", ArrowDataType::Int64, true),
            ColumnField::new("small", ArrowDataType::UInt8, false),
            ColumnField::new("flag", ArrowDataType::Boolean, true),
            ColumnField::new("text \"quoted\" \u{e9}", ArrowDataType::Utf8, false),
            ColumnField::new("bytes", ArrowDataType::Binary, true),
            ColumnField::new("a_uint", ArrowDataType::Int64, false),
            ColumnField::new("histogram", ArrowDataType::ValueHistogram, false),
        ]));
        let floats = [
            0.0,
            -0.0,
            1.0,
            0.1,
            1e21,
            1e-7,
            -2.5e300,
            f64::NAN,
            f64::INFINITY,
            123456.789,
        ];
        let mut histogram = HistogramColumn::new(false);
        for row in 0..rows {
            let entries = [HistogramEntry {
                class: row as i64 % 5,
                lower: 1.5,
                upper: 2.0,
                weight: row as f64 / 3.0,
            }];
            histogram.push(&entries[..row % 2]);
        }
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::Float64 {
                    values: (0..rows)
                        .map(|r| floats[r % floats.len()] * r as f64)
                        .collect(),
                    validity: Some((0..rows).map(|r| r % 7 != 3).collect()),
                },
                ColumnArray::UInt64 {
                    values: (0..rows).map(|r| u64::MAX - r as u64).collect(),
                    validity: None,
                },
                ColumnArray::Int64 {
                    values: (0..rows).map(|r| i64::MIN + r as i64 * 977).collect(),
                    validity: Some((0..rows).map(|r| r % 5 != 0).collect()),
                },
                ColumnArray::UInt8 {
                    values: (0..rows).map(|r| r as u8).collect(),
                    validity: None,
                },
                ColumnArray::Boolean {
                    values: (0..rows).map(|r| r % 3 == 0).collect(),
                    validity: Some((0..rows).map(|r| r % 4 != 1).collect()),
                },
                ColumnArray::Utf8 {
                    values: (0..rows)
                        .map(|r| format!("row {r}: \"\\ \n\t\u{1} caf\u{e9} \u{1f30d}"))
                        .collect(),
                    validity: None,
                },
                ColumnArray::Binary {
                    values: (0..rows)
                        .map(|r| (0..r % 9).map(|b| (b * 37 + r) as u8).collect())
                        .collect(),
                    validity: Some((0..rows).map(|r| r % 6 != 2).collect()),
                },
                ColumnArray::Int64 {
                    values: (0..rows).map(|r| r as i64).collect(),
                    validity: None,
                },
                ColumnArray::Histogram(histogram),
            ],
        )
        .unwrap()
    }

    fn assert_matches_serde_json(batch: &RecordBatch) {
        let mut out = Vec::new();
        write_jsonl_batch(&mut out, batch).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            String::from_utf8(reference_lines(batch)).unwrap()
        );
    }

    #[test]
    fn jsonl_batches_match_serde_json_byte_for_byte() {
        let batch = every_type_batch(60);
        for rows in [0, 1, 5, batch.num_rows] {
            assert_matches_serde_json(&batch.slice(0, rows));
        }
    }

    #[test]
    // Rayon trips crossbeam-epoch's Stacked Borrows issue under Miri, and the batch is large;
    // the formatting itself is covered serially above.
    #[cfg_attr(miri, ignore)]
    fn parallel_jsonl_batches_match_serde_json_byte_for_byte() {
        let rows =
            3 * JSONL_CHUNK_ROWS * JSONL_CHUNKS_PER_THREAD * rayon::current_num_threads() + 17;
        assert_matches_serde_json(&every_type_batch(rows));
    }

    #[test]
    // Rayon trips crossbeam-epoch's Stacked Borrows issue under Miri.
    #[cfg_attr(miri, ignore)]
    fn wide_histogram_rows_are_written_in_small_chunks() {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("cell", ArrowDataType::UInt64, false),
            ColumnField::new("histogram", ArrowDataType::BinHistogram, false),
        ]));
        let rows = 120;
        let mut histogram = HistogramColumn::new(true);
        for row in 0..rows {
            // Row 7 alone is wider than a chunk.
            let bins = if row == 7 { 20_000 } else { 1_000 };
            let entries: Vec<HistogramEntry> = (0..bins)
                .map(|bin| HistogramEntry {
                    class: 0,
                    lower: bin as f64 / 8.0,
                    upper: (bin + 1) as f64 / 8.0,
                    weight: (row * bin % 7) as f64,
                })
                .collect();
            histogram.push(&entries);
        }
        let batch = RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::UInt64 {
                    values: (0..rows as u64).collect(),
                    validity: None,
                },
                ColumnArray::Histogram(histogram),
            ],
        )
        .unwrap();
        let keys = json_keys(&batch).unwrap();
        let chunks = jsonl_chunks(&batch, &keys);
        assert!(chunks.len() > 2, "{chunks:?}");
        assert!(chunks.contains(&(7..8)), "{chunks:?}");
        assert_eq!(chunks.first().unwrap().start, 0);
        assert_eq!(chunks.last().unwrap().end, rows);
        for pair in chunks.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }
        let mut out = Vec::new();
        for chunk in &chunks {
            out.clear();
            write_json_lines(&mut out, &batch, &keys, chunk.clone()).unwrap();
            // The estimate holds the text of every chunk but a single wide row near the cap.
            assert!(
                chunk.len() == 1 || out.len() <= 2 * JSONL_CHUNK_BYTES,
                "{}",
                out.len()
            );
        }
        assert_matches_serde_json(&batch);
    }
}
