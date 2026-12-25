//! Points from an Arrow IPC stream (stdin, a pipe or a file) or IPC file.

use std::fs::File;
use std::io::{BufReader, Read};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatchReader};
use arrow_cast::cast::{cast_with_options, CastOptions};
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{ArrowError, DataType, SchemaRef, TimeUnit};
use dggs_stream_core::columnar::{ColumnArray, RecordBatch};
use dggs_stream_core::error::{DggsStreamError, Result};
use serde_json::Value;

use crate::input::{invalid, schema_of, Target, Wanted, TICKS_PER_SECOND};

fn arrow_error(e: ArrowError) -> DggsStreamError {
    invalid(format!("cannot read Arrow input: {e}"))
}

/// Points read from Arrow record batches, one batch per input batch: a live producer's
/// batches are not held back.
pub(crate) struct ArrowPoints {
    reader: Box<dyn RecordBatchReader>,
    wanted: Vec<Wanted>,
    /// Per wanted column, the input column.
    indices: Vec<usize>,
}

impl ArrowPoints {
    /// The first bytes of an IPC file.
    pub(crate) const FILE_MAGIC: &'static [u8] = b"ARROW1";

    pub(crate) fn open_stream(
        source: BufReader<Box<dyn Read>>,
        wanted: Vec<Wanted>,
    ) -> Result<Self> {
        let reader = StreamReader::try_new(source, None).map_err(arrow_error)?;
        Self::new(Box::new(reader), wanted)
    }

    pub(crate) fn open_file(file: File, wanted: Vec<Wanted>) -> Result<Self> {
        let reader = FileReader::try_new_buffered(file, None).map_err(arrow_error)?;
        Self::new(Box::new(reader), wanted)
    }

    fn new(reader: Box<dyn RecordBatchReader>, wanted: Vec<Wanted>) -> Result<Self> {
        let schema: SchemaRef = reader.schema();
        let mut indices = Vec::with_capacity(wanted.len());
        for w in &wanted {
            let index = schema
                .index_of(&w.source)
                .map_err(|_| invalid(format!("Arrow input has no column '{}'", w.source)))?;
            check_type(schema.field(index).data_type(), w)?;
            indices.push(index);
        }
        Ok(Self {
            reader,
            wanted,
            indices,
        })
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batch) = self.reader.next() else {
            return Ok(None);
        };
        let batch = batch.map_err(arrow_error)?;
        let columns = self
            .indices
            .iter()
            .zip(&self.wanted)
            .map(|(&index, w)| convert(batch.column(index), w))
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(schema_of(&self.wanted), columns).map(Some)
    }
}

/// The type of a dictionary's values, or the type itself.
fn plain(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, values) => plain(values),
        other => other,
    }
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn check_type(data_type: &DataType, w: &Wanted) -> Result<()> {
    let data_type = plain(data_type);
    let numeric = data_type.is_numeric() && !data_type.is_decimal();
    let ok = match w.target {
        Target::Float | Target::Class => numeric,
        Target::Time => {
            numeric
                || matches!(
                    data_type,
                    DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
                )
        }
        Target::Key => data_type.is_integer() || is_text(data_type),
        Target::Wkb => matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        ),
    };
    if ok {
        return Ok(());
    }
    Err(invalid(format!(
        "Arrow column '{}' must be {}, got {data_type}",
        w.source,
        match w.target {
            Target::Float | Target::Class => "numeric",
            Target::Time => "a timestamp, a date or numeric",
            Target::Key => "text or an integer",
            Target::Wkb => "binary WKB",
        }
    )))
}

/// Cast, failing on a value that does not fit.
fn to(column: &ArrayRef, data_type: &DataType, w: &Wanted) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(column, data_type, &options)
        .map_err(|e| invalid(format!("Arrow column '{}': {e}", w.source)))
}

fn validity(array: &dyn Array) -> Option<Vec<bool>> {
    array
        .nulls()
        .filter(|n| n.null_count() > 0)
        .map(|n| n.iter().collect())
}

fn floats(column: &ArrayRef, w: &Wanted) -> Result<ColumnArray> {
    let array = to(column, &DataType::Float64, w)?;
    let array = array.as_primitive::<Float64Type>();
    let valid = validity(array);
    // A null's slot holds any value; NaN marks it as the other readers do.
    let mut values = array.values().to_vec();
    if let Some(valid) = &valid {
        for (value, _) in values.iter_mut().zip(valid).filter(|(_, &ok)| !ok) {
            *value = f64::NAN;
        }
    }
    Ok(ColumnArray::Float64 {
        values,
        validity: valid,
    })
}

/// Floats as integers by `convert`, null where they have none.
fn rounded(column: &ArrayRef, w: &Wanted, convert: fn(f64) -> Option<i64>) -> Result<ColumnArray> {
    let array = to(column, &DataType::Float64, w)?;
    let values: Vec<Option<i64>> = array
        .as_primitive::<Float64Type>()
        .iter()
        .map(|v| v.and_then(convert))
        .collect();
    Ok(optional(values))
}

fn optional(values: Vec<Option<i64>>) -> ColumnArray {
    let valid: Vec<bool> = values.iter().map(Option::is_some).collect();
    ColumnArray::Int64 {
        values: values.into_iter().map(Option::unwrap_or_default).collect(),
        validity: (!valid.iter().all(|&v| v)).then_some(valid),
    }
}

/// Convert an input column as the Parquet and NDJSON readers do.
fn convert(column: &ArrayRef, w: &Wanted) -> Result<ColumnArray> {
    let data_type = plain(column.data_type()).clone();
    match w.target {
        Target::Float => floats(column, w),
        Target::Class if data_type.is_floating() => {
            rounded(column, w, |v| v.is_finite().then(|| v.round() as i64))
        }
        Target::Class => {
            let array = to(column, &DataType::Int64, w)?;
            let array = array.as_primitive::<Int64Type>();
            Ok(ColumnArray::Int64 {
                values: array.values().to_vec(),
                validity: validity(array),
            })
        }
        Target::Time if data_type.is_floating() => rounded(column, w, |v| {
            let ms = (v * TICKS_PER_SECOND as f64).floor();
            (ms.is_finite() && ms.abs() < 9.0e15).then_some(ms as i64)
        }),
        Target::Time => {
            let (column, per_ms, ms_per) = match data_type {
                DataType::Timestamp(TimeUnit::Second, _) => (Arc::clone(column), 1, 1000),
                DataType::Timestamp(TimeUnit::Millisecond, _) => (Arc::clone(column), 1, 1),
                DataType::Timestamp(TimeUnit::Microsecond, _) => (Arc::clone(column), 1000, 1),
                DataType::Timestamp(TimeUnit::Nanosecond, _) => (Arc::clone(column), 1_000_000, 1),
                DataType::Date64 => (Arc::clone(column), 1, 1),
                DataType::Date32 => (to(column, &DataType::Int32, w)?, 1, 86_400_000),
                _ => (Arc::clone(column), 1, TICKS_PER_SECOND),
            };
            let ticks = to(&column, &DataType::Int64, w)?;
            Ok(optional(
                ticks
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|v| v.and_then(|v| v.div_euclid(per_ms).checked_mul(ms_per)))
                    .collect(),
            ))
        }
        Target::Key => {
            let text = to(column, &DataType::Utf8, w)?;
            let text = text.as_string::<i32>();
            let quoted = is_text(&data_type);
            Ok(ColumnArray::Utf8 {
                values: text
                    .iter()
                    .map(|v| match v {
                        Some(v) if quoted => Value::from(v).to_string(),
                        v => v.unwrap_or_default().to_owned(),
                    })
                    .collect(),
                validity: validity(text),
            })
        }
        Target::Wkb => {
            let bytes = to(column, &DataType::Binary, w)?;
            let bytes = bytes.as_binary::<i32>();
            Ok(ColumnArray::Binary {
                values: bytes
                    .iter()
                    .map(|v| v.unwrap_or_default().to_vec())
                    .collect(),
                validity: validity(bytes),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::{open, PointInput};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        DictionaryArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch as Batch,
        StringArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_ipc::writer::{FileWriter, StreamWriter};

    fn wanted(list: &[(&str, &'static str, Target)]) -> Vec<Wanted> {
        list.iter()
            .map(|&(source, name, target)| Wanted {
                source: source.into(),
                name,
                target,
            })
            .collect()
    }

    fn batch() -> Batch {
        let ids: DictionaryArray<Int32Type> = [Some("a"), None, Some("b")].into_iter().collect();
        Batch::try_from_iter_with_nullable([
            (
                "x",
                Arc::new(Float32Array::from(vec![Some(1.5), None, Some(3.0)])) as ArrayRef,
                true,
            ),
            (
                "t",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_500_999),
                    Some(-1),
                    None,
                ])),
                true,
            ),
            ("s", Arc::new(Int32Array::from(vec![5, -6, 7])), false),
            (
                "f",
                Arc::new(Float64Array::from(vec![2.6, f64::NAN, 1.2345])),
                false,
            ),
            ("id", Arc::new(ids), true),
            ("n", Arc::new(UInt64Array::from(vec![1, 2, 3])), false),
        ])
        .unwrap()
    }

    #[test]
    fn columns_convert_as_from_the_other_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let columns = [
            ("x", "x", Target::Float),
            ("t", "t", Target::Time),
            ("s", "s", Target::Time),
            ("f", "f", Target::Class),
            ("f", "ft", Target::Time),
            ("id", "id", Target::Key),
            ("n", "n", Target::Key),
        ];
        for as_file in [false, true] {
            let path = dir.path().join(format!("points-{as_file}.arrow"));
            let out = File::create(&path).unwrap();
            if as_file {
                let mut writer = FileWriter::try_new(out, &batch().schema()).unwrap();
                writer.write(&batch()).unwrap();
                writer.finish().unwrap();
            } else {
                let mut writer = StreamWriter::try_new(out, &batch().schema()).unwrap();
                writer.write(&batch()).unwrap();
                writer.finish().unwrap();
            }
            let mut input = open(path.to_str().unwrap(), wanted(&columns)).unwrap();
            assert!(matches!(input, PointInput::Arrow(_)));
            let got = input.next().unwrap().unwrap();
            assert!(input.next().is_none());
            let json = |row: usize| dggs_stream_core::columnar::json::row_json_object(&got, row);
            let row = |text: &str| serde_json::from_str::<Value>(text).unwrap();
            assert_eq!(
                json(0),
                row(r#"{"x":1.5,"t":1500,"s":5000,"f":3,"ft":2600,"id":"\"a\"","n":"1"}"#)
            );
            assert_eq!(
                json(1),
                row(r#"{"x":null,"t":-1,"s":-6000,"f":null,"ft":null,"id":null,"n":"2"}"#)
            );
            assert_eq!(
                json(2),
                row(r#"{"x":3.0,"t":null,"s":7000,"f":1,"ft":1234,"id":"\"b\"","n":"3"}"#)
            );
        }
    }

    #[test]
    fn unusable_columns_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.arrow");
        let big = Batch::try_from_iter([
            (
                "big",
                Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(vec!["a"]))),
            ("i", Arc::new(Int64Array::from(vec![1]))),
        ])
        .unwrap();
        let mut writer =
            StreamWriter::try_new(File::create(&path).unwrap(), &big.schema()).unwrap();
        writer.write(&big).unwrap();
        writer.finish().unwrap();
        for (column, target, message) in [
            ("nope", Target::Float, "no column 'nope'"),
            ("name", Target::Float, "must be numeric, got Utf8"),
            ("name", Target::Time, "must be a timestamp"),
            ("i", Target::Wkb, "must be binary WKB"),
            ("big", Target::Class, "Arrow column 'big'"),
        ] {
            let error = open(path.to_str().unwrap(), wanted(&[(column, "c", target)]))
                .and_then(|mut input| input.next().unwrap())
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
    }
}
