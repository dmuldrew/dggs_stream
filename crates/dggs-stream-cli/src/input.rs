//! Reading points: Parquet, newline-delimited JSON, Arrow IPC and Kafka messages into
//! batches of the wanted columns, converted alike whatever the input.
//!
//! Coordinates and other numbers become Float64 (class codes Int64), times Int64 epoch
//! milliseconds. A time column may be a timestamp (any unit), a date, or a plain number of
//! seconds; a JSON time is a number of seconds or an RFC 3339 string.

use std::fmt;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::Range;
use std::sync::Arc;

use dggs_stream_core::columnar::{
    ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::column::reader::ColumnReader;
use parquet::file::reader::{FileReader, SerializedFileReader};
use rayon::prelude::*;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::Value;

use crate::arrow_input::ArrowPoints;

/// The most rows in one input batch.
pub const BATCH_ROWS: usize = 65_536;

/// Milliseconds per second: the tick of every time column.
pub(crate) const TICKS_PER_SECOND: i64 = 1000;

pub(crate) fn invalid(message: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(message.into())
}

fn parquet_error(e: parquet::errors::ParquetError) -> DggsStreamError {
    invalid(format!("cannot read Parquet input: {e}"))
}

/// Where a JSON point was read, for error messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum At {
    Line(u64),
    #[cfg(feature = "kafka")]
    Message {
        partition: i32,
        offset: i64,
    },
}

impl fmt::Display for At {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Line(n) => write!(f, "NDJSON line {n}"),
            #[cfg(feature = "kafka")]
            Self::Message { partition, offset } => {
                write!(f, "Kafka message {offset} of partition {partition}")
            }
        }
    }
}

/// How an input column is converted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /// Float64.
    Float,
    /// Int64 class codes: integers as they are, numbers rounded.
    Class,
    /// Int64 epoch milliseconds.
    Time,
    /// Binary WKB.
    Wkb,
    /// A track's name, text or a number: Utf8 holding it as JSON, so 7 and "7" differ.
    Key,
}

/// The output column `name` and how the input column `source` converts to it.
#[derive(Debug, Clone)]
pub(crate) struct Wanted {
    pub(crate) source: String,
    pub(crate) name: &'static str,
    pub(crate) target: Target,
}

/// A column being built: Float64, Int64 or Binary values with validity.
enum Builder {
    Float(Vec<f64>, Vec<bool>),
    Int(Vec<i64>, Vec<bool>),
    Bytes(Vec<Vec<u8>>, Vec<bool>),
    /// Names as JSON text.
    Key(Vec<String>, Vec<bool>),
}

impl Builder {
    fn new(target: Target, capacity: usize) -> Self {
        match target {
            Target::Float => {
                Self::Float(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            Target::Class | Target::Time => {
                Self::Int(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            Target::Wkb => Self::Bytes(Vec::with_capacity(capacity), Vec::with_capacity(capacity)),
            Target::Key => Self::Key(Vec::with_capacity(capacity), Vec::with_capacity(capacity)),
        }
    }

    fn push_bytes(&mut self, value: Option<&[u8]>) {
        match self {
            Self::Bytes(values, valid) => {
                values.push(value.map(<[u8]>::to_vec).unwrap_or_default());
                valid.push(value.is_some());
            }
            Self::Key(..) => self.push_text(value.map(String::from_utf8_lossy).as_deref()),
            _ => unreachable!("only WKB and names read bytes"),
        }
    }

    fn push_text(&mut self, value: Option<&str>) {
        self.push_json(value.map(|v| Value::from(v).to_string()));
    }

    /// Add a name, already as JSON.
    fn push_json(&mut self, value: Option<String>) {
        match self {
            Self::Key(values, valid) => {
                valid.push(value.is_some());
                values.push(value.unwrap_or_default());
            }
            _ => unreachable!("only a name reads text"),
        }
    }

    fn push_float(&mut self, value: Option<f64>) {
        match self {
            Self::Float(values, valid) => {
                values.push(value.unwrap_or(f64::NAN));
                valid.push(value.is_some());
            }
            Self::Int(values, valid) => {
                let value = value.filter(|v| v.is_finite()).map(|v| v.round() as i64);
                values.push(value.unwrap_or(0));
                valid.push(value.is_some());
            }
            Self::Key(..) => self.push_json(value.map(|v| Value::from(v).to_string())),
            Self::Bytes(..) => unreachable!("a WKB column reads no numbers"),
        }
    }

    fn push_int(&mut self, value: Option<i64>) {
        match self {
            Self::Float(..) => self.push_float(value.map(|v| v as f64)),
            Self::Int(values, valid) => {
                values.push(value.unwrap_or(0));
                valid.push(value.is_some());
            }
            Self::Key(..) => self.push_json(value.map(|v| v.to_string())),
            Self::Bytes(..) => unreachable!("a WKB column reads no numbers"),
        }
    }

    /// Add the values of `other`, a builder for the same target.
    fn append(&mut self, other: Self) {
        match (self, other) {
            (Self::Float(values, valid), Self::Float(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            (Self::Int(values, valid), Self::Int(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            (Self::Bytes(values, valid), Self::Bytes(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            (Self::Key(values, valid), Self::Key(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            _ => unreachable!("builders for one column share a target"),
        }
    }

    fn finish(self) -> ColumnArray {
        let validity = |valid: Vec<bool>| (!valid.iter().all(|&v| v)).then_some(valid);
        match self {
            Self::Float(values, valid) => ColumnArray::Float64 {
                values,
                validity: validity(valid),
            },
            Self::Int(values, valid) => ColumnArray::Int64 {
                values,
                validity: validity(valid),
            },
            Self::Bytes(values, valid) => ColumnArray::Binary {
                values,
                validity: validity(valid),
            },
            Self::Key(values, valid) => ColumnArray::Utf8 {
                values,
                validity: validity(valid),
            },
        }
    }
}

pub(crate) fn schema_of(wanted: &[Wanted]) -> Arc<ColumnSchema> {
    Arc::new(ColumnSchema::new(
        wanted
            .iter()
            .map(|w| {
                let data_type = match w.target {
                    Target::Float => ArrowDataType::Float64,
                    Target::Class | Target::Time => ArrowDataType::Int64,
                    Target::Wkb => ArrowDataType::Binary,
                    Target::Key => ArrowDataType::Utf8,
                };
                ColumnField::new(w.name, data_type, true)
            })
            .collect(),
    ))
}

fn batch_of(wanted: &[Wanted], builders: Vec<Builder>) -> Result<RecordBatch> {
    RecordBatch::try_new(
        schema_of(wanted),
        builders.into_iter().map(Builder::finish).collect(),
    )
}

/// `batch` with a column naming the feed partition of each row.
#[cfg(feature = "kafka")]
pub(crate) fn append_partitions(batch: RecordBatch, partitions: Vec<i64>) -> Result<RecordBatch> {
    let mut fields = batch.schema.fields.clone();
    let mut columns = batch.columns;
    fields.push(ColumnField::new(
        dggs_stream_core::points::PARTITION_COLUMN,
        ArrowDataType::Int64,
        false,
    ));
    columns.push(ColumnArray::Int64 {
        values: partitions,
        validity: None,
    });
    RecordBatch::try_new(Arc::new(ColumnSchema::new(fields)), columns)
}

/// Days from 1970-01-01 to the given civil date (proleptic Gregorian).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// An RFC 3339 timestamp (`2024-05-01T12:00:00.250Z`, `2024-05-01 12:00:00+02:00`; no
/// offset means UTC) as epoch milliseconds.
pub fn parse_rfc3339_ms(text: &str) -> Option<i64> {
    let b = text.trim().as_bytes();
    let digits = |range: Range<usize>| -> Option<i64> {
        let part = b.get(range)?;
        if part.is_empty() || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (year, month, day) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    let (hour, minute, second) = (digits(11..13)?, digits(14..16)?, digits(17..19)?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=month_days).contains(&day) || hour > 23 || minute > 59 {
        return None;
    }
    if second > 60 {
        return None;
    }
    let mut i = 19;
    let mut millis = 0;
    if b.get(i) == Some(&b'.') {
        let start = i + 1;
        let mut end = start;
        while b.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        if end == start {
            return None;
        }
        // Milliseconds, truncating finer digits.
        let frac = &text.trim()[start..end];
        let padded: String = frac.chars().chain("00".chars()).take(3).collect();
        millis = padded.parse::<i64>().ok()?;
        i = end;
    }
    let offset_minutes = match b.get(i) {
        None => 0,
        Some(b'Z' | b'z') if i + 1 == b.len() => 0,
        Some(&sign @ (b'+' | b'-')) if b.len() == i + 6 && b[i + 3] == b':' => {
            let (hours, minutes) = (digits(i + 1..i + 3)?, digits(i + 4..i + 6)?);
            if hours > 23 || minutes > 59 {
                return None;
            }
            let minutes = hours * 60 + minutes;
            if sign == b'+' {
                minutes
            } else {
                -minutes
            }
        }
        _ => return None,
    };
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
        - offset_minutes * 60;
    Some(seconds * TICKS_PER_SECOND + millis)
}

/// An NDJSON value read for a wanted column. A missing key and `null` are both
/// [`Field::Missing`], as a lookup that skips nulls finds them.
#[derive(Debug, Clone, Default)]
enum Field {
    #[default]
    Missing,
    Number(serde_json::Number),
    String(String),
    /// A boolean, array or object: never a valid point value.
    Other,
}

impl Field {
    fn of(value: Option<&Value>) -> Self {
        match value {
            None | Some(Value::Null) => Self::Missing,
            Some(Value::Number(n)) => Self::Number(n.clone()),
            Some(Value::String(s)) => Self::String(s.clone()),
            Some(_) => Self::Other,
        }
    }
}

impl<'de> Deserialize<'de> for Field {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct FieldVisitor;
        impl<'de> Visitor<'de> for FieldVisitor {
            type Value = Field;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E>(self) -> std::result::Result<Field, E> {
                Ok(Field::Missing)
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Field, E> {
                Ok(Field::Other)
            }
            fn visit_u64<E>(self, v: u64) -> std::result::Result<Field, E> {
                Ok(Field::Number(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> std::result::Result<Field, E> {
                Ok(Field::Number(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> std::result::Result<Field, E> {
                Ok(serde_json::Number::from_f64(v).map_or(Field::Other, Field::Number))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Field, E> {
                Ok(Field::String(v.to_owned()))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Field, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Field::Other)
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Field, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(Field::Other)
            }
        }
        deserializer.deserialize_any(FieldVisitor)
    }
}

/// Reads one NDJSON object into `fields`, one per wanted column, without building the
/// whole object: other keys are skipped unparsed. A key given twice keeps its last value,
/// as `serde_json` does. Anything but an object is an error.
struct RowSeed<'a> {
    wanted: &'a [Wanted],
    fields: &'a mut [Field],
}

/// Which wanted columns (a bit each) read a key.
struct KeySeed<'a>(&'a [Wanted]);

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = u64;
    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<u64, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed<'_> {
    type Value = u64;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key")
    }
    fn visit_str<E>(self, key: &str) -> std::result::Result<u64, E> {
        Ok(self
            .0
            .iter()
            .enumerate()
            .filter(|(_, w)| w.source == key)
            .fold(0, |mask, (i, _)| mask | 1 << i))
    }
}

impl<'de> DeserializeSeed<'de> for RowSeed<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for RowSeed<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some(mask) = map.next_key_seed(KeySeed(self.wanted))? {
            if mask == 0 {
                map.next_value::<IgnoredAny>()?;
                continue;
            }
            let field: Field = map.next_value()?;
            for (i, slot) in self.fields.iter_mut().enumerate() {
                if mask & 1 << i != 0 {
                    *slot = field.clone();
                }
            }
        }
        Ok(())
    }
}

/// NDJSON lines read into one batch, parsed a chunk at a time on several threads.
const NDJSON_CHUNK_LINES: usize = 4096;

/// NDJSON points, one object per line, read in batches of what has arrived.
pub(crate) struct NdjsonPoints {
    reader: BufReader<Box<dyn Read>>,
    wanted: Vec<Wanted>,
    /// The lines of the batch being read, end to end.
    text: Vec<u8>,
    /// Each non-blank line of the batch: where it is in `text` (trimmed), and its place.
    lines: Vec<(Range<usize>, At)>,
    line_number: u64,
    done: bool,
}

/// Add one point's `fields` (read `at`) to `builders`.
fn push_fields(
    wanted: &[Wanted],
    builders: &mut [Builder],
    fields: &[Field],
    at: At,
) -> Result<()> {
    for ((w, builder), field) in wanted.iter().zip(builders.iter_mut()).zip(fields) {
        let bad = || {
            invalid(format!(
                "{at}: '{}' must be {}",
                w.source,
                match w.target {
                    Target::Time => "a number of seconds or an RFC 3339 string",
                    Target::Key => "text or a number",
                    _ => "a number",
                }
            ))
        };
        match (w.target, field) {
            (_, Field::Missing) => builder.push_float(None),
            (Target::Time, Field::String(s)) => {
                builder.push_int(Some(parse_rfc3339_ms(s).ok_or_else(bad)?))
            }
            (Target::Time, Field::Number(n)) => {
                let ms = match n.as_i64() {
                    Some(s) => s.checked_mul(TICKS_PER_SECOND),
                    None => n
                        .as_f64()
                        .map(|s| (s * TICKS_PER_SECOND as f64).floor())
                        .filter(|ms| ms.abs() < 9.0e15)
                        .map(|ms| ms as i64),
                };
                builder.push_int(Some(ms.ok_or_else(bad)?))
            }
            (Target::Key, Field::String(s)) => builder.push_text(Some(s)),
            (Target::Key, Field::Number(n)) => builder.push_json(Some(n.to_string())),
            (Target::Class, Field::Number(n)) if n.as_i64().is_some() => {
                builder.push_int(n.as_i64())
            }
            (_, Field::Number(n)) => builder.push_float(n.as_f64()),
            (_, Field::String(_) | Field::Other) => return Err(bad()),
        }
    }
    Ok(())
}

/// Read the JSON object `text`, found `at`, into `fields`, one per wanted column.
fn read_fields(wanted: &[Wanted], fields: &mut [Field], text: &str, at: At) -> Result<()> {
    fields.fill(Field::Missing);
    let mut de = serde_json::Deserializer::from_str(text);
    let read = RowSeed { wanted, fields }
        .deserialize(&mut de)
        .and_then(|()| de.end());
    if read.is_ok() {
        return Ok(());
    }
    // Not an object of the expected shape: read it as any JSON value, for the same error
    // (or the same values) as reading the whole row would give.
    let row: Value = serde_json::from_str(text).map_err(|e| invalid(format!("{at}: {e}")))?;
    let object = row
        .as_object()
        .ok_or_else(|| invalid(format!("{at} is not a JSON object")))?;
    for (w, field) in wanted.iter().zip(fields.iter_mut()) {
        *field = Field::of(object.get(&w.source));
    }
    Ok(())
}

/// Convert the NDJSON lines of `chunk`, in `text`, to columns.
fn parse_lines(
    wanted: &[Wanted],
    text: &[u8],
    chunk: &[(Range<usize>, At)],
) -> Result<Vec<Builder>> {
    let mut builders: Vec<Builder> = wanted
        .iter()
        .map(|w| Builder::new(w.target, chunk.len()))
        .collect();
    let mut fields = vec![Field::Missing; wanted.len()];
    for (range, at) in chunk {
        // Every line was checked to be UTF-8 as it was read.
        let text =
            std::str::from_utf8(&text[range.clone()]).map_err(|e| invalid(format!("{at}: {e}")))?;
        read_fields(wanted, &mut fields, text, *at)?;
        push_fields(wanted, &mut builders, &fields, *at)?;
    }
    Ok(builders)
}

/// The JSON objects at `rows` of `text` as one batch, parsed on several threads.
pub(crate) fn parse_batch(
    wanted: &[Wanted],
    text: &[u8],
    rows: &[(Range<usize>, At)],
) -> Result<RecordBatch> {
    // The first error in row order is the one reported.
    let mut chunks = rows
        .par_chunks(NDJSON_CHUNK_LINES)
        .map(|chunk| parse_lines(wanted, text, chunk))
        .collect::<Result<Vec<_>>>()?
        .into_iter();
    let empty = || {
        wanted
            .iter()
            .map(|w| Builder::new(w.target, 0))
            .collect::<Vec<_>>()
    };
    let mut builders = chunks.next().unwrap_or_else(empty);
    for chunk in chunks {
        for (builder, part) in builders.iter_mut().zip(chunk) {
            builder.append(part);
        }
    }
    batch_of(wanted, builders)
}

impl NdjsonPoints {
    pub(crate) fn new(reader: BufReader<Box<dyn Read>>, wanted: Vec<Wanted>) -> Self {
        Self {
            reader,
            wanted,
            text: Vec::new(),
            lines: Vec::new(),
            line_number: 0,
            done: false,
        }
    }

    /// The JSON text of each row of the last batch, in order.
    pub(crate) fn rows(&self) -> impl Iterator<Item = &str> {
        self.lines
            .iter()
            .map(|(range, _)| std::str::from_utf8(&self.text[range.clone()]).unwrap_or_default())
    }

    /// Read the lines of the next batch into `text` and `lines`: up to [`BATCH_ROWS`]
    /// non-blank lines, or fewer once no complete line is buffered.
    fn read_lines(&mut self) -> Result<()> {
        self.text.clear();
        self.lines.clear();
        loop {
            let start = self.text.len();
            if self.reader.read_until(b'\n', &mut self.text)? == 0 {
                self.done = true;
                break;
            }
            self.line_number += 1;
            let line = std::str::from_utf8(&self.text[start..]).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "stream did not contain valid UTF-8",
                )
            })?;
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                let offset = start + (trimmed.as_ptr() as usize - line.as_ptr() as usize);
                self.lines
                    .push((offset..offset + trimmed.len(), At::Line(self.line_number)));
            }
            // Hand over what has arrived rather than wait for more: once no complete line
            // is buffered, the next read may block (a partial line stays buffered).
            let rows = self.lines.len();
            if rows >= BATCH_ROWS || (rows > 0 && !self.reader.buffer().contains(&b'\n')) {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        self.read_lines()?;
        if self.lines.is_empty() {
            return Ok(None);
        }
        parse_batch(&self.wanted, &self.text, &self.lines).map(Some)
    }
}

/// How a Parquet column's values convert.
#[derive(Debug, Clone, Copy)]
enum ParquetScale {
    /// Plain numbers (seconds, for a time).
    Plain,
    /// A timestamp in units of 1/`per_second` s.
    Timestamp { per_second: i64 },
    /// DATE: days.
    Days,
}

/// A Parquet leaf column read as a wanted column.
#[derive(Debug, Clone, Copy)]
struct Leaf {
    index: usize,
    scale: ParquetScale,
    /// An unsigned integer (`UINT_*`), stored in a signed physical type.
    unsigned: bool,
}

/// Parquet points, read row group by row group and cut into batches.
pub(crate) struct ParquetPoints {
    reader: SerializedFileReader<File>,
    wanted: Vec<Wanted>,
    /// Per wanted column: its leaf and conversion.
    leaves: Vec<Leaf>,
    next_group: usize,
    /// The current row group's columns, and the next row to hand out.
    pending: Option<(Vec<ColumnArray>, usize, usize)>,
}

impl ParquetPoints {
    fn open(path: &str, wanted: Vec<Wanted>) -> Result<Self> {
        let reader = SerializedFileReader::new(File::open(path)?)
            .map_err(|e| invalid(format!("cannot read Parquet file {path}: {e}")))?;
        let schema = reader.metadata().file_metadata().schema_descr_ptr();
        let mut leaves = Vec::new();
        for w in &wanted {
            let index = schema
                .columns()
                .iter()
                .position(|c| c.path().string() == w.source)
                .ok_or_else(|| invalid(format!("Parquet file has no column '{}'", w.source)))?;
            let column = schema.column(index);
            if column.max_rep_level() > 0 || column.max_def_level() > 1 {
                return Err(invalid(format!(
                    "Parquet column '{}' is nested; point columns must be top-level",
                    w.source
                )));
            }
            let physical = column.physical_type();
            let decimal = matches!(column.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || column.converted_type() == ConvertedType::DECIMAL;
            if decimal {
                return Err(invalid(format!(
                    "Parquet column '{}' is DECIMAL; write it as DOUBLE",
                    w.source
                )));
            }
            if w.target == Target::Wkb {
                if physical != PhysicalType::BYTE_ARRAY {
                    return Err(invalid(format!(
                        "Parquet column '{}' must be binary WKB, got {physical}",
                        w.source
                    )));
                }
                leaves.push(Leaf {
                    index,
                    scale: ParquetScale::Plain,
                    unsigned: false,
                });
                continue;
            }
            if w.target == Target::Key && physical == PhysicalType::BYTE_ARRAY {
                leaves.push(Leaf {
                    index,
                    scale: ParquetScale::Plain,
                    unsigned: false,
                });
                continue;
            }
            // INT96 is the legacy timestamp encoding (Spark's default): times only.
            let int96_time = physical == PhysicalType::INT96 && w.target == Target::Time;
            if !int96_time
                && !matches!(
                    physical,
                    PhysicalType::INT32
                        | PhysicalType::INT64
                        | PhysicalType::FLOAT
                        | PhysicalType::DOUBLE
                )
            {
                return Err(invalid(format!(
                    "Parquet column '{}' must be numeric (or a timestamp), got {physical}",
                    w.source
                )));
            }
            let scale = match (column.logical_type_ref(), column.converted_type()) {
                (Some(LogicalType::Timestamp(t)), _) => ParquetScale::Timestamp {
                    per_second: match t.unit {
                        TimeUnit::MILLIS => 1_000,
                        TimeUnit::MICROS => 1_000_000,
                        TimeUnit::NANOS => 1_000_000_000,
                    },
                },
                (_, ConvertedType::TIMESTAMP_MILLIS) => {
                    ParquetScale::Timestamp { per_second: 1_000 }
                }
                (_, ConvertedType::TIMESTAMP_MICROS) => ParquetScale::Timestamp {
                    per_second: 1_000_000,
                },
                (Some(LogicalType::Date), _) | (_, ConvertedType::DATE) => ParquetScale::Days,
                _ if int96_time => ParquetScale::Timestamp {
                    per_second: 1_000_000_000,
                },
                _ => ParquetScale::Plain,
            };
            // Unsigned integers are stored in the signed physical types.
            let unsigned = matches!(
                column.logical_type_ref(),
                Some(LogicalType::Integer(t)) if !t.is_signed
            ) || matches!(
                column.converted_type(),
                ConvertedType::UINT_8
                    | ConvertedType::UINT_16
                    | ConvertedType::UINT_32
                    | ConvertedType::UINT_64
            );
            if w.target != Target::Time && !matches!(scale, ParquetScale::Plain) {
                return Err(invalid(format!(
                    "Parquet column '{}' is a date or timestamp; only --time may be one",
                    w.source
                )));
            }
            leaves.push(Leaf {
                index,
                scale,
                unsigned,
            });
        }
        Ok(Self {
            reader,
            wanted,
            leaves,
            next_group: 0,
            pending: None,
        })
    }

    /// Read leaf `index` of row group `group` into a builder for `target`.
    fn read_column(&self, group: usize, leaf: Leaf, w: &Wanted) -> Result<ColumnArray> {
        let Leaf {
            index,
            scale,
            unsigned,
        } = leaf;
        let target = w.target;
        let rg = self.reader.get_row_group(group).map_err(parquet_error)?;
        let rows = rg.metadata().num_rows() as usize;
        let nullable = rg.metadata().column(index).column_descr().max_def_level() > 0;
        let mut builder = Builder::new(target, rows);
        let mut defs: Vec<i16> = Vec::with_capacity(8192);
        // Push `vals` into the builder, spreading them over the definition levels.
        fn spread<T: Clone>(
            nullable: bool,
            defs: &[i16],
            vals: &[T],
            mut push: impl FnMut(Option<T>),
        ) {
            if !nullable {
                vals.iter().for_each(|v| push(Some(v.clone())));
                return;
            }
            let mut next = vals.iter();
            for &d in defs {
                push(if d > 0 { next.next().cloned() } else { None });
            }
        }
        let ticks = |v: i64| -> Option<i64> {
            match scale {
                ParquetScale::Plain => v.checked_mul(TICKS_PER_SECOND),
                ParquetScale::Timestamp { per_second } => Some(if per_second >= TICKS_PER_SECOND {
                    v.div_euclid(per_second / TICKS_PER_SECOND)
                } else {
                    v * (TICKS_PER_SECOND / per_second)
                }),
                ParquetScale::Days => v.checked_mul(86_400 * TICKS_PER_SECOND),
            }
        };
        let float_ticks = |v: f64| {
            let ms = (v * TICKS_PER_SECOND as f64).floor();
            (ms.is_finite() && ms.abs() < 9.0e15).then_some(ms as i64)
        };
        macro_rules! read_all {
            ($reader:expr, $push:expr) => {{
                let mut r = $reader;
                let mut vals = Vec::with_capacity(8192);
                loop {
                    vals.clear();
                    defs.clear();
                    let (read, _, _) = r
                        .read_records(8192, Some(&mut defs), None, &mut vals)
                        .map_err(parquet_error)?;
                    if read == 0 {
                        break;
                    }
                    spread(nullable, &defs, &vals, $push);
                }
            }};
        }
        let is_time = target == Target::Time;
        // An unsigned value beyond `i64` cannot be a class code or a time.
        let mut too_large = false;
        let push_integer = |v: Option<i64>, builder: &mut Builder| {
            if is_time {
                builder.push_int(v.and_then(ticks))
            } else {
                builder.push_int(v)
            }
        };
        match rg.get_column_reader(index).map_err(parquet_error)? {
            ColumnReader::Int32ColumnReader(r) => read_all!(r, |v: Option<i32>| {
                let v = v.map(|v| {
                    if unsigned {
                        i64::from(v as u32)
                    } else {
                        i64::from(v)
                    }
                });
                push_integer(v, &mut builder)
            }),
            ColumnReader::Int64ColumnReader(r) => read_all!(r, |v: Option<i64>| {
                match v {
                    Some(v) if unsigned && v < 0 => {
                        if target == Target::Float {
                            builder.push_float(Some(v as u64 as f64))
                        } else {
                            too_large = true;
                            builder.push_int(None)
                        }
                    }
                    v => push_integer(v, &mut builder),
                }
            }),
            ColumnReader::Int96ColumnReader(r) => {
                read_all!(r, |v: Option<parquet::data_type::Int96>| {
                    builder.push_int(v.map(|t| t.to_millis()))
                })
            }
            ColumnReader::FloatColumnReader(r) => read_all!(r, |v: Option<f32>| {
                let v = v.map(f64::from);
                if is_time {
                    builder.push_int(v.and_then(float_ticks))
                } else {
                    builder.push_float(v)
                }
            }),
            ColumnReader::DoubleColumnReader(r) => read_all!(r, |v: Option<f64>| {
                if is_time {
                    builder.push_int(v.and_then(float_ticks))
                } else {
                    builder.push_float(v)
                }
            }),
            ColumnReader::ByteArrayColumnReader(r) => {
                read_all!(r, |v: Option<parquet::data_type::ByteArray>| {
                    builder.push_bytes(v.as_ref().map(|b| b.data()))
                })
            }
            _ => unreachable!("checked when the file was opened"),
        }
        if too_large {
            return Err(invalid(format!(
                "Parquet column '{}' holds unsigned values above {}, which do not fit {}",
                w.source,
                i64::MAX,
                if is_time { "a time" } else { "a class code" }
            )));
        }
        Ok(builder.finish())
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some((columns, start, rows)) = &mut self.pending {
                if *start < *rows {
                    let end = (*start + BATCH_ROWS).min(*rows);
                    let indices: Vec<usize> = (*start..end).collect();
                    let sliced: Vec<ColumnArray> = if *start == 0 && end == *rows {
                        std::mem::take(columns)
                    } else {
                        columns.iter().map(|c| c.take(&indices)).collect()
                    };
                    *start = end;
                    return RecordBatch::try_new(schema_of(&self.wanted), sliced).map(Some);
                }
                self.pending = None;
            }
            if self.next_group == self.reader.num_row_groups() {
                return Ok(None);
            }
            let group = self.next_group;
            self.next_group += 1;
            let columns = self
                .leaves
                .iter()
                .zip(&self.wanted)
                .map(|(&leaf, w)| self.read_column(group, leaf, w))
                .collect::<Result<Vec<_>>>()?;
            let rows = columns.first().map_or(0, ColumnArray::len);
            self.pending = Some((columns, 0, rows));
        }
    }
}

/// The input's batches, with the columns renamed to `lon`, `lat`, `value`, `weight`,
/// `accuracy` and `time`.
pub(crate) enum PointInput {
    Ndjson(NdjsonPoints),
    Arrow(Box<ArrowPoints>),
    #[cfg(feature = "kafka")]
    Kafka(Box<crate::kafka::KafkaPoints>),
    Parquet(Box<ParquetPoints>),
}

impl Iterator for PointInput {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Ndjson(p) => p.next_batch(),
            Self::Arrow(p) => p.next_batch(),
            #[cfg(feature = "kafka")]
            Self::Kafka(p) => p.next_batch(),
            Self::Parquet(p) => p.next_batch(),
        }
        .transpose()
    }
}

/// Whether the file at `path` starts with `magic`.
fn starts_with(path: &str, magic: &[u8]) -> Result<bool> {
    let mut start = Vec::with_capacity(magic.len());
    File::open(path)?
        .take(magic.len() as u64)
        .read_to_end(&mut start)?;
    Ok(start == magic)
}

/// Whether `path` is a Parquet file.
pub(crate) fn is_parquet(path: &str) -> Result<bool> {
    starts_with(path, b"PAR1")
}

/// Open `path`, or stdin for `-`: Parquet (files only), an Arrow IPC stream or file, or
/// NDJSON, whichever its first bytes say.
pub(crate) fn open(path: &str, wanted: Vec<Wanted>) -> Result<PointInput> {
    if path != "-" {
        if is_parquet(path)? {
            let points = ParquetPoints::open(path, wanted)?;
            return Ok(PointInput::Parquet(Box::new(points)));
        }
        if starts_with(path, ArrowPoints::FILE_MAGIC)? {
            let points = ArrowPoints::open_file(File::open(path)?, wanted)?;
            return Ok(PointInput::Arrow(Box::new(points)));
        }
    }
    let source: Box<dyn Read> = if path == "-" {
        Box::new(io::stdin())
    } else {
        Box::new(File::open(path)?)
    };
    let mut reader = BufReader::with_capacity(1 << 20, source);
    // An IPC stream starts with the bytes FF FF FF FF, which are not UTF-8 text.
    if reader.fill_buf()?.first() == Some(&0xFF) {
        let points = ArrowPoints::open_stream(reader, wanted)?;
        return Ok(PointInput::Arrow(Box::new(points)));
    }
    Ok(PointInput::Ndjson(NdjsonPoints::new(reader, wanted)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dggs_stream_core::points::{
        LAT_COLUMN, LON_COLUMN, TIME_COLUMN, VALUE_COLUMN, WEIGHT_COLUMN,
    };

    /// Reads `chunks` one per call, then fails as a blocked pipe would.
    struct Chunks(Vec<&'static [u8]>);

    impl Read for Chunks {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Err(io::Error::other("the feed has no more bytes yet"));
            }
            let chunk = self.0.remove(0);
            buf[..chunk.len()].copy_from_slice(chunk);
            Ok(chunk.len())
        }
    }

    #[test]
    fn hands_over_complete_lines_before_a_partial_one() {
        let wanted = vec![
            Wanted {
                source: "lon".into(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: "lat".into(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ];
        let mut points = NdjsonPoints::new(
            BufReader::new(Box::new(Chunks(vec![
                b"{\"lon\": 1, \"lat\": 2}\n{\"lon\": 3, \"lat\": 4}\n{\"lon\": 5,",
            ]))),
            wanted,
        );
        // Two complete lines come out without reading again for the rest of the third.
        assert_eq!(points.next_batch().unwrap().unwrap().num_rows, 2);
        assert!(points.next_batch().is_err());
    }

    /// Every batch of `input`, read as NDJSON points with `wanted` columns.
    fn read_ndjson(wanted: &[Wanted], input: &str) -> Result<Vec<RecordBatch>> {
        let mut points = NdjsonPoints::new(
            BufReader::new(Box::new(io::Cursor::new(input.as_bytes().to_vec()))),
            wanted.to_vec(),
        );
        std::iter::from_fn(|| points.next_batch().transpose()).collect()
    }

    /// `input` read line by line through whole `serde_json` values.
    fn read_ndjson_values(wanted: &[Wanted], input: &str) -> Result<RecordBatch> {
        let mut builders: Vec<Builder> = wanted.iter().map(|w| Builder::new(w.target, 0)).collect();
        for (index, line) in input.lines().enumerate() {
            let at = At::Line(index as u64 + 1);
            if line.trim().is_empty() {
                continue;
            }
            let row: Value =
                serde_json::from_str(line).map_err(|e| invalid(format!("{at}: {e}")))?;
            let object = row
                .as_object()
                .ok_or_else(|| invalid(format!("{at} is not a JSON object")))?;
            let fields: Vec<Field> = wanted
                .iter()
                .map(|w| Field::of(object.get(&w.source)))
                .collect();
            push_fields(wanted, &mut builders, &fields, at)?;
        }
        batch_of(wanted, builders)
    }

    #[test]
    fn ndjson_reads_only_the_wanted_keys_as_whole_values_would() {
        let wanted = |source: [&str; 5]| -> Vec<Wanted> {
            [
                LON_COLUMN,
                LAT_COLUMN,
                VALUE_COLUMN,
                WEIGHT_COLUMN,
                TIME_COLUMN,
            ]
            .into_iter()
            .zip(source)
            .zip([
                Target::Float,
                Target::Float,
                Target::Class,
                Target::Float,
                Target::Time,
            ])
            .map(|((name, source), target)| Wanted {
                source: source.into(),
                name,
                target,
            })
            .collect()
        };
        // The value and the weight read the same key.
        let wanted = wanted(["lon", "lat", "v", "v", "t"]);
        let line = |i: usize| {
            match i % 9 {
            0 => format!(r#"{{"lon": {i}.5, "lat": -{i}, "v": {i}, "t": {i}.25}}"#),
            1 => format!(
                r#"{{"l\u006fn": 1e-3, "lat": 2, "v": 2.6, "t": "2024-05-01T12:00:0{}Z"}}"#,
                i % 10
            ),
            2 => format!(r#"{{"lon": 1, "lon": {i}, "lat": null, "v": null, "t": {i}}}"#),
            3 => format!(
                r#"{{"extra": {{"lon": [1, {{"v": 9}}], "s": "x\"y"}}, "lon": 3, "lat": 4, "t": -{i}}}"#
            ),
            4 => r#"  {"lat": 18446744073709551615, "v": -9223372036854775808, "lon": -0, "t": 1.7e9}  "#.into(),
            5 => "   ".into(),
            6 => format!(r#"{{"lon": 5, "lat": 6, "v": 7, "lon": null, "t": {i}000}}"#),
            7 => "{}".into(),
            _ => r#"{"t": 0, "v": 1, "flag": true, "list": [], "lon": 1.0000000000000002, "lat": 2}"#.into(),
        }
        };
        // Enough lines for several batches, each parsed in several chunks.
        let input: String = (0..2 * BATCH_ROWS + 1234).map(|i| line(i) + "\n").collect();
        let batches = read_ndjson(&wanted, &input).unwrap();
        assert!(batches.len() >= 2);
        let expected = read_ndjson_values(&wanted, &input).unwrap();
        let mut start = 0;
        for batch in &batches {
            let part = expected.slice(start, batch.num_rows);
            for (got, want) in batch.columns.iter().zip(&part.columns) {
                assert_eq!(format!("{got:?}"), format!("{want:?}"));
            }
            start += batch.num_rows;
        }
        assert_eq!(start, expected.num_rows);
    }

    #[test]
    fn ndjson_reports_the_first_bad_line() {
        let wanted = vec![
            Wanted {
                source: "lon".into(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: "lat".into(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ];
        let good = r#"{"lon": 1, "lat": 2}"#;
        for (bad, message) in [
            ("[1, 2]", "NDJSON line 10001 is not a JSON object"),
            ("{\"lon\": 1,", "NDJSON line 10001: EOF while parsing"),
            (r#"{"lon": 1} 2"#, "NDJSON line 10001: trailing characters"),
            (
                r#"{"lon": true, "lat": 2}"#,
                "NDJSON line 10001: 'lon' must be a number",
            ),
            (
                r#"{"lon": "1", "lat": 2}"#,
                "NDJSON line 10001: 'lon' must be a number",
            ),
        ] {
            // Bad lines in two chunks: the earlier one is reported.
            let input: String = (1..=20_000)
                .map(|n| {
                    if n == 10_001 || n == 15_000 {
                        bad
                    } else {
                        good
                    }
                })
                .map(|l| format!("{l}\n"))
                .collect();
            let error = read_ndjson(&wanted, &input).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
            let error = read_ndjson_values(&wanted, &input).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    /// Write a Parquet file of one row group: `fields` are its columns, and `write` fills
    /// the column of each index.
    fn write_parquet(
        path: &std::path::Path,
        fields: &str,
        write: impl Fn(usize, &mut parquet::file::writer::SerializedColumnWriter<'_>),
    ) {
        let schema = format!("message points {{ {fields} }}");
        let schema = parquet::schema::parser::parse_message_type(&schema).unwrap();
        let file = File::create(path).unwrap();
        let mut writer = parquet::file::writer::SerializedFileWriter::new(
            file,
            schema.into(),
            Default::default(),
        )
        .unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut index = 0;
        while let Some(mut column) = group.next_column().unwrap() {
            write(index, &mut column);
            column.close().unwrap();
            index += 1;
        }
        group.close().unwrap();
        writer.close().unwrap();
    }

    fn wanted_column(source: &str, name: &'static str, target: Target) -> Wanted {
        Wanted {
            source: source.into(),
            name,
            target,
        }
    }

    /// The column `wanted` of the one batch of the Parquet file at `path`.
    fn read_parquet_column(path: &std::path::Path, wanted: Wanted) -> Result<ColumnArray> {
        let mut points = ParquetPoints::open(path.to_str().unwrap(), vec![wanted])?;
        let batch = points.next_batch()?.unwrap();
        assert!(points.next_batch()?.is_none());
        Ok(batch.columns[0].clone())
    }

    #[test]
    fn parquet_times_of_every_type_become_milliseconds() {
        use parquet::data_type::{DoubleType, FloatType, Int32Type, Int64Type};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("times.parquet");
        let fields = "REQUIRED INT32 days (DATE); REQUIRED INT32 s32; REQUIRED INT64 s64; \
                      REQUIRED FLOAT f32; OPTIONAL DOUBLE f64; \
                      REQUIRED INT64 ms (TIMESTAMP_MILLIS); \
                      REQUIRED INT64 us (TIMESTAMP_MICROS); \
                      REQUIRED INT64 ns (TIMESTAMP(NANOS,true));";
        write_parquet(&path, fields, |index, column| {
            let longs = |column: &mut parquet::file::writer::SerializedColumnWriter<'_>,
                         v: &[i64]| {
                let column = column.typed::<Int64Type>();
                column.write_batch(v, None, None).unwrap();
            };
            match index {
                0 | 1 => {
                    let column = column.typed::<Int32Type>();
                    column.write_batch(&[2, -1, 0, 3], None, None).unwrap();
                }
                2 => longs(column, &[2, -1, i64::MAX, 1_700_000_000]),
                3 => {
                    let column = column.typed::<FloatType>();
                    let values = [1.5, -0.25, f32::INFINITY, f32::NAN];
                    column.write_batch(&values, None, None).unwrap();
                }
                4 => {
                    let column = column.typed::<DoubleType>();
                    // The second row is null, and the third too large for a time.
                    let values = [1.0625, 1e13, -1.0001];
                    column
                        .write_batch(&values, Some(&[1, 0, 1, 1]), None)
                        .unwrap();
                }
                5 => longs(column, &[1500, -1, 0, 3]),
                6 => longs(column, &[1_500_999, -1, 0, 3_000]),
                _ => longs(column, &[1_500_999_999, -1, 0, 3_000_000]),
            }
        });
        const DAY: i64 = 86_400_000;
        for (source, expected) in [
            ("days", [Some(2 * DAY), Some(-DAY), Some(0), Some(3 * DAY)]),
            ("s32", [Some(2000), Some(-1000), Some(0), Some(3000)]),
            (
                "s64",
                [Some(2000), Some(-1000), None, Some(1_700_000_000_000)],
            ),
            ("f32", [Some(1500), Some(-250), None, None]),
            ("f64", [Some(1062), None, None, Some(-1001)]),
            ("ms", [Some(1500), Some(-1), Some(0), Some(3)]),
            ("us", [Some(1500), Some(-1), Some(0), Some(3)]),
            ("ns", [Some(1500), Some(-1), Some(0), Some(3)]),
        ] {
            let wanted = wanted_column(source, TIME_COLUMN, Target::Time);
            let ColumnArray::Int64 { values, validity } =
                read_parquet_column(&path, wanted).unwrap()
            else {
                panic!("{source}: times are Int64");
            };
            let got: Vec<Option<i64>> = (0..values.len())
                .map(|i| validity.as_ref().is_none_or(|v| v[i]).then(|| values[i]))
                .collect();
            assert_eq!(got, expected, "{source}");
        }
    }

    #[test]
    fn parquet_columns_that_cannot_be_read_are_refused() {
        use parquet::data_type::{ByteArray, ByteArrayType, Int32Type, Int96, Int96Type};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("odd.parquet");
        let fields = "REQUIRED INT96 legacy; REQUIRED BINARY text (UTF8); \
                      REQUIRED INT32 price (DECIMAL(9,2)); \
                      REQUIRED INT32 day (DATE); REQUIRED INT32 whole; \
                      OPTIONAL group at { REQUIRED INT32 x; OPTIONAL INT32 y; } \
                      REPEATED INT32 many;";
        write_parquet(&path, fields, |index, column| match index {
            0 => {
                let column = column.typed::<Int96Type>();
                column.write_batch(&[Int96::new()], None, None).unwrap();
            }
            1 => {
                let column = column.typed::<ByteArrayType>();
                let text = [ByteArray::from("7")];
                column.write_batch(&text, None, None).unwrap();
            }
            2..=4 => {
                let column = column.typed::<Int32Type>();
                column.write_batch(&[1], None, None).unwrap();
            }
            5 => {
                let column = column.typed::<Int32Type>();
                column.write_batch(&[1], Some(&[1]), None).unwrap();
            }
            6 => {
                let column = column.typed::<Int32Type>();
                column.write_batch(&[1], Some(&[2]), None).unwrap();
            }
            _ => {
                let column = column.typed::<Int32Type>();
                column.write_batch(&[1], Some(&[1]), Some(&[0])).unwrap();
            }
        });
        for (source, target, message) in [
            ("legacy", Target::Float, "must be numeric"),
            ("legacy", Target::Key, "must be numeric"),
            ("text", Target::Float, "must be numeric"),
            ("text", Target::Time, "must be numeric"),
            ("price", Target::Float, "is DECIMAL"),
            ("price", Target::Time, "is DECIMAL"),
            ("day", Target::Float, "only --time may be one"),
            ("day", Target::Class, "only --time may be one"),
            ("whole", Target::Wkb, "must be binary WKB"),
            ("at.y", Target::Float, "is nested"),
            ("many", Target::Float, "is nested"),
            ("none", Target::Float, "no column 'none'"),
        ] {
            let wanted = wanted_column(source, VALUE_COLUMN, target);
            let error = read_parquet_column(&path, wanted).unwrap_err().to_string();
            assert!(error.contains(message), "{source} {target:?}: {error}");
        }
        // A text column is a track's name, held as JSON.
        let name = wanted_column("text", "track", Target::Key);
        let ColumnArray::Utf8 { values, .. } = read_parquet_column(&path, name).unwrap() else {
            panic!("names are text");
        };
        assert_eq!(values, ["\"7\""]);
    }

    #[test]
    fn a_large_parquet_row_group_is_cut_into_batches() {
        use parquet::data_type::{DoubleType, Int64Type};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.parquet");
        for rows in [BATCH_ROWS, BATCH_ROWS + 1, 2 * BATCH_ROWS + 1234] {
            // Every seventh value is null.
            let known = |i: &usize| !i.is_multiple_of(7);
            write_parquet(
                &path,
                "OPTIONAL DOUBLE v; REQUIRED INT64 t;",
                |index, column| {
                    if index == 0 {
                        let levels: Vec<i16> = (0..rows).map(|i| known(&i).into()).collect();
                        let values: Vec<f64> = (0..rows).filter(known).map(|i| i as f64).collect();
                        let column = column.typed::<DoubleType>();
                        column.write_batch(&values, Some(&levels), None).unwrap();
                    } else {
                        let values: Vec<i64> = (0..rows as i64).collect();
                        let column = column.typed::<Int64Type>();
                        column.write_batch(&values, None, None).unwrap();
                    }
                },
            );
            let wanted = vec![
                wanted_column("v", VALUE_COLUMN, Target::Float),
                wanted_column("t", TIME_COLUMN, Target::Time),
            ];
            let mut points = ParquetPoints::open(path.to_str().unwrap(), wanted).unwrap();
            let mut next = 0;
            while let Some(batch) = points.next_batch().unwrap() {
                assert_eq!(batch.num_rows, BATCH_ROWS.min(rows - next));
                let [ColumnArray::Float64 { values, validity }, ColumnArray::Int64 { values: times, .. }] =
                    &batch.columns[..]
                else {
                    panic!("one float and one time column");
                };
                let validity = validity.as_ref().unwrap();
                for i in 0..batch.num_rows {
                    let row = next + i;
                    assert_eq!(times[i], row as i64 * 1000);
                    assert_eq!(validity[i], known(&row));
                    assert!(!validity[i] || values[i] == row as f64);
                }
                next += batch.num_rows;
            }
            assert_eq!(next, rows);
        }
    }
}
