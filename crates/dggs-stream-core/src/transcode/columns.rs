//! The Parquet columns a transcode reads, and how their values become tile properties.

use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::column::reader::{ColumnReader, ColumnReaderImpl};
use parquet::data_type::{Int96, Int96Type};
use parquet::file::reader::RowGroupReader;
use parquet::record::Field;
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use std::borrow::Cow;
use std::sync::Arc;

use crate::encoding::parse_hex_u64;
use crate::pmtiles::mvt::MvtValue;
use crate::swath::civil_from_days;

/// Binary columns of these names hold the cell's own geometry, which every tile draws
/// from the cell id. Leaving them out loses nothing, so they are not reported.
const CELL_GEOMETRY_COLUMNS: [&str; 3] = ["wkb", "geometry", "geom"];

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

/// A cell id written as hexadecimal text, with or without a `0x` prefix.
pub(super) fn parse_cell_text(text: &str) -> Option<u64> {
    let text = text.trim();
    let digits = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .unwrap_or(text);
    parse_hex_u64(digits)
}

/// Whether a column can hold cell ids: a plain integer or text column at the top level.
pub(super) fn holds_cell_ids(field: &Type) -> bool {
    if !field.is_primitive() {
        return false;
    }
    let info = field.get_basic_info();
    match field.get_physical_type() {
        PhysicalType::INT32 | PhysicalType::INT64 => {
            matches!(
                info.converted_type(),
                ConvertedType::NONE
                    | ConvertedType::INT_8
                    | ConvertedType::INT_16
                    | ConvertedType::INT_32
                    | ConvertedType::INT_64
                    | ConvertedType::UINT_8
                    | ConvertedType::UINT_16
                    | ConvertedType::UINT_32
                    | ConvertedType::UINT_64
            ) && !matches!(
                info.logical_type_ref(),
                Some(LogicalType::Timestamp(_) | LogicalType::Time(_))
            )
        }
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            matches!(
                info.converted_type(),
                ConvertedType::NONE | ConvertedType::UTF8 | ConvertedType::ENUM
            ) && info.logical_type_ref() != Some(&LogicalType::Float16)
        }
        _ => false,
    }
}

/// Errors unless `field` is a type that can hold cell ids.
pub(super) fn check_cell_column(field: &Type) -> Result<(), std::io::Error> {
    if holds_cell_ids(field) {
        return Ok(());
    }
    let name = field.name();
    let kind = if field.is_group() {
        "a nested type".to_string()
    } else {
        match field.get_basic_info().converted_type() {
            ConvertedType::NONE => field.get_physical_type().to_string(),
            converted => converted.to_string(),
        }
    };
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!(
            "Cell column '{name}' is {kind}; cell ids must be integers or hexadecimal text \
             (cast it when writing the file, e.g. CAST({name} AS UBIGINT))"
        ),
    ))
}

/// The cell id in a row's cell field; `None` for a null or unreadable value.
pub(super) fn cell_id(field: &Field) -> Option<u64> {
    match field {
        Field::ULong(u) => Some(*u),
        Field::Long(i) => Some(*i as u64),
        Field::UInt(u) => Some(u64::from(*u)),
        Field::Int(i) => Some(*i as u64),
        Field::UShort(u) => Some(u64::from(*u)),
        Field::Short(i) => Some(*i as u64),
        Field::UByte(u) => Some(u64::from(*u)),
        Field::Byte(i) => Some(*i as u64),
        Field::Str(s) => parse_cell_text(s),
        Field::Bytes(b) => std::str::from_utf8(b.data()).ok().and_then(parse_cell_text),
        _ => None,
    }
}

/// What a property column holds, beyond what its row values say themselves.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Plain,
    /// `utc`: the instants are UTC, not local times without a zone.
    Timestamp {
        utc: bool,
    },
    /// `INT96` timestamps, which the row reader cuts to milliseconds. An [`Int96Column`]
    /// reads them instead.
    Int96,
    /// Nanosecond times reach the row reader as bare integers.
    TimestampNanos {
        utc: bool,
    },
    TimeNanos,
}

/// One tile property read from a Parquet column.
pub(super) struct PropertyColumn {
    pub(super) name: Cow<'static, str>,
    /// The type `vector_layers` lists for it.
    pub(super) field_type: &'static str,
    kind: Kind,
}

impl PropertyColumn {
    /// The type of a top-level column in the tiles; `None` when tiles cannot hold it.
    fn new(field: &Type, column_names: &[&str]) -> Option<Self> {
        if !field.is_primitive() {
            return None;
        }
        let info = field.get_basic_info();
        if info.has_repetition() && info.repetition() == parquet::basic::Repetition::REPEATED {
            return None;
        }
        let logical = info.logical_type_ref();
        let converted = info.converted_type();
        let mut kind = Kind::Plain;
        let field_type = match field.get_physical_type() {
            PhysicalType::BOOLEAN => "Boolean",
            PhysicalType::FLOAT | PhysicalType::DOUBLE => "Number",
            PhysicalType::INT96 => {
                kind = Kind::Int96;
                "String"
            }
            PhysicalType::INT32 | PhysicalType::INT64 => match (logical, converted) {
                (Some(LogicalType::Timestamp(t)), _) => {
                    let utc = t.is_adjusted_to_u_t_c;
                    kind = match t.unit {
                        TimeUnit::NANOS => Kind::TimestampNanos { utc },
                        _ => Kind::Timestamp { utc },
                    };
                    "String"
                }
                (Some(LogicalType::Time(t)), _) => {
                    if t.unit == TimeUnit::NANOS {
                        kind = Kind::TimeNanos;
                    }
                    "String"
                }
                (_, ConvertedType::TIMESTAMP_MILLIS | ConvertedType::TIMESTAMP_MICROS) => {
                    kind = Kind::Timestamp { utc: true };
                    "String"
                }
                (
                    _,
                    ConvertedType::DATE | ConvertedType::TIME_MILLIS | ConvertedType::TIME_MICROS,
                ) => "String",
                _ => "Number",
            },
            PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => match converted {
                ConvertedType::DECIMAL => "Number",
                ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON => "String",
                _ if logical == Some(&LogicalType::Float16) => "Number",
                // Raw bytes: a tile property has no binary type.
                _ => return None,
            },
        };
        Some(Self {
            name: Cow::Owned(tile_property_name(field.name(), column_names).to_string()),
            field_type,
            kind,
        })
    }

    /// The tile value of a row's field; `None` for null.
    pub(super) fn value(&self, field: &Field) -> Option<MvtValue> {
        if self.kind == Kind::Int96 {
            return None;
        }
        Some(match field {
            Field::Double(d) => MvtValue::Double(*d),
            Field::Float(f) => MvtValue::Float(*f),
            Field::Float16(f) => MvtValue::Float(f.to_f32()),
            Field::Long(i) => match self.kind {
                Kind::TimestampNanos { utc } => {
                    MvtValue::String(timestamp_text(*i, 1_000_000_000, utc))
                }
                Kind::TimeNanos => MvtValue::String(time_text(*i, 1_000_000_000)),
                _ => MvtValue::Int(*i),
            },
            Field::ULong(u) => MvtValue::UInt(*u),
            Field::Int(i) => MvtValue::Int(i64::from(*i)),
            Field::UInt(u) => MvtValue::UInt(u64::from(*u)),
            Field::Short(s) => MvtValue::Int(i64::from(*s)),
            Field::UShort(u) => MvtValue::UInt(u64::from(*u)),
            Field::Byte(b) => MvtValue::Int(i64::from(*b)),
            Field::UByte(u) => MvtValue::UInt(u64::from(*u)),
            Field::Str(s) => MvtValue::String(s.clone()),
            Field::Bool(b) => MvtValue::Bool(*b),
            // The nearest double, which is what a tile reader makes of any number.
            Field::Decimal(_) => MvtValue::Double(field.to_string().parse().ok()?),
            Field::Date(days) => MvtValue::String(date_text(i64::from(*days))),
            Field::TimeMillis(t) => MvtValue::String(time_text(i64::from(*t), 1_000)),
            Field::TimeMicros(t) => MvtValue::String(time_text(*t, 1_000_000)),
            Field::TimestampMillis(t) => MvtValue::String(timestamp_text(*t, 1_000, self.is_utc())),
            Field::TimestampMicros(t) => {
                MvtValue::String(timestamp_text(*t, 1_000_000, self.is_utc()))
            }
            _ => return None,
        })
    }

    fn is_utc(&self) -> bool {
        self.kind == Kind::Timestamp { utc: true }
    }
}

/// `YYYY-MM-DD` of a day count since 1970-01-01.
fn date_text(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// `HH:MM:SS[.fraction]` of a time of day in `per_second` units.
fn time_text(value: i64, per_second: i64) -> String {
    let seconds = value.div_euclid(per_second);
    let fraction = value.rem_euclid(per_second);
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction > 0 {
        let width = per_second.ilog10() as usize;
        let digits = format!("{fraction:0width$}");
        text.push('.');
        text.push_str(digits.trim_end_matches('0'));
    }
    text
}

/// ISO 8601 text of a timestamp in `per_second` units; `Z` marks UTC instants.
fn timestamp_text(value: i64, per_second: i64, utc: bool) -> String {
    let per_day = per_second * 86_400;
    format!(
        "{}T{}{}",
        date_text(value.div_euclid(per_day)),
        time_text(value.rem_euclid(per_day), per_second),
        if utc { "Z" } else { "" }
    )
}

/// The columns read from the file: the cell column, then one per tile property.
pub(super) struct TranscodeColumns {
    /// Name and leaf index of the `INT96` properties.
    int96: Vec<(Cow<'static, str>, usize)>,
    pub(super) properties: Vec<PropertyColumn>,
    /// Columns no tile property can hold: nested ones and raw bytes.
    pub(super) omitted: Vec<String>,
    /// The cell column first, then `properties` in order. Rows read with it have their
    /// fields in this order, whatever else the file contains.
    pub(super) projection: Type,
}

impl TranscodeColumns {
    /// `cell_field` is the position of the cell column among the top-level columns.
    pub(super) fn new(
        schema: &SchemaDescriptor,
        cell_field: usize,
    ) -> parquet::errors::Result<Self> {
        let root = schema.root_schema();
        let fields = root.get_fields();
        let names: Vec<&str> = fields.iter().map(|f| f.name()).collect();
        let mut kept: Vec<TypePtr> = vec![Arc::clone(&fields[cell_field])];
        let mut properties = Vec::new();
        let mut omitted = Vec::new();
        let mut int96 = Vec::new();
        for (i, field) in fields.iter().enumerate() {
            if i == cell_field {
                continue;
            }
            if let Some(property) = PropertyColumn::new(field, &names) {
                if property.kind == Kind::Int96 {
                    let leaf = (0..schema.num_columns())
                        .find(|&leaf| schema.get_column_root_idx(leaf) == i);
                    int96.extend(leaf.map(|leaf| (property.name.clone(), leaf)));
                }
                properties.push(property);
                kept.push(Arc::clone(field));
            } else if field.is_group()
                || !CELL_GEOMETRY_COLUMNS
                    .iter()
                    .any(|g| field.name().eq_ignore_ascii_case(g))
            {
                omitted.push(field.name().to_string());
            }
        }
        let projection = Type::group_type_builder(root.name())
            .with_fields(kept)
            .build()?;
        Ok(Self {
            int96,
            properties,
            omitted,
            projection,
        })
    }

    /// Readers of the `INT96` properties of a row group, to advance once per row.
    pub(super) fn int96_readers(
        &self,
        rg: &dyn RowGroupReader,
    ) -> parquet::errors::Result<Vec<Int96Column>> {
        let mut readers = Vec::with_capacity(self.int96.len());
        for (name, leaf) in &self.int96 {
            if let ColumnReader::Int96ColumnReader(reader) = rg.get_column_reader(*leaf)? {
                readers.push(Int96Column {
                    name: name.clone(),
                    nullable: rg.metadata().schema_descr().column(*leaf).max_def_level() > 0,
                    reader,
                    levels: Vec::new(),
                    values: Vec::new(),
                    row: 0,
                    value: 0,
                    current: None,
                });
            }
        }
        Ok(readers)
    }
}

/// An `INT96` timestamp column read beside the rows, with its nanoseconds.
pub(super) struct Int96Column {
    pub(super) name: Cow<'static, str>,
    nullable: bool,
    reader: ColumnReaderImpl<Int96Type>,
    /// The definition level of each buffered row, when the column is nullable.
    levels: Vec<i16>,
    /// The buffered values that are not null.
    values: Vec<Int96>,
    row: usize,
    value: usize,
    current: Option<Int96>,
}

impl Int96Column {
    /// Move to the next row.
    pub(super) fn advance(&mut self) -> parquet::errors::Result<()> {
        let buffered = if self.nullable {
            self.levels.len()
        } else {
            self.values.len()
        };
        if self.row == buffered {
            self.levels.clear();
            self.values.clear();
            (self.row, self.value) = (0, 0);
            let levels = self.nullable.then_some(&mut self.levels);
            let (rows, _, _) = self
                .reader
                .read_records(8192, levels, None, &mut self.values)?;
            if rows == 0 {
                return Err(parquet::errors::ParquetError::EOF(format!(
                    "column '{}' has fewer values than rows",
                    self.name
                )));
            }
        }
        let present = !self.nullable || self.levels[self.row] > 0;
        self.row += 1;
        self.current = present.then(|| self.values[self.value]);
        self.value += usize::from(present);
        Ok(())
    }

    /// The current row's timestamp. `INT96` does not say whether it is UTC.
    pub(super) fn text(&self) -> Option<String> {
        self.current.as_ref().map(int96_text)
    }
}

/// ISO 8601 text of an `INT96` timestamp: nanoseconds of the day, then the Julian day.
fn int96_text(value: &Int96) -> String {
    const JULIAN_DAY_OF_EPOCH: i64 = 2_440_588;
    let words = value.data();
    let nanos = (u64::from(words[1]) << 32 | u64::from(words[0])) as i64;
    let days = i64::from(words[2] as i32) - JULIAN_DAY_OF_EPOCH;
    format!("{}T{}", date_text(days), time_text(nanos, 1_000_000_000))
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn times_are_iso_8601_text() {
        assert_eq!(date_text(0), "1970-01-01");
        assert_eq!(date_text(-1), "1969-12-31");
        assert_eq!(
            timestamp_text(1_577_934_245_006, 1_000, true),
            "2020-01-02T03:04:05.006Z"
        );
        assert_eq!(
            timestamp_text(-1, 1_000_000, false),
            "1969-12-31T23:59:59.999999"
        );
        assert_eq!(
            timestamp_text(0, 1_000_000_000, true),
            "1970-01-01T00:00:00Z"
        );
        assert_eq!(time_text(45_296_500, 1_000), "12:34:56.5");
        // The full range formats without overflowing.
        timestamp_text(i64::MAX, 1_000, true);
        timestamp_text(i64::MIN, 1_000, true);
    }

    #[test]
    fn cell_text_takes_an_optional_0x_prefix() {
        let cell = Some(0x8828_3082_81ff_ffff);
        for text in ["88283082 81ffffff", "0x", "", "0xzz"] {
            assert_eq!(parse_cell_text(text), None, "{text:?}");
        }
        for text in [
            "8828308281ffffff",
            "0x8828308281ffffff",
            " 0X8828308281FFFFFF ",
        ] {
            assert_eq!(parse_cell_text(text), cell, "{text:?}");
        }
    }
}
