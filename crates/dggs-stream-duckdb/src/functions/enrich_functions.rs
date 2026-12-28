//! Tagging points with the statistics of the cells they fall in: aggregates that combine a
//! statistic over a point's shares, as [`dggs_stream_core::enrich`] does.
//!
//! Join the shares of `point_shares` with a table of cells (a raster scan, say) and group
//! by point:
//!
//! - `cell_mean(value, fraction)`: the mean of a number, weighted by fraction;
//! - `cell_mode(value, fraction)`: the value (BIGINT, VARCHAR or BOOLEAN) with the largest
//!   total fraction, the smaller of equals;
//! - `cell_histogram(histogram, fraction)`: the mixed histogram, as shares in the layout of
//!   the cells' JSON;
//! - `cell_majority(histogram, fraction)`: `STRUCT(majority_class, majority_fraction)` of
//!   the mix of class histograms.
//!
//! ```sql
//! SELECT p.id, cell_mean(c.mean, s.fraction) AS elevation, sum(s.fraction) AS coverage
//! FROM points p, UNNEST(point_shares(lon, lat, 9, accuracy)) AS t(s)
//! JOIN cells c ON c.h3_index = s.cell
//! GROUP BY p.id;
//! ```
//!
//! NULL values and fractions that are not positive add nothing. A point with a value in one
//! cell only takes that value as it is, so plain points match a join on the cell id.

use crate::error::{DggsStreamError, Result};
use crate::ffi::duckdb_c::*;
use crate::functions::partition_functions::put;
use crate::functions::row_aggregate::{put_text, register, Column, Overload, ResultType, RowState};
use dggs_stream_core::enrich::{Histogram, HistogramMix, MeanMix, ModeMix};

/// The fraction in column 1, or `None` for a row that adds nothing.
///
/// # Safety
/// As for [`RowState::read`].
unsafe fn share(columns: &[Column], row: usize) -> Option<f64> {
    // SAFETY: caller contract: column 1 is a DOUBLE.
    unsafe {
        let valid = columns.iter().all(|c| c.valid(row));
        valid
            .then(|| columns[1].get::<f64>(row))
            .filter(|f| f.is_finite() && *f > 0.0)
    }
}

impl RowState for MeanMix {
    unsafe fn read(columns: &[Column], row: usize) -> Result<Option<Self>> {
        // SAFETY: caller contract: the value is a DOUBLE.
        unsafe {
            Ok(share(columns, row).map(|fraction| {
                let mut mix = Self::default();
                mix.add(columns[0].get(row), fraction);
                mix
            }))
        }
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        MeanMix::merge(self, &other);
        Ok(())
    }

    unsafe fn write(&self, result: duckdb_vector, row: idx_t) -> Result<()> {
        // SAFETY: caller contract: the result is a DOUBLE.
        unsafe {
            match self.finish() {
                Some(mean) => put(result, row as usize, mean),
                None => duckdb_vector_set_row_invalid(result, row),
            }
        }
        Ok(())
    }
}

/// A category `cell_mode` takes.
trait Mode: Ord + Clone {
    const TYPE: duckdb_type;
    /// # Safety
    /// `row` must be a valid row of a column of [`Mode::TYPE`].
    unsafe fn get(column: &Column, row: usize) -> Self;
    /// # Safety
    /// `result` must be a live vector of [`Mode::TYPE`] with capacity above `row`.
    unsafe fn put(&self, result: duckdb_vector, row: idx_t);
}

impl Mode for i64 {
    const TYPE: duckdb_type = DuckDBType::BigInt;

    unsafe fn get(column: &Column, row: usize) -> Self {
        // SAFETY: caller contract.
        unsafe { column.get(row) }
    }

    unsafe fn put(&self, result: duckdb_vector, row: idx_t) {
        // SAFETY: caller contract.
        unsafe { put(result, row as usize, *self) }
    }
}

impl Mode for bool {
    const TYPE: duckdb_type = DuckDBType::Boolean;

    unsafe fn get(column: &Column, row: usize) -> Self {
        // SAFETY: caller contract; read as a byte, which holds any bit pattern.
        unsafe { column.get::<u8>(row) != 0 }
    }

    unsafe fn put(&self, result: duckdb_vector, row: idx_t) {
        // SAFETY: caller contract.
        unsafe { put(result, row as usize, *self) }
    }
}

impl Mode for String {
    const TYPE: duckdb_type = DuckDBType::Varchar;

    unsafe fn get(column: &Column, row: usize) -> Self {
        // SAFETY: caller contract.
        unsafe { column.str(row).to_owned() }
    }

    unsafe fn put(&self, result: duckdb_vector, row: idx_t) {
        // SAFETY: caller contract.
        unsafe { put_text(result, row, self) }
    }
}

impl<K: Mode> RowState for ModeMix<K> {
    unsafe fn read(columns: &[Column], row: usize) -> Result<Option<Self>> {
        // SAFETY: caller contract: the value is a `K::TYPE`.
        unsafe {
            Ok(share(columns, row).map(|fraction| {
                let mut mix = Self::default();
                mix.add(K::get(&columns[0], row), fraction);
                mix
            }))
        }
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        ModeMix::merge(self, &other);
        Ok(())
    }

    unsafe fn write(&self, result: duckdb_vector, row: idx_t) -> Result<()> {
        // SAFETY: caller contract: the result is a `K::TYPE`.
        unsafe {
            match self.finish() {
                Some(value) => value.put(result, row),
                None => duckdb_vector_set_row_invalid(result, row),
            }
        }
        Ok(())
    }
}

/// The histograms of a group. `MAJORITY`: return the largest class, not the histogram.
#[derive(Clone)]
struct HistogramState<const MAJORITY: bool> {
    mix: HistogramMix,
    /// The text of a lone histogram that is shares already, to return as it is.
    lone: Option<String>,
}

impl<const MAJORITY: bool> RowState for HistogramState<MAJORITY> {
    const STRUCT_FIELDS: usize = if MAJORITY { MAJORITY_FIELDS.len() } else { 0 };

    unsafe fn read(columns: &[Column], row: usize) -> Result<Option<Self>> {
        // SAFETY: caller contract: the value is a VARCHAR.
        unsafe {
            let Some(fraction) = share(columns, row) else {
                return Ok(None);
            };
            let text = columns[0].str(row);
            let histogram = Histogram::parse(text)?;
            if histogram.shares.is_empty() {
                return Ok(None);
            }
            let mut mix = HistogramMix::default();
            mix.add(&histogram, fraction)?;
            Ok(Some(Self {
                mix,
                lone: (!MAJORITY && histogram.normalized).then(|| text.to_owned()),
            }))
        }
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        self.lone = None;
        self.mix.merge(&other.mix)
    }

    unsafe fn write(&self, result: duckdb_vector, row: idx_t) -> Result<()> {
        // SAFETY: caller contract: the result is a VARCHAR, or the `MAJORITY_FIELDS`
        // struct.
        unsafe {
            if !MAJORITY {
                let mixed = self.lone.clone().or_else(|| self.mix.to_text());
                match mixed {
                    Some(text) => put_text(result, row, &text),
                    None => duckdb_vector_set_row_invalid(result, row),
                }
                return Ok(());
            }
            let (class, fraction) = self.mix.majority().ok_or_else(|| {
                DggsStreamError::InvalidParameter(
                    "cell_majority: a binned histogram has no majority class".into(),
                )
            })?;
            let code: i64 = class.trim().parse().map_err(|_| {
                DggsStreamError::InvalidParameter(format!(
                    "cell_majority: histogram class '{class}' is not an integer"
                ))
            })?;
            put(
                duckdb_struct_vector_get_child(result, 0),
                row as usize,
                code,
            );
            put(
                duckdb_struct_vector_get_child(result, 1),
                row as usize,
                fraction,
            );
            Ok(())
        }
    }
}

const MAJORITY_FIELDS: &[(&str, duckdb_type)] = &[
    ("majority_class", DuckDBType::BigInt),
    ("majority_fraction", DuckDBType::Double),
];

/// Register `cell_mean`, `cell_mode`, `cell_histogram` and `cell_majority`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_enrich_functions(con: duckdb_connection) -> std::result::Result<(), String> {
    use DuckDBType::{Double, Varchar};
    fn overload<S: RowState>(value: duckdb_type, result: &ResultType<'_>) -> Overload {
        Overload::new::<S>(&[value, Double], result)
    }
    fn mode<K: Mode>() -> Overload {
        overload::<ModeMix<K>>(K::TYPE, &ResultType::Scalar(K::TYPE))
    }
    // SAFETY: forwards the caller's live connection.
    unsafe {
        let mean = overload::<MeanMix>(Double, &ResultType::Scalar(Double));
        register(con, "cell_mean", &[mean])?;
        register(
            con,
            "cell_mode",
            &[mode::<i64>(), mode::<bool>(), mode::<String>()],
        )?;
        let histogram = overload::<HistogramState<false>>(Varchar, &ResultType::Scalar(Varchar));
        register(con, "cell_histogram", &[histogram])?;
        let majority =
            overload::<HistogramState<true>>(Varchar, &ResultType::Struct(MAJORITY_FIELDS));
        register(con, "cell_majority", &[majority])
    }
}
