//! Point functions in SQL: `point_shares` and the point aggregates.
//!
//! The SQL-native form of `points_to_cells`. `point_shares(lon, lat, resolution [,
//! accuracy [, grid [, model, samples]]])` gives the cells a point falls in, with the
//! fraction of the point in each: one entry for a point at its coordinate, several for a
//! point spread over its accuracy radius. A query unnests them and groups by cell (and by
//! `time_bucket(...)` for windows), aggregating with
//!
//! - `point_stats(value [, weight])`: the continuous statistics of a cell, as the columns
//!   of `h3_merge_partials`;
//! - `point_class_stats(class [, weight])`: the categorical statistics, as the columns of
//!   `h3_merge_categorical_partials`;
//! - `point_partial(value [, weight])` and `point_class_partial(class [, weight])`: the
//!   mergeable partial state (BLOB) of a cell, which `h3_merge_partials` and
//!   `h3_merge_categorical_partials` merge across groups, windows or runs.
//!
//! ```sql
//! SELECT s.cell, time_bucket(INTERVAL 5 MINUTE, ts) AS window_start,
//!        point_stats(speed, s.fraction) AS stats
//! FROM pings, UNNEST(point_shares(lon, lat, 9, accuracy)) AS t(s)
//! GROUP BY ALL;
//! ```
//!
//! A row with a null, non-finite or (for a weight) non-positive value or weight adds
//! nothing, as in `points_to_cells`; a group with nothing added is NULL.

use std::collections::BTreeMap;
use std::ffi::{c_char, CString};

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::multi_horizon::{encode_partial_state, PartialState};
use crate::ffi::duckdb_c::*;
use crate::ffi::{ffi_scalar_guard, to_c_string};
use crate::functions::partition_functions::{
    agg_guard, state_combine, state_destroy, state_finalize, state_init, state_size, MergeState,
    Merged, Slot,
};
use crate::grid::GridKind;
use crate::points::{
    point_shares, AccuracyModel, AccuracySpread, PointsConfig, MAX_ACCURACY_SAMPLES,
};

// -----------------------------------------------------------------------------------------
// point_shares
// -----------------------------------------------------------------------------------------

/// What one call needs per row besides the coordinate: resolution, grid, model and
/// samples. Rows sharing it are indexed together.
type ShareKey = (u8, u8, u8, u16);

fn model_index(model: AccuracyModel) -> u8 {
    match model {
        AccuracyModel::Disk => 0,
        AccuracyModel::Gaussian => 1,
    }
}

fn model_from_index(index: u8) -> AccuracyModel {
    if index == 0 {
        AccuracyModel::Disk
    } else {
        AccuracyModel::Gaussian
    }
}

/// A flat input column's data and validity.
struct Column {
    data: *const std::ffi::c_void,
    validity: *mut u64,
}

impl Column {
    /// # Safety
    /// `input` must be a live, flat data chunk with a column `k`.
    unsafe fn of(input: duckdb_data_chunk, k: usize) -> Self {
        // SAFETY: caller contract.
        unsafe {
            let v = duckdb_data_chunk_get_vector(input, k as idx_t);
            Self {
                data: duckdb_vector_get_data(v),
                validity: duckdb_vector_get_validity(v),
            }
        }
    }

    /// # Safety
    /// `row` must be below the chunk's size.
    unsafe fn valid(&self, row: usize) -> bool {
        // SAFETY: caller contract; a null validity mask means every row is valid.
        unsafe { duckdb_validity_is_valid(self.validity, row as idx_t) }
    }

    /// # Safety
    /// The column must hold `T`s and `row` be below the chunk's size.
    unsafe fn get<T: Copy>(&self, row: usize) -> T {
        // SAFETY: caller contract.
        unsafe { *(self.data as *const T).add(row) }
    }

    /// # Safety
    /// The column must be VARCHAR and `row` below the chunk's size; the string borrows
    /// the chunk.
    unsafe fn str<'a>(&self, row: usize) -> &'a str {
        // SAFETY: caller contract.
        unsafe { (*(self.data as *const duckdb_string_t).add(row)).as_str() }
    }
}

/// Fill `output`, a `STRUCT(cell UBIGINT, fraction DOUBLE)[]` vector, with the shares of
/// each row of `input`: `(lon DOUBLE, lat DOUBLE, resolution BIGINT [, accuracy DOUBLE
/// [, grid VARCHAR [, model VARCHAR, samples BIGINT]]])`.
///
/// # Safety
/// `input` and `output` must be the handles DuckDB passes to a scalar callback registered
/// with one of those signatures.
unsafe fn point_shares_kernel(
    input: duckdb_data_chunk,
    output: duckdb_vector,
) -> Result<(), String> {
    // SAFETY: the chunk's columns are typed as the registered signature says and hold
    // `count` rows; `output` is a list of structs whose child buffers are fetched after
    // the one reserve that sizes them, and every write stays below the reserved total.
    unsafe {
        let count = duckdb_data_chunk_get_size(input) as usize;
        let columns = duckdb_data_chunk_get_column_count(input) as usize;
        let col = |k: usize| (k < columns).then(|| Column::of(input, k));
        let (lon, lat, res) = (
            Column::of(input, 0),
            Column::of(input, 1),
            Column::of(input, 2),
        );
        let (accuracy, grid, model, samples) = (col(3), col(4), col(5), col(6));

        let mut groups: BTreeMap<ShareKey, Vec<usize>> = BTreeMap::new();
        let mut null_rows = Vec::new();
        for row in 0..count {
            let required = [Some(&lon), Some(&lat), Some(&res), grid.as_ref()]
                .into_iter()
                .chain([model.as_ref(), samples.as_ref()]);
            if required.flatten().any(|c| !c.valid(row)) {
                null_rows.push(row);
                continue;
            }
            let grid = match &grid {
                Some(c) => {
                    let name = c.str(row);
                    GridKind::parse(name).ok_or_else(|| {
                        format!("unknown grid '{name}': expected 'h3', 'a5', 's2' or 'healpix'")
                    })?
                }
                None => GridKind::H3,
            };
            let r: i64 = res.get(row);
            let max = grid.max_resolution();
            if !(0..=i64::from(max)).contains(&r) {
                return Err(format!(
                    "resolution {r} is outside {}'s range 0..={max}",
                    grid.label()
                ));
            }
            let defaults = AccuracySpread::default();
            let model = match &model {
                Some(c) => {
                    let name = c.str(row);
                    AccuracyModel::parse(name).ok_or_else(|| {
                        format!("unknown accuracy model '{name}': expected 'disk' or 'gaussian'")
                    })?
                }
                None => defaults.model,
            };
            let samples = match &samples {
                Some(c) => {
                    let n: i64 = c.get(row);
                    if !(1..=i64::from(MAX_ACCURACY_SAMPLES)).contains(&n) {
                        return Err(format!(
                            "samples must be 1..={MAX_ACCURACY_SAMPLES}, got {n}"
                        ));
                    }
                    n as u16
                }
                None => defaults.samples,
            };
            let key = (r as u8, grid as u8, model_index(model), samples);
            groups.entry(key).or_default().push(row);
        }

        // (row, cell, fraction), each group's in row order.
        let mut shares: Vec<(usize, u64, f64)> = Vec::new();
        for ((r, grid, model, samples), rows) in groups {
            let mut config = PointsConfig::new(GridKind::from_index(grid), vec![r]);
            config.accuracy = AccuracySpread {
                model: model_from_index(model),
                samples,
            };
            let lons: Vec<f64> = rows.iter().map(|&i| lon.get(i)).collect();
            let lats: Vec<f64> = rows.iter().map(|&i| lat.get(i)).collect();
            let radii: Option<Vec<f64>> = accuracy.as_ref().map(|c| {
                rows.iter()
                    .map(|&i| if c.valid(i) { c.get(i) } else { f64::NAN })
                    .collect()
            });
            let found =
                point_shares(&config, &lons, &lats, radii.as_deref()).map_err(|e| e.to_string())?;
            for k in 0..found.len() {
                shares.push((
                    rows[found.point[k] as usize],
                    found.cell[k],
                    found.fraction[k],
                ));
            }
        }
        shares.sort_by_key(|s| s.0);

        let total = shares.len() as idx_t;
        if duckdb_list_vector_reserve(output, total) != DuckDBState::Success {
            return Err("point_shares: failed to reserve list storage".into());
        }
        let child = duckdb_list_vector_get_child(output);
        let cells = duckdb_vector_get_data(duckdb_struct_vector_get_child(child, 0)) as *mut u64;
        let fractions =
            duckdb_vector_get_data(duckdb_struct_vector_get_child(child, 1)) as *mut f64;
        for (k, &(_, cell, fraction)) in shares.iter().enumerate() {
            *cells.add(k) = cell;
            *fractions.add(k) = fraction;
        }
        duckdb_list_vector_set_size(output, total);

        let entries = duckdb_vector_get_data(output) as *mut duckdb_list_entry;
        let mut next = 0usize;
        for row in 0..count {
            let start = next;
            while next < shares.len() && shares[next].0 == row {
                next += 1;
            }
            *entries.add(row) = duckdb_list_entry {
                offset: start as u64,
                length: (next - start) as u64,
            };
        }
        for row in null_rows {
            duckdb_vector_set_row_invalid(output, row as idx_t);
        }
        Ok(())
    }
}

/// Scalar function `point_shares(lon, lat, resolution [, accuracy [, grid [, model,
/// samples]]]) -> STRUCT(cell UBIGINT, fraction DOUBLE)[]`.
///
/// # Safety
/// `info`, `input` and `output` must be the handles DuckDB passes to this scalar callback,
/// typed as registered.
unsafe extern "C" fn scalar_point_shares(
    info: duckdb_function_info,
    input: duckdb_data_chunk,
    output: duckdb_vector,
) {
    // SAFETY: registered only with the signatures `point_shares_kernel` reads.
    unsafe {
        ffi_scalar_guard(info, || {
            if let Err(message) = point_shares_kernel(input, output) {
                let message = to_c_string(&format!("point_shares: {message}"));
                duckdb_scalar_function_set_error(info, message.as_ptr());
            }
        });
    }
}

// -----------------------------------------------------------------------------------------
// point_stats / point_class_stats / point_partial / point_class_partial
// -----------------------------------------------------------------------------------------

/// A cell state that points are added to one at a time.
pub(super) trait PointState: MergeState + PartialState + Default {
    /// The value column's element: DOUBLE or BIGINT.
    type Value: Copy;
    const VALUE_TYPE: DuckDBType;
    fn usable(value: Self::Value) -> bool;
    fn add(&mut self, value: Self::Value, weight: f64);
}

impl PointState for ContinuousAccumulator {
    type Value = f64;
    const VALUE_TYPE: DuckDBType = DuckDBType::Double;

    fn usable(value: f64) -> bool {
        value.is_finite()
    }

    fn add(&mut self, value: f64, weight: f64) {
        self.update_weighted(value, weight);
    }
}

impl PointState for CategoricalAccumulator {
    type Value = i64;
    const VALUE_TYPE: DuckDBType = DuckDBType::BigInt;

    fn usable(_: i64) -> bool {
        true
    }

    fn add(&mut self, class: i64, weight: f64) {
        self.update_weighted(class, weight);
    }
}

/// `WEIGHTED`: the overload with a second, `weight` argument (DOUBLE).
unsafe extern "C" fn point_update<S: PointState, const WEIGHTED: bool>(
    info: duckdb_function_info,
    input: duckdb_data_chunk,
    states: *mut duckdb_aggregate_state,
) {
    // SAFETY: DuckDB passes a live, flat input chunk with a `S::VALUE_TYPE` column (and a
    // DOUBLE column for the `WEIGHTED` overload) and one initialized state slot per row.
    unsafe {
        agg_guard(info, || {
            let rows = duckdb_data_chunk_get_size(input) as usize;
            let values = Column::of(input, 0);
            let weights = WEIGHTED.then(|| Column::of(input, 1));
            for row in 0..rows {
                if !values.valid(row) {
                    continue;
                }
                let value: S::Value = values.get(row);
                if !S::usable(value) {
                    continue;
                }
                let weight = match &weights {
                    Some(w) if !w.valid(row) => continue,
                    Some(w) => w.get::<f64>(row),
                    None => 1.0,
                };
                if !(weight.is_finite() && weight > 0.0) {
                    continue;
                }
                let slot = *states.add(row) as Slot<S>;
                match (*slot).as_mut() {
                    Some(merged) => merged.cell.add(value, weight),
                    None => {
                        let mut cell = S::default();
                        cell.add(value, weight);
                        *slot = Box::into_raw(Box::new(Merged {
                            cell,
                            decimals: None,
                        }));
                    }
                }
            }
            Ok(())
        });
    }
}

/// Write each group's partial state as a BLOB.
unsafe extern "C" fn partial_finalize<S: PointState>(
    info: duckdb_function_info,
    source: *mut duckdb_aggregate_state,
    result: duckdb_vector,
    count: idx_t,
    offset: idx_t,
) {
    // SAFETY: `result` is the live BLOB result vector with capacity for rows
    // `offset..offset + count`; `source` holds `count` initialized slots. DuckDB copies
    // the bytes.
    unsafe {
        agg_guard(info, || {
            for i in 0..count as usize {
                let row = offset + i as idx_t;
                let slot = *source.add(i) as Slot<S>;
                match (*slot).as_ref() {
                    Some(merged) => {
                        let bytes = encode_partial_state(&merged.cell);
                        duckdb_vector_assign_string_element_len(
                            result,
                            row,
                            bytes.as_ptr() as *const c_char,
                            bytes.len() as idx_t,
                        );
                    }
                    None => duckdb_vector_set_row_invalid(result, row),
                }
            }
            Ok(())
        });
    }
}

/// Register `name(value)` and `name(value, weight DOUBLE)`, returning the struct of
/// `S::FIELDS` or, with `partial`, the BLOB partial state.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
unsafe fn register_point_aggregate<S: PointState>(
    con: duckdb_connection,
    name: &str,
    partial: bool,
) -> Result<(), String> {
    // SAFETY: `con` is live (caller contract). Logical types are destroyed after DuckDB
    // copied them; names are NUL-terminated and outlive the calls; the aggregates and the
    // set are destroyed once after registration copied them.
    unsafe {
        let mut member_types: Vec<duckdb_logical_type> = if partial {
            Vec::new()
        } else {
            S::FIELDS
                .iter()
                .map(|(_, t)| duckdb_create_logical_type(*t))
                .collect()
        };
        let member_names: Vec<CString> = S::FIELDS.iter().map(|(n, _)| to_c_string(n)).collect();
        let mut member_name_ptrs: Vec<*const c_char> =
            member_names.iter().map(|n| n.as_ptr()).collect();
        let mut return_type = if partial {
            duckdb_create_logical_type(DuckDBType::Blob)
        } else {
            duckdb_create_struct_type(
                member_types.as_mut_ptr(),
                member_name_ptrs.as_mut_ptr(),
                member_types.len() as idx_t,
            )
        };
        let mut value = duckdb_create_logical_type(S::VALUE_TYPE);
        let mut double = duckdb_create_logical_type(DuckDBType::Double);

        let fn_name = to_c_string(name);
        let mut set = duckdb_create_aggregate_function_set(fn_name.as_ptr());
        let mut added = true;
        for weighted in [false, true] {
            let mut agg = duckdb_create_aggregate_function();
            duckdb_aggregate_function_set_name(agg, fn_name.as_ptr());
            duckdb_aggregate_function_add_parameter(agg, value);
            let update: duckdb_aggregate_update_t = if weighted {
                duckdb_aggregate_function_add_parameter(agg, double);
                point_update::<S, true>
            } else {
                point_update::<S, false>
            };
            let finalize: duckdb_aggregate_finalize_t = if partial {
                partial_finalize::<S>
            } else {
                state_finalize::<S>
            };
            duckdb_aggregate_function_set_return_type(agg, return_type);
            duckdb_aggregate_function_set_functions(
                agg,
                state_size,
                state_init::<S>,
                update,
                state_combine::<S>,
                finalize,
            );
            duckdb_aggregate_function_set_destructor(agg, state_destroy::<S>);
            added &= duckdb_add_aggregate_function_to_set(set, agg) == DuckDBState::Success;
            duckdb_destroy_aggregate_function(&mut agg);
        }
        let state = if added {
            duckdb_register_aggregate_function_set(con, set)
        } else {
            DuckDBState::Error
        };

        duckdb_destroy_aggregate_function_set(&mut set);
        duckdb_destroy_logical_type(&mut value);
        duckdb_destroy_logical_type(&mut double);
        duckdb_destroy_logical_type(&mut return_type);
        for t in &mut member_types {
            duckdb_destroy_logical_type(t);
        }
        if state != DuckDBState::Success {
            return Err(format!("Failed to register {name}"));
        }
        Ok(())
    }
}

/// Register `point_shares` and the point aggregates `point_stats`, `point_class_stats`,
/// `point_partial` and `point_class_partial`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_point_functions(con: duckdb_connection) -> Result<(), String> {
    // SAFETY: `con` is live (caller contract). Logical types are destroyed once after the
    // registrations copied them; `name` outlives the calls that read it.
    unsafe {
        let mut double = duckdb_create_logical_type(DuckDBType::Double);
        let mut bigint = duckdb_create_logical_type(DuckDBType::BigInt);
        let mut varchar = duckdb_create_logical_type(DuckDBType::Varchar);
        let mut ubigint = duckdb_create_logical_type(DuckDBType::UBigInt);
        let mut members = [ubigint, double];
        let names = [to_c_string("cell"), to_c_string("fraction")];
        let mut name_ptrs = [names[0].as_ptr(), names[1].as_ptr()];
        let mut share = duckdb_create_struct_type(
            members.as_mut_ptr(),
            name_ptrs.as_mut_ptr(),
            members.len() as idx_t,
        );
        let mut shares = duckdb_create_list_type(share);

        let params = [double, double, bigint, double, varchar, varchar, bigint];
        let name = to_c_string("point_shares");
        let mut set = duckdb_create_scalar_function_set(name.as_ptr());
        let mut ok = true;
        for arity in [3, 4, 5, 7] {
            let mut f = duckdb_create_scalar_function();
            duckdb_scalar_function_set_name(f, name.as_ptr());
            for &p in &params[..arity] {
                duckdb_scalar_function_add_parameter(f, p);
            }
            duckdb_scalar_function_set_return_type(f, shares);
            duckdb_scalar_function_set_function(f, scalar_point_shares);
            // The kernel handles NULLs itself: a NULL accuracy places the point at its
            // coordinate rather than making the row NULL.
            duckdb_scalar_function_set_special_handling(f);
            ok &= duckdb_add_scalar_function_to_set(set, f) == DuckDBState::Success;
            duckdb_destroy_scalar_function(&mut f);
        }
        ok = ok && duckdb_register_scalar_function_set(con, set) == DuckDBState::Success;
        duckdb_destroy_scalar_function_set(&mut set);
        duckdb_destroy_logical_type(&mut shares);
        duckdb_destroy_logical_type(&mut share);
        duckdb_destroy_logical_type(&mut double);
        duckdb_destroy_logical_type(&mut bigint);
        duckdb_destroy_logical_type(&mut varchar);
        duckdb_destroy_logical_type(&mut ubigint);
        if !ok {
            return Err("Failed to register point_shares".into());
        }

        register_point_aggregate::<ContinuousAccumulator>(con, "point_stats", false)?;
        register_point_aggregate::<CategoricalAccumulator>(con, "point_class_stats", false)?;
        register_point_aggregate::<ContinuousAccumulator>(con, "point_partial", true)?;
        register_point_aggregate::<CategoricalAccumulator>(con, "point_class_partial", true)
    }
}
