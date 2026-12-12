//! Partitioned scans in DuckDB (see `dggs_stream_core::aggregator::multi_horizon::partition`):
//!
//! - `h3_raster_plan_partitions(path, target_chunks := 256, ...)` splits a raster scan into
//!   partitions from metadata only, one row (`partition_index`, `partition_count`, `spec`) per
//!   partition. It accepts the scans' raster parameters (`crs`, `bbox`, `overlap_rule`, ...),
//!   which must match theirs.
//! - `partition := spec` on `h3_raster_continuous_aggregate` / `h3_raster_categorical_aggregate`
//!   scans one partition and appends a `partial_state BLOB` column: NULL for final cells, set
//!   for this partition's share of a cell that other partitions also reach.
//! - The aggregates `h3_merge_partials(partial_state)` and
//!   `h3_merge_categorical_partials(partial_state)` merge every partition's rows of a cell
//!   (`GROUP BY h3_index, resolution`) into a STRUCT of the scan's statistics columns,
//!   computed exactly as the scans compute them. NULL states are skipped.
//! - `partition := spec` also works on `ground_area := true` center scans; merge their rows
//!   with `h3_merge_ground_area_partials(partial_state)`, a STRUCT of `pixel_count`,
//!   `retained_area_m2`, `area_weighted_sum` and `area_weighted_mean`. It fails if a merged
//!   cell's statistics overflow, as the single scan does.
//!
//! The merge aggregates apply no filters: apply the scan's `min_count`, `min_mean` and
//! `max_mean` to the merged STRUCT (e.g. in `HAVING`). Each takes an optional second
//! argument, the scan's `decimals`, and then rounds the statistics the scan rounds, so
//! merged cells match the scan's interior rows; without it they are returned unrounded.

use std::ffi::{c_char, c_void, CString};
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::area_accumulator::AreaAccumulator;
use crate::aggregator::area_categorical::CategoricalAreaAccumulator;
use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::multi_horizon::{
    decode_partial_state, encode_partial_state, plan_partitions, MultiCategoricalHorizonStreamer,
    MultiCategoricalRecord, MultiContinuousRecord, MultiScanHorizonStreamer, ScanPartition,
};
use crate::aggregator::output_policy::{OutputPolicy, MAX_DECIMALS};
use crate::error::Result;
use crate::ffi::duckdb_c::*;
use crate::ffi::{ffi_bind_guard, ffi_init_guard, ffi_scan_guard, to_c_string};
use crate::functions::bind_utils::{
    add_named_parameter, add_positional_parameter, delete_boxed,
    register_common_raster_named_parameters, set_table_function_init_data, BindHelper, ChunkWriter,
};
use crate::raster::mosaic::MosaicReader;

/// Name of the column a partitioned scan appends.
pub const PARTIAL_STATE_COLUMN: &str = "partial_state";

/// Upper bound on one decoded partial state, guarding against corrupt input.
pub(super) const STATE_LIMIT: usize = 64 << 20;

// -----------------------------------------------------------------------------------------
// Scan support
// -----------------------------------------------------------------------------------------

/// One queued output row of a raster scan: the record, plus its encoded state when it is a
/// partial (boundary) cell of a partitioned scan. Dereferences to the record.
pub struct ScanRow<R> {
    pub record: R,
    pub partial_state: Option<Box<[u8]>>,
}

impl<R> Deref for ScanRow<R> {
    type Target = R;

    #[inline(always)]
    fn deref(&self) -> &R {
        &self.record
    }
}

/// The `partition` named parameter, or `Err` with a message for an invalid spec.
pub fn parse_partition_param(
    bind: &BindHelper,
) -> std::result::Result<Option<ScanPartition>, String> {
    match bind.get_named_string("partition") {
        None => Ok(None),
        Some(spec) => ScanPartition::from_json(&spec)
            .map(Some)
            .map_err(|e| e.to_string()),
    }
}

/// Drain completed rows of a continuous scan into `f` (records, then partials).
pub fn drain_continuous(
    streamer: &mut MultiScanHorizonStreamer,
    max_rows: usize,
    partitioned: bool,
    f: &mut dyn FnMut(usize, ScanRow<MultiContinuousRecord>),
) -> Result<usize> {
    if !partitioned {
        return streamer.drain_completed_into(max_rows, |i, record| {
            f(
                i,
                ScanRow {
                    record,
                    partial_state: None,
                },
            )
        });
    }
    let mut partials = Vec::new();
    let n = streamer.drain_partitioned_into(
        max_rows,
        |i, record| {
            f(
                i,
                ScanRow {
                    record,
                    partial_state: None,
                },
            )
        },
        |p| partials.push(p),
    )?;
    for (i, p) in partials.into_iter().enumerate() {
        let state = encode_partial_state(&p.accumulator).into_boxed_slice();
        let record = MultiContinuousRecord {
            resolution: p.resolution,
            cell_id: p.cell_id,
            accumulator: p.accumulator,
        };
        f(
            i,
            ScanRow {
                record,
                partial_state: Some(state),
            },
        );
    }
    Ok(n)
}

/// Drain completed rows of a (wide) categorical scan into `f` (records, then partials).
pub fn drain_categorical(
    streamer: &mut MultiCategoricalHorizonStreamer,
    max_rows: usize,
    partitioned: bool,
    f: &mut dyn FnMut(usize, ScanRow<MultiCategoricalRecord>),
) -> Result<usize> {
    if !partitioned {
        return streamer.drain_completed_into(max_rows, |i, record| {
            f(
                i,
                ScanRow {
                    record,
                    partial_state: None,
                },
            )
        });
    }
    let mut partials = Vec::new();
    let n = streamer.drain_partitioned_into(
        max_rows,
        |i, record| {
            f(
                i,
                ScanRow {
                    record,
                    partial_state: None,
                },
            )
        },
        |p| partials.push(p),
    )?;
    for (i, p) in partials.into_iter().enumerate() {
        let state = encode_partial_state(&p.accumulator).into_boxed_slice();
        let record = MultiCategoricalRecord {
            resolution: p.resolution,
            cell_id: p.cell_id,
            accumulator: p.accumulator,
        };
        f(
            i,
            ScanRow {
                record,
                partial_state: Some(state),
            },
        );
    }
    Ok(n)
}

/// Write the `partial_state` column of a scan batch.
///
/// # Safety
/// `writer` must wrap a live output chunk whose column `out_idx` is BLOB.
pub unsafe fn write_partial_state_column<R>(
    writer: &ChunkWriter,
    out_idx: usize,
    batch: &[ScanRow<R>],
) {
    for (i, row) in batch.iter().enumerate() {
        // SAFETY: column `out_idx` of the live chunk is BLOB (caller contract), and `i` is
        // below the batch length, which never exceeds the vector size.
        unsafe {
            match &row.partial_state {
                Some(state) => writer.set_string_bytes(out_idx, i, state),
                None => writer.set_null(out_idx, i),
            }
        }
    }
}

// -----------------------------------------------------------------------------------------
// h3_raster_plan_partitions
// -----------------------------------------------------------------------------------------

struct PlanBindData {
    specs: Vec<String>,
}

struct PlanGlobalData {
    next: AtomicUsize,
}

/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
unsafe extern "C" fn plan_bind(info: duckdb_bind_info) {
    // SAFETY: DuckDB passes this bind callback a live `info`, wrapped by a `BindHelper`
    // used only inside the callback. The boxed `PlanBindData` is handed to DuckDB with its
    // matching destructor, which DuckDB calls exactly once.
    unsafe {
        ffi_bind_guard(info, || {
            let bind = BindHelper::new(info);
            let Some(common) = bind.parse_common_raster_params("h3_raster_plan_partitions") else {
                return;
            };
            let target = bind.get_named_int("target_chunks").unwrap_or(256);
            if target < 1 {
                bind.set_error("h3_raster_plan_partitions: target_chunks must be at least 1");
                return;
            }
            // Open the mosaic exactly as the scans do, so the fingerprints match.
            let plan = MosaicReader::open_with_remote_source_factory(
                &common.resolved_paths,
                common.bbox,
                common.source_crs.as_deref(),
                common.overlap_rule,
                common.remote_source_factory.as_ref(),
            )
            .and_then(|mosaic| plan_partitions(&mosaic, target as usize));
            let plan = match plan {
                Ok(plan) => plan,
                Err(e) => {
                    bind.set_error(&format!("h3_raster_plan_partitions: {e}"));
                    return;
                }
            };
            bind.add_result_column("partition_index", DuckDBType::BigInt);
            bind.add_result_column("partition_count", DuckDBType::BigInt);
            bind.add_result_column("spec", DuckDBType::Varchar);
            duckdb_bind_set_cardinality(info, plan.len() as idx_t, true);
            let data = Box::new(PlanBindData {
                specs: plan.iter().map(ScanPartition::to_json).collect(),
            });
            duckdb_bind_set_bind_data(
                info,
                Box::into_raw(data) as *mut c_void,
                Some(delete_boxed::<PlanBindData>),
            );
        });
    }
}

/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
unsafe extern "C" fn plan_init(info: duckdb_init_info) {
    // SAFETY: DuckDB passes this init callback a live `info`; the global data is `Send + Sync`.
    unsafe {
        ffi_init_guard(info, || {
            set_table_function_init_data(
                info,
                PlanGlobalData {
                    next: AtomicUsize::new(0),
                },
            );
        });
    }
}

/// # Safety
/// `info` and `output` must be the handles DuckDB passes to this scan callback, with the
/// three columns declared at bind time (no projection pushdown).
unsafe extern "C" fn plan_scan(info: duckdb_function_info, output: duckdb_data_chunk) {
    // SAFETY: the bind/init pointers are the boxes installed by `plan_bind` / `plan_init`
    // (null-checked), alive for the whole query and only borrowed immutably. Column types
    // match the declared BIGINT, BIGINT, VARCHAR.
    unsafe {
        ffi_scan_guard(info, output, || {
            let bind = duckdb_function_get_bind_data(info) as *const PlanBindData;
            let global = duckdb_function_get_init_data(info) as *const PlanGlobalData;
            if bind.is_null() || global.is_null() {
                duckdb_data_chunk_set_size(output, 0);
                return;
            }
            let (bind, global) = (&*bind, &*global);
            let writer = ChunkWriter::new(output);
            let capacity = get_vector_size();
            let start = global
                .next
                .fetch_add(capacity, Ordering::Relaxed)
                .min(bind.specs.len());
            let end = (start + capacity).min(bind.specs.len());
            let count = bind.specs.len() as i64;
            for (row, i) in (start..end).enumerate() {
                writer.set_int64(0, row, i as i64);
                writer.set_int64(1, row, count);
                writer.set_string(2, row, &bind.specs[i]);
            }
            writer.set_size(end - start);
        });
    }
}

/// Register `h3_raster_plan_partitions`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_plan_partitions_function(
    con: duckdb_connection,
) -> std::result::Result<(), String> {
    // SAFETY: `con` is live (caller contract); the table function is configured with
    // NUL-terminated names that outlive the calls and C-ABI callbacks, and destroyed once
    // after registration copied it.
    unsafe {
        let name = to_c_string("h3_raster_plan_partitions");
        let tf = duckdb_create_table_function();
        duckdb_table_function_set_name(tf, name.as_ptr());
        add_positional_parameter(tf, DuckDBType::Varchar);
        register_common_raster_named_parameters(tf);
        add_named_parameter(tf, "target_chunks", DuckDBType::BigInt);
        duckdb_table_function_set_bind(tf, plan_bind);
        duckdb_table_function_set_init(tf, plan_init);
        duckdb_table_function_set_function(tf, plan_scan);
        let state = duckdb_register_table_function(con, tf);
        let mut tf = tf;
        duckdb_destroy_table_function(&mut tf);
        if state != DuckDBState::Success {
            return Err("Failed to register h3_raster_plan_partitions".into());
        }
        Ok(())
    }
}

// -----------------------------------------------------------------------------------------
// h3_merge_partials / h3_merge_categorical_partials
// -----------------------------------------------------------------------------------------

/// Columns of the returned STRUCT: name, type.
const CONTINUOUS_FIELDS: &[(&str, DuckDBType)] = &[
    ("mean", DuckDBType::Double),
    ("stddev", DuckDBType::Double),
    ("count", DuckDBType::Double),
    ("min", DuckDBType::Double),
    ("max", DuckDBType::Double),
    ("sum", DuckDBType::Double),
];

const CATEGORICAL_FIELDS: &[(&str, DuckDBType)] = &[
    ("majority_class", DuckDBType::BigInt),
    ("majority_fraction", DuckDBType::Double),
    ("majority_count", DuckDBType::Double),
    ("unique_classes", DuckDBType::BigInt),
    ("total_count", DuckDBType::Double),
    ("histogram", DuckDBType::Varchar),
    ("shannon_entropy", DuckDBType::Double),
    ("entropy", DuckDBType::Double),
    ("distinct_classes", DuckDBType::BigInt),
];

const GROUND_AREA_FIELDS: &[(&str, DuckDBType)] = &[
    ("pixel_count", DuckDBType::Double),
    ("retained_area_m2", DuckDBType::Double),
    ("area_weighted_sum", DuckDBType::Double),
    ("area_weighted_mean", DuckDBType::Double),
];

const CATEGORICAL_GROUND_AREA_FIELDS: &[(&str, DuckDBType)] = &[
    ("pixel_count", DuckDBType::Double),
    ("retained_area_m2", DuckDBType::Double),
    ("majority_class", DuckDBType::BigInt),
    ("majority_area_m2", DuckDBType::Double),
    ("majority_fraction", DuckDBType::Double),
    ("unique_classes", DuckDBType::BigInt),
    ("class_areas_m2", DuckDBType::Varchar),
];

/// A merged cell, boxed behind the pointer stored in DuckDB's aggregate state.
pub(super) trait MergeState: Sized + Clone {
    const FIELDS: &'static [(&'static str, DuckDBType)];
    fn decode(bytes: &[u8]) -> Result<Self>;
    fn merge(&mut self, other: &Self);
    /// Fail for a merged cell the scan would have rejected.
    fn check(&self) -> Result<()> {
        Ok(())
    }
    /// Write this cell's statistics into row `row` of the struct's child vectors, rounded
    /// as a scan with `policy` rounds them.
    ///
    /// # Safety
    /// `children` are the live child vectors of the result struct, typed as `FIELDS`, with
    /// capacity above `row`.
    unsafe fn write(&self, children: &[duckdb_vector], row: usize, policy: &OutputPolicy);
}

/// A merged cell and the `decimals` its rows asked for, boxed behind the pointer stored
/// in DuckDB's aggregate state.
#[derive(Clone)]
pub(super) struct Merged<S> {
    pub(super) cell: S,
    pub(super) decimals: Option<u8>,
}

impl<S: MergeState> Merged<S> {
    /// Merge `other` in. Every row of a cell must ask for the same `decimals`.
    fn absorb(&mut self, other: &Self) -> Result<()> {
        self.cell.merge(&other.cell);
        self.decimals = same_decimals(self.decimals, other.decimals)?;
        Ok(())
    }
}

/// The `decimals` two parts of one cell share. A NULL `decimals` (no rounding) differs
/// from every number, so a cell cannot mix rounded and unrounded rows.
fn same_decimals(a: Option<u8>, b: Option<u8>) -> Result<Option<u8>> {
    if a == b {
        return Ok(a);
    }
    let show = |d: Option<u8>| d.map_or_else(|| "NULL".to_owned(), |d| d.to_string());
    Err(crate::error::DggsStreamError::InvalidParameter(format!(
        "decimals must be the same for every row of a cell, got {} and {}",
        show(a),
        show(b)
    )))
}

/// # Safety
/// `v` must be a live, writable DOUBLE vector with capacity above `row`.
unsafe fn put_opt(v: duckdb_vector, row: usize, value: Option<f64>) {
    // SAFETY: caller contract.
    unsafe {
        match value {
            Some(value) => put(v, row, value),
            None => duckdb_vector_set_row_invalid(v, row as idx_t),
        }
    }
}

/// # Safety
/// `v` must be a live, writable vector of `T` with capacity above `row`.
pub(super) unsafe fn put<T>(v: duckdb_vector, row: usize, value: T) {
    // SAFETY: caller contract.
    unsafe { *(duckdb_vector_get_data(v) as *mut T).add(row) = value };
}

impl MergeState for ContinuousAccumulator {
    const FIELDS: &'static [(&'static str, DuckDBType)] = CONTINUOUS_FIELDS;

    fn decode(bytes: &[u8]) -> Result<Self> {
        decode_partial_state(bytes, STATE_LIMIT)
    }

    fn merge(&mut self, other: &Self) {
        ContinuousAccumulator::merge(self, other);
    }

    unsafe fn write(&self, c: &[duckdb_vector], row: usize, policy: &OutputPolicy) {
        // SAFETY: the children are DOUBLE vectors (`CONTINUOUS_FIELDS`) with capacity above
        // `row` (caller contract). Values match the continuous scan's columns.
        unsafe {
            if policy.decimals.is_none() {
                put(c[0], row, self.mean());
                put(c[1], row, self.stddev());
                put(c[2], row, self.count);
                put(c[3], row, self.min);
                put(c[4], row, self.max);
                put(c[5], row, self.sum);
                return;
            }
            let s = policy.continuous(self);
            put_opt(c[0], row, s.mean);
            // As the scan writes it: no standard deviation is NaN, not NULL.
            put(c[1], row, s.stddev.unwrap_or(f64::NAN));
            put(c[2], row, s.count);
            put_opt(c[3], row, s.min);
            put_opt(c[4], row, s.max);
            put(c[5], row, s.sum);
        }
    }
}

impl MergeState for CategoricalAccumulator {
    const FIELDS: &'static [(&'static str, DuckDBType)] = CATEGORICAL_FIELDS;

    fn decode(bytes: &[u8]) -> Result<Self> {
        decode_partial_state(bytes, STATE_LIMIT)
    }

    fn merge(&mut self, other: &Self) {
        CategoricalAccumulator::merge(self, other);
    }

    unsafe fn write(&self, c: &[duckdb_vector], row: usize, policy: &OutputPolicy) {
        let (class, count, fraction) = self.majority();
        let distinct = self.unique_classes() as i64;
        let entropy = policy.round(self.shannon_entropy());
        let fraction = policy.round(fraction);
        let mut histogram = String::with_capacity(64);
        self.histogram_json_into(&mut histogram);
        // SAFETY: the children have the `CATEGORICAL_FIELDS` types and capacity above `row`
        // (caller contract); DuckDB copies the histogram bytes. Values match the wide
        // categorical scan's columns.
        unsafe {
            put(c[0], row, class);
            put(c[1], row, fraction);
            put(c[2], row, count);
            put(c[3], row, distinct);
            put(c[4], row, self.total_count);
            duckdb_vector_assign_string_element_len(
                c[5],
                row as idx_t,
                histogram.as_ptr() as *const c_char,
                histogram.len() as idx_t,
            );
            put(c[6], row, entropy);
            put(c[7], row, entropy);
            put(c[8], row, distinct);
        }
    }
}

impl MergeState for AreaAccumulator {
    const FIELDS: &'static [(&'static str, DuckDBType)] = GROUND_AREA_FIELDS;

    fn decode(bytes: &[u8]) -> Result<Self> {
        decode_partial_state(bytes, STATE_LIMIT)
    }

    fn merge(&mut self, other: &Self) {
        AreaAccumulator::merge(self, other);
    }

    fn check(&self) -> Result<()> {
        if self.is_finite() {
            return Ok(());
        }
        Err(crate::error::DggsStreamError::InvalidParameter(
            "overflowing area-weighted statistics after merging cell contributions".into(),
        ))
    }

    unsafe fn write(&self, c: &[duckdb_vector], row: usize, policy: &OutputPolicy) {
        // SAFETY: the children are DOUBLE vectors (`GROUND_AREA_FIELDS`) with capacity above
        // `row` (caller contract). Values match the ground-area scan's columns, which round
        // all but the pixel count.
        unsafe {
            put(c[0], row, self.pixel_count());
            put(c[1], row, policy.round(self.retained_area_m2()));
            put(c[2], row, policy.round(self.area_weighted_sum()));
            put(c[3], row, policy.round(self.area_stats().mean()));
        }
    }
}

impl MergeState for CategoricalAreaAccumulator {
    const FIELDS: &'static [(&'static str, DuckDBType)] = CATEGORICAL_GROUND_AREA_FIELDS;

    fn decode(bytes: &[u8]) -> Result<Self> {
        decode_partial_state(bytes, STATE_LIMIT)
    }

    fn merge(&mut self, other: &Self) {
        CategoricalAreaAccumulator::merge(self, other);
    }

    fn check(&self) -> Result<()> {
        if self.is_finite() {
            return Ok(());
        }
        Err(crate::error::DggsStreamError::InvalidParameter(
            "overflowing area-weighted class areas after merging cell contributions".into(),
        ))
    }

    unsafe fn write(&self, c: &[duckdb_vector], row: usize, policy: &OutputPolicy) {
        let (class, area, fraction) = self.majority();
        let areas = dggs_stream_core::columnar::ground_area::class_areas_json(self, policy);
        // SAFETY: the children have the `CATEGORICAL_GROUND_AREA_FIELDS` types and capacity
        // above `row` (caller contract); DuckDB copies the JSON bytes. Values match the
        // categorical ground-area scan's columns, which round all but the pixel count.
        unsafe {
            put(c[0], row, self.pixel_count());
            put(c[1], row, policy.round(self.retained_area_m2()));
            put(c[2], row, class);
            put(c[3], row, policy.round(area));
            put(c[4], row, policy.round(fraction));
            put(c[5], row, self.class_areas().unique_classes() as i64);
            duckdb_vector_assign_string_element_len(
                c[6],
                row as idx_t,
                areas.as_ptr() as *const c_char,
                areas.len() as idx_t,
            );
        }
    }
}

/// The pointer slot DuckDB allocates for each group's state.
pub(super) type Slot<S> = *mut *mut Merged<S>;

/// Report a failure from an aggregate callback (errors and panics).
///
/// # Safety
/// `info` must be the function info DuckDB passed to the running callback.
pub(super) unsafe fn agg_guard(info: duckdb_function_info, body: impl FnOnce() -> Result<()>) {
    let message = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(Ok(())) => return,
        Ok(Err(e)) => e.to_string(),
        Err(_) => "panic in a dggs_stream aggregate".to_string(),
    };
    let message = CString::new(message).unwrap_or_default();
    // SAFETY: `info` is live (caller contract); DuckDB copies the message.
    unsafe { duckdb_aggregate_function_set_error(info, message.as_ptr()) };
}

pub(super) unsafe extern "C" fn state_size(_info: duckdb_function_info) -> idx_t {
    size_of::<*mut c_void>() as idx_t
}

pub(super) unsafe extern "C" fn state_init<S: MergeState>(
    _info: duckdb_function_info,
    state: duckdb_aggregate_state,
) {
    // SAFETY: `state` points to `state_size` (one pointer) writable bytes owned by DuckDB.
    unsafe { *(state as Slot<S>) = std::ptr::null_mut() };
}

pub(super) unsafe extern "C" fn state_destroy<S: MergeState>(
    states: *mut duckdb_aggregate_state,
    count: idx_t,
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for i in 0..count as usize {
            // SAFETY: `states` holds `count` initialized slots; each non-null pointer is a
            // `Box<S>` we own, freed here exactly once (combine copies, so no two slots share a box).
            unsafe {
                let slot = *states.add(i) as Slot<S>;
                let boxed = std::mem::replace(&mut *slot, std::ptr::null_mut());
                if !boxed.is_null() {
                    drop(Box::from_raw(boxed));
                }
            }
        }
    }));
}

/// `ROUNDED`: the overload with a second, `decimals` argument (BIGINT).
unsafe extern "C" fn state_update<S: MergeState, const ROUNDED: bool>(
    info: duckdb_function_info,
    input: duckdb_data_chunk,
    states: *mut duckdb_aggregate_state,
) {
    // SAFETY: DuckDB passes a live input chunk with one BLOB column (plus a BIGINT column
    // for the `ROUNDED` overload) and one state slot per row; BLOB values are
    // `duckdb_string_t`s valid for the duration of the call.
    unsafe {
        agg_guard(info, || {
            let rows = duckdb_data_chunk_get_size(input) as usize;
            let vector = duckdb_data_chunk_get_vector(input, 0);
            let data = duckdb_vector_get_data(vector) as *const duckdb_string_t;
            let validity = duckdb_vector_get_validity(vector);
            let decimals_column = ROUNDED.then(|| {
                let v = duckdb_data_chunk_get_vector(input, 1);
                (
                    duckdb_vector_get_data(v) as *const i64,
                    duckdb_vector_get_validity(v),
                )
            });
            for row in 0..rows {
                if !duckdb_validity_is_valid(validity, row as idx_t) {
                    continue;
                }
                let decimals = match decimals_column {
                    Some((values, valid)) if duckdb_validity_is_valid(valid, row as idx_t) => {
                        let d = *values.add(row);
                        let max = i64::from(MAX_DECIMALS);
                        if !(0..=max).contains(&d) {
                            return Err(crate::error::DggsStreamError::InvalidParameter(format!(
                                "decimals must be between 0 and {max}, got {d}"
                            )));
                        }
                        Some(d as u8)
                    }
                    _ => None,
                };
                let merged = Merged {
                    cell: S::decode((*data.add(row)).as_bytes())?,
                    decimals,
                };
                let slot = *states.add(row) as Slot<S>;
                match (*slot).as_mut() {
                    Some(acc) => acc.absorb(&merged)?,
                    None => *slot = Box::into_raw(Box::new(merged)),
                }
            }
            Ok(())
        });
    }
}

/// Merge each source state into its target, leaving the source as it is: DuckDB's window
/// executor combines the nodes of its segment tree into many frames, so a source can be
/// read again (and is freed by [`state_destroy`]).
pub(super) unsafe extern "C" fn state_combine<S: MergeState>(
    info: duckdb_function_info,
    source: *mut duckdb_aggregate_state,
    target: *mut duckdb_aggregate_state,
    count: idx_t,
) {
    // SAFETY: both arrays hold `count` initialized slots, each null or a box this
    // aggregate owns; a source box is only read here, and a target gets its own copy.
    unsafe {
        agg_guard(info, || {
            for i in 0..count as usize {
                let src = *source.add(i) as Slot<S>;
                let tgt = *target.add(i) as Slot<S>;
                let Some(from) = (*src).as_ref() else {
                    continue;
                };
                match (*tgt).as_mut() {
                    Some(acc) => acc.absorb(from)?,
                    None => *tgt = Box::into_raw(Box::new(from.clone())),
                }
            }
            Ok(())
        });
    }
}

pub(super) unsafe extern "C" fn state_finalize<S: MergeState>(
    info: duckdb_function_info,
    source: *mut duckdb_aggregate_state,
    result: duckdb_vector,
    count: idx_t,
    offset: idx_t,
) {
    // SAFETY: `result` is the live STRUCT result vector with `S::FIELDS` children and
    // capacity for rows `offset..offset + count`; `source` holds `count` initialized slots.
    unsafe {
        agg_guard(info, || {
            let children: Vec<duckdb_vector> = (0..S::FIELDS.len())
                .map(|k| duckdb_struct_vector_get_child(result, k as idx_t))
                .collect();
            for i in 0..count as usize {
                let row = offset as usize + i;
                let slot = *source.add(i) as Slot<S>;
                match (*slot).as_ref() {
                    Some(acc) => {
                        acc.cell.check()?;
                        let policy = OutputPolicy {
                            decimals: acc.decimals,
                            ..OutputPolicy::default()
                        };
                        acc.cell.write(&children, row, &policy)
                    }
                    None => {
                        duckdb_vector_set_row_invalid(result, row as idx_t);
                        for &child in &children {
                            duckdb_vector_set_row_invalid(child, row as idx_t);
                        }
                    }
                }
            }
            Ok(())
        });
    }
}

/// Register `name` as a set of two overloads: `name(partial_state BLOB)` and
/// `name(partial_state BLOB, decimals BIGINT)`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
unsafe fn register_merge<S: MergeState>(
    con: duckdb_connection,
    name: &str,
) -> std::result::Result<(), String> {
    // SAFETY: `con` is live (caller contract). Logical types are destroyed after DuckDB
    // copied them; names are NUL-terminated and outlive the calls; the aggregates and the
    // set are destroyed once after registration copied them.
    unsafe {
        let mut member_types: Vec<duckdb_logical_type> = S::FIELDS
            .iter()
            .map(|(_, t)| duckdb_create_logical_type(*t))
            .collect();
        let member_names: Vec<CString> = S::FIELDS.iter().map(|(n, _)| to_c_string(n)).collect();
        let mut member_name_ptrs: Vec<*const c_char> =
            member_names.iter().map(|n| n.as_ptr()).collect();
        let mut return_type = duckdb_create_struct_type(
            member_types.as_mut_ptr(),
            member_name_ptrs.as_mut_ptr(),
            member_types.len() as idx_t,
        );
        let mut blob = duckdb_create_logical_type(DuckDBType::Blob);
        let mut bigint = duckdb_create_logical_type(DuckDBType::BigInt);

        let fn_name = to_c_string(name);
        let mut set = duckdb_create_aggregate_function_set(fn_name.as_ptr());
        let mut added = true;
        for rounded in [false, true] {
            let mut agg = duckdb_create_aggregate_function();
            duckdb_aggregate_function_set_name(agg, fn_name.as_ptr());
            duckdb_aggregate_function_add_parameter(agg, blob);
            let update: duckdb_aggregate_update_t = if rounded {
                duckdb_aggregate_function_add_parameter(agg, bigint);
                state_update::<S, true>
            } else {
                state_update::<S, false>
            };
            duckdb_aggregate_function_set_return_type(agg, return_type);
            duckdb_aggregate_function_set_functions(
                agg,
                state_size,
                state_init::<S>,
                update,
                state_combine::<S>,
                state_finalize::<S>,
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
        duckdb_destroy_logical_type(&mut blob);
        duckdb_destroy_logical_type(&mut bigint);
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

/// Register `h3_merge_partials`, `h3_merge_categorical_partials`,
/// `h3_merge_ground_area_partials` and `h3_merge_categorical_ground_area_partials`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_merge_functions(con: duckdb_connection) -> std::result::Result<(), String> {
    // SAFETY: forwards the caller's live connection.
    unsafe {
        register_merge::<ContinuousAccumulator>(con, "h3_merge_partials")?;
        register_merge::<CategoricalAccumulator>(con, "h3_merge_categorical_partials")?;
        register_merge::<AreaAccumulator>(con, "h3_merge_ground_area_partials")?;
        register_merge::<CategoricalAreaAccumulator>(
            con,
            "h3_merge_categorical_ground_area_partials",
        )
    }
}
