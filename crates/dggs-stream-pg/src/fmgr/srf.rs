//! Scan argument parsing, row conversion, and value-per-call SRF driver.

use std::ffi::{c_char, c_int, c_void};
use std::mem::size_of;
use std::ptr;

use dggs_stream_core::aggregator::output_policy::OutputPolicy;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::scalar_ops::parse_bbox_str;
use dggs_stream_core::transfer::TransferMode;

use crate::{
    pg_func_call_info, Datum, NodataPolicy, PgCategoricalRow, PgCategoricalSrf, PgContinuousRow,
    PgContinuousSrf, PgGroundAreaOptions, PgGroundAreaSrf, PgValue, Pg_finfo_record, PG_FINFO_V1,
};

use super::abi::{
    arg, arg_str, end_MultiFuncCall, get_call_result_type, guarded, init_MultiFuncCall, palloc,
    per_MultiFuncCall, pstrdup, raise_error, raise_warning, return_null, transform_failure_warning,
    BuildTupleFromCStrings, CurrentMemoryContext, FmgrInfo, HeapTupleHeaderGetDatum,
    MemoryContextCallback, MemoryContextRegisterResetCallback, ReturnSetInfo,
    TupleDescGetAttInMetadata, EXPR_END_RESULT, EXPR_MULTIPLE_RESULT, TYPEFUNC_COMPOSITE,
    TYPEFUNC_COMPOSITE_DOMAIN,
};

// =============================================================================
// Value-per-call set-returning functions
// =============================================================================

/// One output row as text values (`None` = SQL NULL) for `BuildTupleFromCStrings`.
type RowText = Vec<Option<String>>;

/// Arguments shared by the raster SRFs, borrowed from the call's Datums. The ground-area
/// functions take `transfer`, `valid_coverage_threshold` and `decimals` where the aggregate
/// ones take `nodata_policy`, `emit_nodata_value` and `decimals`, with the same types.
struct SrfArgs<'a> {
    raster_path: Option<&'a [u8]>,
    h3_res: Option<i32>,
    source_crs: Option<&'a [u8]>,
    nodata: Option<f64>,
    bbox: Option<&'a [u8]>,
    nodata_policy: Option<&'a [u8]>,
    emit_nodata_value: Option<f64>,
    decimals: Option<i32>,
}

impl SrfArgs<'_> {
    /// # Safety
    /// `fcinfo` must be the valid call info of an aggregate SRF call with arguments `(text,
    /// int4, text, float8, text)`, optionally followed by `(text, float8, int4)`: functions
    /// created by install scripts before those options existed pass only the first five.
    unsafe fn read(fcinfo: pg_func_call_info) -> Self {
        // SAFETY: `fcinfo` is valid and its arguments are `(text, int4, text, float8,
        // text)` (caller contract), matching each accessor used; the borrowed slices live
        // in `CurrentMemoryContext` for the rest of this call.
        unsafe {
            Self {
                raster_path: arg_str(fcinfo, 0),
                h3_res: arg(fcinfo, 1).map(|d| d as i32),
                source_crs: arg_str(fcinfo, 2),
                nodata: arg(fcinfo, 3).map(|d| f64::from_bits(d as u64)),
                bbox: arg_str(fcinfo, 4),
                nodata_policy: arg_str(fcinfo, 5),
                emit_nodata_value: arg(fcinfo, 6).map(|d| f64::from_bits(d as u64)),
                decimals: arg(fcinfo, 7).map(|d| d as i32),
            }
        }
    }

    /// The NoData policy, NoData value and decimals of the call.
    fn output_policy(&self) -> Result<OutputPolicy, String> {
        let mut policy = OutputPolicy::default();
        if let Some(name) = self.nodata_policy {
            let name = String::from_utf8_lossy(name);
            policy.nodata = NodataPolicy::parse(&name).ok_or_else(|| {
                format!(
                    "nodata_policy must be {}, got '{name}'",
                    NodataPolicy::EXPECTED
                )
            })?;
        }
        if let Some(value) = self.emit_nodata_value {
            if !value.is_finite() {
                return Err("emit_nodata_value must be finite; leave it NULL for NULL".into());
            }
            if !policy.emits_nodata() {
                return Err("emit_nodata_value needs nodata_policy 'emit'".into());
            }
            policy.nodata_value = Some(value);
        }
        policy.decimals = self.decimals()?;
        Ok(policy)
    }

    fn decimals(&self) -> Result<Option<u8>, String> {
        let max = i32::from(dggs_stream_core::aggregator::output_policy::MAX_DECIMALS);
        match self.decimals {
            None => Ok(None),
            Some(decimals) if (0..=max).contains(&decimals) => Ok(Some(decimals as u8)),
            Some(decimals) => Err(format!(
                "decimals must be between 0 and {max}, got {decimals}"
            )),
        }
    }

    /// Argument 5 of a ground-area function; NULL is `auto`.
    fn transfer(&self) -> Result<TransferMode, String> {
        let name = self.nodata_policy.map(String::from_utf8_lossy);
        TransferMode::from_options(name.as_deref(), None, None, None).map_err(|e| e.to_string())
    }

    /// Argument 6 of a ground-area function.
    fn valid_coverage_threshold(&self) -> Option<f64> {
        self.emit_nodata_value
    }

    /// The arguments of an H3 scan.
    #[allow(clippy::type_complexity)]
    #[cfg(test)]
    fn parse(
        &self,
    ) -> Result<
        (
            String,
            Vec<u8>,
            Option<String>,
            Option<f64>,
            Option<[f64; 4]>,
        ),
        String,
    > {
        self.parse_for(GridKind::H3)
    }

    /// The arguments of a scan onto `grid`, whose range bounds the resolution.
    #[allow(clippy::type_complexity)]
    fn parse_for(
        &self,
        grid: GridKind,
    ) -> Result<
        (
            String,
            Vec<u8>,
            Option<String>,
            Option<f64>,
            Option<[f64; 4]>,
        ),
        String,
    > {
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let path = self
            .raster_path
            .map(text)
            .filter(|s| !s.is_empty())
            .ok_or("raster_path must not be NULL or empty")?;
        let res = match self.h3_res {
            None => 8,
            Some(r) if (0..=i32::from(grid.max_resolution())).contains(&r) => r as u8,
            Some(r) => {
                return Err(format!(
                    "{}_res must be between 0 and {}, got {r}",
                    grid.as_str(),
                    grid.max_resolution()
                ))
            }
        };
        let crs = self.source_crs.map(text).filter(|s| !s.is_empty());
        let bbox = match self.bbox.map(text).filter(|s| !s.is_empty()) {
            None => None,
            Some(s) => Some(parse_bbox_str(&s).ok_or_else(|| {
                format!("bbox must be 'min_lon,min_lat,max_lon,max_lat', got '{s}'")
            })?),
        };
        Ok((path, vec![res], crs, self.nodata, bbox))
    }
}

fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        if v > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        v.to_string()
    }
}

fn bytea_text(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("\\x");
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn continuous_values(r: PgContinuousRow) -> RowText {
    vec![
        Some(r.cell_id.to_string()),
        Some(r.cell_hex),
        // NaN marks a cell without samples and without a NoData value: SQL NULL.
        (!r.mean.is_nan()).then(|| float_text(r.mean)),
        r.stddev.map(float_text),
        Some(float_text(r.count)),
        (!r.min.is_nan()).then(|| float_text(r.min)),
        (!r.max.is_nan()).then(|| float_text(r.max)),
        Some(float_text(r.sum)),
        Some(r.resolution.to_string()),
        Some(bytea_text(&r.wkb)),
    ]
}

fn categorical_values(r: PgCategoricalRow) -> RowText {
    vec![
        Some(r.cell_id.to_string()),
        Some(r.cell_hex),
        (!r.majority_is_null).then(|| r.majority_class.to_string()),
        Some(float_text(r.majority_fraction)),
        Some(float_text(r.majority_count)),
        Some(r.unique_classes.to_string()),
        Some(float_text(r.total_count)),
        Some(r.histogram),
        Some(r.resolution.to_string()),
        Some(float_text(r.shannon_entropy)),
        Some(bytea_text(&r.wkb)),
    ]
}

/// Drops the Rust SRF state when its multi-call memory context goes away, which covers
/// normal completion, early termination (e.g. `LIMIT`) and error aborts.
///
/// # Safety
/// `arg` must be the `Box<S>` registered by `run_srf`, passed exactly once.
unsafe extern "C" fn drop_srf_state<S>(arg: *mut c_void) {
    // SAFETY: `arg` is the `Box<S>` that `run_srf` installed together with this callback,
    // and the memory-context reset runs each callback once, so the box is reclaimed exactly
    // once.
    unsafe {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(Box::from_raw(arg as *mut S))
        }));
    }
}

/// Copy row values into a `palloc`'d `char *values[]` for `BuildTupleFromCStrings`.
///
/// # Safety
/// Must be called inside a backend function call. `palloc` may longjmp on out-of-memory.
unsafe fn palloc_values(values: &[Option<String>]) -> *mut *mut c_char {
    // SAFETY: `palloc` returns room for `values.len()` pointers (or longjmps on out-of-
    // memory, see `pstrdup`), and each slot `i < values.len()` is written once, with either
    // a `pstrdup`'d string or null for SQL NULL.
    unsafe {
        let arr = palloc(values.len() * size_of::<*mut c_char>()) as *mut *mut c_char;
        for (i, v) in values.iter().enumerate() {
            *arr.add(i) = match v {
                Some(s) => pstrdup(s),
                None => ptr::null_mut(),
            };
        }
        arr
    }
}

/// # Safety
/// `fcinfo` must be the valid call info of the current function call.
unsafe fn set_is_done(fcinfo: pg_func_call_info, is_done: c_int) {
    // SAFETY: `fcinfo` is valid (caller contract); `resultinfo` is null or, for a set-
    // returning call, points to the executor's `ReturnSetInfo`.
    unsafe {
        let rsi = (*fcinfo).resultinfo as *mut ReturnSetInfo;
        if !rsi.is_null() {
            (*rsi).is_done = is_done;
        }
    }
}

/// Generic value-per-call SRF driver (`SRF_FIRSTCALL_INIT` / `SRF_PERCALL_SETUP` /
/// `SRF_RETURN_NEXT` / `SRF_RETURN_DONE`).
///
/// # Safety
/// `fcinfo` must be the valid call info of a value-per-call SRF declared to return a
/// composite type.
unsafe fn run_srf<S: 'static>(
    fcinfo: pg_func_call_info,
    open: fn(&SrfArgs<'_>) -> Result<S, String>,
    next: fn(&mut S) -> Result<Option<RowText>, String>,
    transform_failures: fn(&S) -> u64,
) -> Datum {
    // SAFETY: `fcinfo` is the valid call info of a value-per-call SRF declared to return a
    // composite (caller contract), so `flinfo` is set and the `funcapi` multi-call protocol
    // applies: `init_MultiFuncCall` on the first call (`fn_extra` null), then
    // `per_MultiFuncCall`, then `end_MultiFuncCall`. `CurrentMemoryContext` is a backend
    // global; it is switched to the multi-call context while long-lived state is built and
    // restored afterwards (on error, transaction abort resets it). The `Box<S>` is owned by
    // the multi-call context via a reset callback, so it is freed exactly once on
    // completion, `LIMIT` or abort. `raise_error` is reached only when no Rust value with a
    // destructor is live (`args` holds borrowed slices; `opened`/`step` are consumed by the
    // match). `BuildTupleFromCStrings` receives one palloc'd C string or null per attribute
    // of `attinmeta`, which describes the declared result row.
    unsafe {
        let flinfo = (*fcinfo).flinfo as *mut FmgrInfo;
        if (*flinfo).fn_extra.is_null() {
            let funcctx = init_MultiFuncCall(fcinfo);
            let ctx = (*funcctx).multi_call_memory_ctx;
            let old_ctx = CurrentMemoryContext;
            CurrentMemoryContext = ctx;

            let mut tupdesc: *mut c_void = ptr::null_mut();
            let class = get_call_result_type(fcinfo, ptr::null_mut(), &mut tupdesc);
            if class != TYPEFUNC_COMPOSITE && class != TYPEFUNC_COMPOSITE_DOMAIN {
                raise_error(
                    c"dggs_stream set-returning function must return a composite type".as_ptr(),
                );
            }
            (*funcctx).attinmeta = TupleDescGetAttInMetadata(tupdesc);

            let args = SrfArgs::read(fcinfo);
            let opened = guarded(|| open(&args).map(|s| Box::into_raw(Box::new(s))));
            let state = match opened {
                Ok(state) => state,
                Err(msg) => raise_error(msg),
            };
            (*funcctx).user_fctx = state as *mut c_void;

            let cb = palloc(size_of::<MemoryContextCallback>()) as *mut MemoryContextCallback;
            cb.write(MemoryContextCallback {
                func: Some(drop_srf_state::<S>),
                arg: state as *mut c_void,
                next: ptr::null_mut(),
            });
            MemoryContextRegisterResetCallback(ctx, cb);

            CurrentMemoryContext = old_ctx;
        }

        let funcctx = per_MultiFuncCall(fcinfo);
        let state = (*funcctx).user_fctx as *mut S;
        let step = guarded(|| {
            // `state` is the live `Box<S>` installed on the first call and freed only when
            // the multi-call context is reset, after the last call; Postgres serializes
            // calls, so this is the only reference. A `palloc` out-of-memory longjmp here
            // would skip `values`' destructor (leak only; see the PR notes).
            next(&mut *state).map(|row| row.map(|values| palloc_values(&values)))
        });
        match step {
            Ok(Some(values)) => {
                let tuple = BuildTupleFromCStrings((*funcctx).attinmeta, values);
                (*funcctx).call_cntr += 1;
                set_is_done(fcinfo, EXPR_MULTIPLE_RESULT);
                HeapTupleHeaderGetDatum((*tuple).t_data)
            }
            Ok(None) => {
                // Report dropped samples while the state is still alive. The message
                // is palloc'd and the temporary `String` is dropped before `ereport`.
                let failures = transform_failures(&*state);
                if failures > 0 {
                    let msg = pstrdup(&transform_failure_warning(failures));
                    raise_warning(msg);
                }
                // Deleting the multi-call context runs `drop_srf_state`.
                end_MultiFuncCall(fcinfo, funcctx);
                set_is_done(fcinfo, EXPR_END_RESULT);
                return_null(fcinfo)
            }
            Err(msg) => raise_error(msg),
        }
    }
}

fn open_continuous(args: &SrfArgs<'_>) -> Result<PgContinuousSrf, String> {
    open_continuous_for(GridKind::H3, args)
}

fn open_continuous_for(grid: GridKind, args: &SrfArgs<'_>) -> Result<PgContinuousSrf, String> {
    let (path, res, crs, nodata, bbox) = args.parse_for(grid)?;
    PgContinuousSrf::open_with(grid, &path, res, crs, nodata, bbox, args.output_policy()?)
        .map_err(|e| e.to_string())
}

fn next_continuous(srf: &mut PgContinuousSrf) -> Result<Option<RowText>, String> {
    srf.next_row()
        .map(|row| row.map(continuous_values))
        .map_err(|e| e.to_string())
}

fn open_categorical(args: &SrfArgs<'_>) -> Result<PgCategoricalSrf, String> {
    open_categorical_for(GridKind::H3, args)
}

fn open_categorical_for(grid: GridKind, args: &SrfArgs<'_>) -> Result<PgCategoricalSrf, String> {
    let (path, res, crs, nodata, bbox) = args.parse_for(grid)?;
    PgCategoricalSrf::open_with(grid, &path, res, crs, nodata, bbox, args.output_policy()?)
        .map_err(|e| e.to_string())
}

fn next_categorical(srf: &mut PgCategoricalSrf) -> Result<Option<RowText>, String> {
    srf.next_row()
        .map(|row| row.map(categorical_values))
        .map_err(|e| e.to_string())
}

#[no_mangle]
pub extern "C" fn pg_finfo_pg_h3_raster_continuous_aggregate() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `h3_raster_continuous_aggregate(text, int4, text, float8, text) -> SETOF record`
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_h3_raster_continuous_aggregate(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: forwards the function manager's valid `fcinfo` for this SRF, declared as
    // returning a composite, to `run_srf`.
    unsafe {
        run_srf(fcinfo, open_continuous, next_continuous, |s| {
            s.transform_failures()
        })
    }
}

#[no_mangle]
pub extern "C" fn pg_finfo_pg_h3_raster_categorical_aggregate() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `h3_raster_categorical_aggregate(text, int4, text, float8, text) -> SETOF record`
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_h3_raster_categorical_aggregate(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: forwards the function manager's valid `fcinfo` for this SRF, declared as
    // returning a composite, to `run_srf`.
    unsafe {
        run_srf(fcinfo, open_categorical, next_categorical, |s| {
            s.transform_failures()
        })
    }
}

/// Defines one aggregate SRF entry point (and its `pg_finfo_*` record).
macro_rules! grid_srf_v1 {
    ($(#[$doc:meta])* $finfo:ident, $name:ident, |$args:ident| $open:expr, $next:expr) => {
        #[no_mangle]
        pub extern "C" fn $finfo() -> *const Pg_finfo_record {
            &PG_FINFO_V1
        }

        $(#[$doc])*
        ///
        /// # Safety
        /// Called by the PostgreSQL function manager with a valid `fcinfo`.
        #[no_mangle]
        pub unsafe extern "C" fn $name(fcinfo: pg_func_call_info) -> Datum {
            // SAFETY: forwards the function manager's valid `fcinfo` for this SRF,
            // declared as returning a composite, to `run_srf`.
            unsafe { run_srf(fcinfo, |$args| $open, $next, |s| s.transform_failures()) }
        }
    };
}

grid_srf_v1!(
    /// `a5_raster_continuous_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_a5_raster_continuous_aggregate,
    pg_a5_raster_continuous_aggregate,
    |args| open_continuous_for(GridKind::A5, args),
    next_continuous
);
grid_srf_v1!(
    /// `a5_raster_categorical_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_a5_raster_categorical_aggregate,
    pg_a5_raster_categorical_aggregate,
    |args| open_categorical_for(GridKind::A5, args),
    next_categorical
);

grid_srf_v1!(
    /// `s2_raster_continuous_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_s2_raster_continuous_aggregate,
    pg_s2_raster_continuous_aggregate,
    |args| open_continuous_for(GridKind::S2, args),
    next_continuous
);
grid_srf_v1!(
    /// `s2_raster_categorical_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_s2_raster_categorical_aggregate,
    pg_s2_raster_categorical_aggregate,
    |args| open_categorical_for(GridKind::S2, args),
    next_categorical
);

grid_srf_v1!(
    /// `healpix_raster_continuous_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_healpix_raster_continuous_aggregate,
    pg_healpix_raster_continuous_aggregate,
    |args| open_continuous_for(GridKind::Healpix, args),
    next_continuous
);
grid_srf_v1!(
    /// `healpix_raster_categorical_aggregate(text, int4, text, float8, text) -> SETOF record`
    pg_finfo_pg_healpix_raster_categorical_aggregate,
    pg_healpix_raster_categorical_aggregate,
    |args| open_categorical_for(GridKind::Healpix, args),
    next_categorical
);

fn open_ground_area(
    grid: GridKind,
    categorical: bool,
    args: &SrfArgs<'_>,
) -> Result<PgGroundAreaSrf, String> {
    let (path, res, source_crs, nodata, bbox) = args.parse_for(grid)?;
    let options = PgGroundAreaOptions {
        source_crs,
        nodata,
        bbox,
        transfer: args.transfer()?,
        valid_coverage_threshold: args.valid_coverage_threshold(),
        decimals: args.decimals()?,
    };
    PgGroundAreaSrf::open(grid, categorical, &path, res, options).map_err(|e| e.to_string())
}

fn next_ground_area(srf: &mut PgGroundAreaSrf) -> Result<Option<RowText>, String> {
    let text = |value| {
        Some(match value {
            PgValue::Int(v) => v.to_string(),
            PgValue::Float(v) => float_text(v),
            PgValue::Text(v) => v,
            PgValue::Bytes(v) => bytea_text(&v),
        })
    };
    srf.next_row()
        .map(|row| row.map(|values| values.into_iter().map(text).collect()))
        .map_err(|e| e.to_string())
}

grid_srf_v1!(
    /// `h3_raster_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_h3_raster_ground_area,
    pg_h3_raster_ground_area,
    |args| open_ground_area(GridKind::H3, false, args),
    next_ground_area
);

grid_srf_v1!(
    /// `h3_raster_categorical_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_h3_raster_categorical_ground_area,
    pg_h3_raster_categorical_ground_area,
    |args| open_ground_area(GridKind::H3, true, args),
    next_ground_area
);

grid_srf_v1!(
    /// `a5_raster_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_a5_raster_ground_area,
    pg_a5_raster_ground_area,
    |args| open_ground_area(GridKind::A5, false, args),
    next_ground_area
);

grid_srf_v1!(
    /// `a5_raster_categorical_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_a5_raster_categorical_ground_area,
    pg_a5_raster_categorical_ground_area,
    |args| open_ground_area(GridKind::A5, true, args),
    next_ground_area
);

grid_srf_v1!(
    /// `s2_raster_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_s2_raster_ground_area,
    pg_s2_raster_ground_area,
    |args| open_ground_area(GridKind::S2, false, args),
    next_ground_area
);

grid_srf_v1!(
    /// `s2_raster_categorical_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_s2_raster_categorical_ground_area,
    pg_s2_raster_categorical_ground_area,
    |args| open_ground_area(GridKind::S2, true, args),
    next_ground_area
);

grid_srf_v1!(
    /// `healpix_raster_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_healpix_raster_ground_area,
    pg_healpix_raster_ground_area,
    |args| open_ground_area(GridKind::Healpix, false, args),
    next_ground_area
);

grid_srf_v1!(
    /// `healpix_raster_categorical_ground_area(text, int4, text, float8, text, text, float8, int4) ->
    /// SETOF record`
    pg_finfo_pg_healpix_raster_categorical_ground_area,
    pg_healpix_raster_categorical_ground_area,
    |args| open_ground_area(GridKind::Healpix, true, args),
    next_ground_area
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_text_encodings() {
        assert_eq!(float_text(f64::NAN), "NaN");
        assert_eq!(float_text(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(float_text(1.5), "1.5");
        assert_eq!(bytea_text(&[0x01, 0xab]), "\\x01ab");
    }

    #[test]
    fn test_srf_args_validation() {
        let base = SrfArgs {
            raster_path: Some(b"a.tif"),
            h3_res: None,
            source_crs: None,
            nodata: None,
            bbox: None,
            nodata_policy: None,
            emit_nodata_value: None,
            decimals: None,
        };
        let (path, res, ..) = base.parse().unwrap();
        assert_eq!((path.as_str(), res), ("a.tif", vec![8]));

        assert!(SrfArgs {
            h3_res: Some(16),
            ..base_clone(&base)
        }
        .parse()
        .is_err());
        assert!(SrfArgs {
            bbox: Some(b"1,2,3"),
            ..base_clone(&base)
        }
        .parse()
        .is_err());
        assert!(SrfArgs {
            raster_path: None,
            ..base_clone(&base)
        }
        .parse()
        .is_err());
    }

    fn base_clone<'a>(a: &SrfArgs<'a>) -> SrfArgs<'a> {
        SrfArgs {
            raster_path: a.raster_path,
            h3_res: a.h3_res,
            source_crs: a.source_crs,
            nodata: a.nodata,
            bbox: a.bbox,
            nodata_policy: a.nodata_policy,
            emit_nodata_value: a.emit_nodata_value,
            decimals: a.decimals,
        }
    }
}
