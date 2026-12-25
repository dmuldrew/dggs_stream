//! C-ABI track interpolation (`track_cells`).

use std::ffi::c_char;
use std::ptr;

use dggs_stream_core::columnar::ArrowArrayStream;
use dggs_stream_core::error::DggsStreamError;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::tracks::{track_visits, visits_batch, visits_schema, Times, TrackParams};

use crate::ffi::{ffi_call, opt_cstr};

/// C-ABI: the cells `n` fixes pass through, laid out track after track, each in time order
/// (see `dggs_stream_core::tracks::track_visits`). Times are `time_int` if it is non-null,
/// else `time_float`; `ticks` says that integer times are a clock's ticks.
/// `track_start[i]` is non-zero where row `i` starts a track. `max_gap` is in the times'
/// unit, negative or NaN for none; `step` is in meters, zero for the default.
///
/// Returns a stream (free with `dggs_stream_py_free_arrow_stream`) of one batch of the
/// visits in track and time order, with the columns of
/// `dggs_stream_core::tracks::visits_schema`. Returns null with `out_err` set on invalid
/// input.
///
/// # Safety
/// `lon`, `lat`, `track_start` and the non-null one of `time_int` / `time_float` must
/// point to `n` readable values (any may be null when `n` is 0); `grid` must be null or
/// NUL-terminated; `out_err` must be null or a writable `char **`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn dggs_stream_py_tracks(
    n: usize,
    lon: *const f64,
    lat: *const f64,
    time_int: *const i64,
    time_float: *const f64,
    ticks: i32,
    track_start: *const u8,
    grid: *const c_char,
    resolution: u8,
    max_gap: f64,
    step: f64,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: every non-null pointer covers `n` values and `out_err` is null or a writable
    // `char **` (caller contract); empty input reads nothing.
    unsafe {
        ffi_call("tracks", out_err, || {
            let invalid = |message: String| Err(DggsStreamError::InvalidParameter(message));
            let null = [
                (lon.is_null(), "lon"),
                (lat.is_null(), "lat"),
                (time_int.is_null() && time_float.is_null(), "time"),
                (track_start.is_null(), "track_start"),
            ];
            if let Some((_, name)) = null.iter().find(|(is_null, _)| n > 0 && *is_null) {
                return invalid(format!("tracks: '{name}' pointer is NULL"));
            }
            let grid = match opt_cstr(grid) {
                None => GridKind::H3,
                Some(name) => match GridKind::parse(&name) {
                    Some(grid) => grid,
                    None => return invalid(format!("tracks: unknown grid '{name}'")),
                },
            };
            let floats = |p: *const f64| match n {
                0 => &[][..],
                _ => std::slice::from_raw_parts(p, n),
            };
            let time = match (time_int.is_null(), n) {
                (false, 0) => Times::Int(&[]),
                (false, _) => Times::Int(std::slice::from_raw_parts(time_int, n)),
                (true, _) => Times::Float(floats(time_float)),
            };
            let starts: Vec<bool> = match n {
                0 => Vec::new(),
                _ => std::slice::from_raw_parts(track_start, n)
                    .iter()
                    .map(|&b| b != 0)
                    .collect(),
            };
            let params = TrackParams {
                grid,
                resolution,
                max_gap: (max_gap >= 0.0).then_some(max_gap),
                step: (step != 0.0).then_some(step),
            };
            let ticks = ticks != 0 && matches!(time, Times::Int(_));
            let visits = track_visits(floats(lon), floats(lat), time, &starts, &params)?;
            let batch = visits_batch(grid, &visits, time, ticks)?;
            Ok(Box::into_raw(Box::new(ArrowArrayStream::from_iterator(
                visits_schema(grid, ticks),
                std::iter::once(Ok(batch)),
            ))))
        })
        .unwrap_or(ptr::null_mut())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_pointers_and_unknown_grids_are_refused() {
        let run = |n: usize, grid: &std::ffi::CStr| {
            let mut err: *mut c_char = ptr::null_mut();
            // SAFETY: null inputs are refused before they are read, or not read when `n`
            // is 0; `&mut err` is valid.
            let out = unsafe {
                dggs_stream_py_tracks(
                    n,
                    ptr::null(),
                    ptr::null(),
                    ptr::null(),
                    ptr::null(),
                    0,
                    ptr::null(),
                    grid.as_ptr(),
                    5,
                    -1.0,
                    0.0,
                    &mut err,
                )
            };
            let failed = !err.is_null();
            // SAFETY: both are null or were returned by the call, and are freed once.
            unsafe {
                crate::dggs_stream_py_free_string(err);
                crate::dggs_stream_py_free_arrow_stream(out);
            }
            assert_eq!(out.is_null(), failed);
            failed
        };
        assert!(run(2, c"h3"));
        assert!(run(0, c"square"));
        assert!(!run(0, c"h3"));
    }
}
