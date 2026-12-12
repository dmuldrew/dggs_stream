//! C-ABI stay-point detection (`stay_points`).

use std::ffi::c_char;

use dggs_stream_core::error::DggsStreamError;
use dggs_stream_core::stays::{find_stays, StayParams, Times};

/// C-ABI: find the stays of `n` fixes laid out track after track (see
/// `dggs_stream_core::stays::find_stays`). Times are `time_int` if it is non-null, else
/// `time_float`. `track_start[i]` is non-zero where row `i` starts a track. A negative
/// or NaN `max_gap` means none.
///
/// Writes each stay's first and last row to `out_first` and `out_last`, and returns the
/// number of stays. With `keep_pending`, writes each pending range's first row and end
/// (exclusive) to `out_pending_first` and `out_pending_end` and their number to
/// `out_pending_count`. Returns `-1` with `out_err` set on invalid input.
///
/// # Safety
/// `lon`, `lat`, `track_start` and the non-null one of `time_int` / `time_float` must
/// point to `n` readable values; `out_first`, `out_last`, `out_pending_first` and
/// `out_pending_end` to `n` writable values when `n > 0` (the pending buffers are only
/// written when `keep_pending != 0`); `out_pending_count` must be null or writable;
/// `out_err` must be null or a writable `char **`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn dggs_stream_py_stays(
    n: usize,
    lon: *const f64,
    lat: *const f64,
    time_int: *const i64,
    time_float: *const f64,
    track_start: *const u8,
    radius_m: f64,
    min_duration: f64,
    max_gap: f64,
    keep_pending: i32,
    out_first: *mut u64,
    out_last: *mut u64,
    out_pending_first: *mut u64,
    out_pending_end: *mut u64,
    out_pending_count: *mut u64,
    out_err: *mut *mut c_char,
) -> i64 {
    // SAFETY: every non-null pointer covers `n` values (or one, for the count) and `out_err`
    // is null or a writable `char **` (caller contract); empty input reads nothing.
    unsafe {
        crate::ffi::ffi_call("stays", out_err, || {
            let check_non_null = |is_null: bool, name: &str| {
                if n > 0 && is_null {
                    Err(DggsStreamError::InvalidParameter(format!(
                        "stays: '{name}' pointer is NULL"
                    )))
                } else {
                    Ok(())
                }
            };
            check_non_null(lon.is_null(), "lon")?;
            check_non_null(lat.is_null(), "lat")?;
            check_non_null(track_start.is_null(), "track_start")?;
            if time_int.is_null() {
                check_non_null(time_float.is_null(), "time_float")?;
            }
            let slice = |p: *const f64| {
                if n == 0 {
                    &[][..]
                } else {
                    std::slice::from_raw_parts(p, n)
                }
            };
            let (lon, lat) = (slice(lon), slice(lat));
            let time = if !time_int.is_null() {
                Times::Int(if n == 0 {
                    &[]
                } else {
                    std::slice::from_raw_parts(time_int, n)
                })
            } else {
                Times::Float(slice(time_float))
            };
            let starts: Vec<bool> = if n == 0 {
                Vec::new()
            } else {
                std::slice::from_raw_parts(track_start, n)
                    .iter()
                    .map(|&b| b != 0)
                    .collect()
            };
            let params = StayParams {
                radius_m,
                min_duration,
                max_gap: (max_gap >= 0.0).then_some(max_gap),
            };
            let stays = find_stays(lon, lat, time, &starts, params, keep_pending != 0)?;
            if !stays.ranges.is_empty() && (out_first.is_null() || out_last.is_null()) {
                return Err(DggsStreamError::InvalidParameter(
                    "stays: output range pointers are NULL".into(),
                ));
            }
            if !stays.pending.is_empty()
                && (out_pending_first.is_null() || out_pending_end.is_null())
            {
                return Err(DggsStreamError::InvalidParameter(
                    "stays: pending output pointers are NULL".into(),
                ));
            }
            for (k, &(first, last)) in stays.ranges.iter().enumerate() {
                *out_first.add(k) = first as u64;
                *out_last.add(k) = last as u64;
            }
            for (k, &(first, end)) in stays.pending.iter().enumerate() {
                *out_pending_first.add(k) = first as u64;
                *out_pending_end.add(k) = end as u64;
            }
            if !out_pending_count.is_null() {
                *out_pending_count = stays.pending.len() as u64;
            }
            Ok(stays.ranges.len() as i64)
        })
        .unwrap_or(-1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;

    #[test]
    fn null_pointer_safety_in_stays_ffi() {
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: FFI null-pointer check test; `&mut err` is valid and NULL inputs are rejected.
        let rc = unsafe {
            dggs_stream_py_stays(
                2,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                50.0,
                10.0,
                -1.0,
                0,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                &mut err,
            )
        };
        assert_eq!(rc, -1);
        assert!(!err.is_null());
        // SAFETY: `err` was allocated by `dggs_stream_py_stays` and is freed once.
        unsafe { crate::dggs_stream_py_free_string(err) };

        // `keep_pending = 0` allows NULL `out_pending_*` pointers, even with `n = 0`.
        let mut err2: *mut c_char = ptr::null_mut();
        // SAFETY: `n = 0` empty input with valid `&mut err2` out-pointer.
        let rc2 = unsafe {
            dggs_stream_py_stays(
                0,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                50.0,
                10.0,
                -1.0,
                0,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                &mut err2,
            )
        };
        assert_eq!(rc2, 0);
        assert!(err2.is_null());
    }
}
