//! PostgreSQL `text`/`bytea` scalar entry points for every grid.

use dggs_stream_core::encoding::{
    cell_index_to_wkb, h3_index_to_wkb, parse_hex_u64, WkbBuf, WKB_BUF_LEN,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::scalar_ops::{
    grid_is_valid_str, h3_is_valid_str, h3_to_string, try_string_to_h3,
};

use crate::{pg_func_call_info, Datum, Pg_finfo_record, PG_FINFO_V1};

use super::abi::{arg, arg_str, guarded, raise_error, return_null, varlena_datum};

// =============================================================================
// text / bytea scalar functions
// =============================================================================

#[no_mangle]
pub extern "C" fn pg_finfo_pg_h3_to_string() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `h3_to_string(int8) -> text`
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_h3_to_string(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: the function manager passes a valid `fcinfo` whose arguments match the SQL
    // declaration `(int8)` (contract above). PostgreSQL errors longjmp, so every path that
    // can reach `raise_error` or `palloc` has no live Rust value with a destructor: `cell`
    // and `buf` are plain data, and `s` is dropped before `varlena_datum`.
    unsafe {
        let Some(cell) = arg(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        let hex = match guarded(|| Ok(h3_to_string(cell as u64))) {
            Ok(hex) => hex,
            Err(msg) => raise_error(msg),
        };
        let mut buf = [0u8; 16];
        match hex {
            Some(s) => {
                let n = s.len().min(16);
                buf[..n].copy_from_slice(&s.as_bytes()[..n]);
                drop(s);
                varlena_datum(&buf[..n])
            }
            None => return_null(fcinfo),
        }
    }
}

#[no_mangle]
pub extern "C" fn pg_finfo_pg_string_to_h3() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `string_to_h3(text) -> int8` (NULL when the text is not hexadecimal).
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_string_to_h3(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: the function manager passes a valid `fcinfo` whose arguments match the SQL
    // declaration `(text)` (contract above). PostgreSQL errors longjmp, so every path that
    // can reach `raise_error` or `palloc` has no live Rust value with a destructor: `text`
    // is a borrowed slice and `parsed` is consumed before the error is raised.
    unsafe {
        let text = arg_str(fcinfo, 0);
        let parsed = guarded(|| {
            Ok(text
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(try_string_to_h3))
        });
        match parsed.unwrap_or_else(|msg| raise_error(msg)) {
            Some(v) => v as i64 as Datum,
            None => return_null(fcinfo),
        }
    }
}

#[no_mangle]
pub extern "C" fn pg_finfo_pg_h3_is_valid_text() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `h3_is_valid(text) -> bool`
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_h3_is_valid_text(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: the function manager passes a valid `fcinfo` whose arguments match the SQL
    // declaration `(text)` (contract above). PostgreSQL errors longjmp, so every path that
    // can reach `raise_error` or `palloc` has no live Rust value with a destructor: `text`
    // is a borrowed slice.
    unsafe {
        let Some(text) = arg_str(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        match guarded(|| {
            Ok(std::str::from_utf8(text)
                .map(h3_is_valid_str)
                .unwrap_or(false))
        }) {
            Ok(valid) => usize::from(valid),
            Err(msg) => raise_error(msg),
        }
    }
}

#[no_mangle]
pub extern "C" fn pg_finfo_pg_h3_to_wkb() -> *const Pg_finfo_record {
    &PG_FINFO_V1
}

/// `h3_to_wkb(int8) -> bytea`
///
/// # Safety
/// Called by the PostgreSQL function manager with a valid `fcinfo`.
#[no_mangle]
pub unsafe extern "C" fn pg_h3_to_wkb(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: the function manager passes a valid `fcinfo` whose arguments match the SQL
    // declaration `(int8)` (contract above). PostgreSQL errors longjmp, so every path that
    // can reach `raise_error` or `palloc` has no live Rust value with a destructor: the WKB
    // is encoded into the stack buffer `buf`, and `varlena_datum` copies it out.
    unsafe {
        let Some(cell) = arg(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        // Encode into a stack buffer so no heap value is live if `palloc` longjmps.
        let mut buf: WkbBuf = [0u8; WKB_BUF_LEN];
        let len = match guarded(|| Ok(h3_index_to_wkb(cell as u64, &mut buf))) {
            Ok(len) => len,
            Err(msg) => raise_error(msg),
        };
        match len {
            Some(len) => varlena_datum(&buf[..len]),
            None => return_null(fcinfo),
        }
    }
}

// =============================================================================
// text / bytea scalar functions of the other grids (A5, S2, HEALPix)
//
// A cell id is the `bigint` reading of its 64 bits (see `lib.rs`); the text form is
// the unsigned hexadecimal id, so a round trip through either is lossless.
// =============================================================================

/// `{grid}_to_string(int8) -> text`: the unsigned hexadecimal id, NULL for an invalid cell.
///
/// # Safety
/// `fcinfo` must be the valid call info of a function declared `(int8) -> text`.
unsafe fn grid_to_string(fcinfo: pg_func_call_info, grid: GridKind) -> Datum {
    // SAFETY: `fcinfo` is valid with an `int8` argument (caller contract). No Rust value
    // with a destructor is live where `raise_error` or `palloc` can longjmp: the hex text
    // is written into the stack buffer `buf`.
    unsafe {
        let Some(cell) = arg(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        let cell = cell as u64;
        match guarded(|| Ok(grid.is_valid(cell))) {
            Ok(true) => {
                let mut buf = [0u8; 16];
                varlena_datum(dggs_stream_core::encoding::fast_hex_u64(cell, &mut buf))
            }
            Ok(false) => return_null(fcinfo),
            Err(msg) => raise_error(msg),
        }
    }
}

/// `string_to_{grid}(text) -> int8`: NULL when the text is not the hexadecimal id of a
/// valid cell.
///
/// # Safety
/// `fcinfo` must be the valid call info of a function declared `(text) -> int8`.
unsafe fn string_to_grid(fcinfo: pg_func_call_info, grid: GridKind) -> Datum {
    // SAFETY: `fcinfo` is valid with a `text` argument (caller contract); `text` is a
    // borrowed slice and `parsed` is consumed before any error is raised.
    unsafe {
        let text = arg_str(fcinfo, 0);
        let parsed = guarded(|| {
            Ok(text
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| parse_hex_u64(s.trim()))
                .filter(|&cell| grid.is_valid(cell)))
        });
        match parsed.unwrap_or_else(|msg| raise_error(msg)) {
            Some(cell) => cell as i64 as Datum,
            None => return_null(fcinfo),
        }
    }
}

/// `{grid}_is_valid(text) -> bool`
///
/// # Safety
/// `fcinfo` must be the valid call info of a function declared `(text) -> bool`.
unsafe fn grid_is_valid_text(fcinfo: pg_func_call_info, grid: GridKind) -> Datum {
    // SAFETY: `fcinfo` is valid with a `text` argument (caller contract); `text` is a
    // borrowed slice.
    unsafe {
        let Some(text) = arg_str(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        match guarded(|| {
            Ok(std::str::from_utf8(text)
                .map(|s| grid_is_valid_str(grid, s.trim()))
                .unwrap_or(false))
        }) {
            Ok(valid) => usize::from(valid),
            Err(msg) => raise_error(msg),
        }
    }
}

/// `{grid}_to_wkb(int8) -> bytea`: NULL for an invalid cell.
///
/// # Safety
/// `fcinfo` must be the valid call info of a function declared `(int8) -> bytea`.
unsafe fn grid_to_wkb(fcinfo: pg_func_call_info, grid: GridKind) -> Datum {
    // SAFETY: `fcinfo` is valid with an `int8` argument (caller contract). The WKB is
    // encoded into the stack buffer `buf`, so no heap value is live if `palloc` longjmps.
    unsafe {
        let Some(cell) = arg(fcinfo, 0) else {
            return return_null(fcinfo);
        };
        let mut buf: WkbBuf = [0u8; WKB_BUF_LEN];
        let len = match guarded(|| Ok(cell_index_to_wkb(grid, cell as u64, &mut buf))) {
            Ok(len) => len,
            Err(msg) => raise_error(msg),
        };
        match len {
            Some(len) => varlena_datum(&buf[..len]),
            None => return_null(fcinfo),
        }
    }
}

/// Defines one V1 entry point (and its `pg_finfo_*` record) that forwards `fcinfo`.
macro_rules! grid_text_v1 {
    ($(#[$doc:meta])* $finfo:ident, $name:ident, |$fcinfo:ident| $body:expr) => {
        #[no_mangle]
        pub extern "C" fn $finfo() -> *const Pg_finfo_record {
            &PG_FINFO_V1
        }

        $(#[$doc])*
        ///
        /// # Safety
        /// Called by the PostgreSQL function manager with a valid `fcinfo`.
        #[no_mangle]
        pub unsafe extern "C" fn $name($fcinfo: pg_func_call_info) -> Datum {
            // SAFETY: the function manager passes a valid `fcinfo` whose arguments match
            // the SQL declaration in the doc comment, as the forwarded-to function requires.
            unsafe { $body }
        }
    };
}

grid_text_v1!(
    /// `a5_to_string(int8) -> text`
    pg_finfo_pg_a5_to_string,
    pg_a5_to_string,
    |fcinfo| grid_to_string(fcinfo, GridKind::A5)
);
grid_text_v1!(
    /// `string_to_a5(text) -> int8` (NULL when the text is not a cell's hexadecimal id).
    pg_finfo_pg_string_to_a5,
    pg_string_to_a5,
    |fcinfo| string_to_grid(fcinfo, GridKind::A5)
);
grid_text_v1!(
    /// `a5_is_valid(text) -> bool`
    pg_finfo_pg_a5_is_valid_text,
    pg_a5_is_valid_text,
    |fcinfo| grid_is_valid_text(fcinfo, GridKind::A5)
);
grid_text_v1!(
    /// `a5_to_wkb(int8) -> bytea`
    pg_finfo_pg_a5_to_wkb,
    pg_a5_to_wkb,
    |fcinfo| grid_to_wkb(fcinfo, GridKind::A5)
);

grid_text_v1!(
    /// `s2_to_string(int8) -> text`
    pg_finfo_pg_s2_to_string,
    pg_s2_to_string,
    |fcinfo| grid_to_string(fcinfo, GridKind::S2)
);
grid_text_v1!(
    /// `string_to_s2(text) -> int8` (NULL when the text is not a cell's hexadecimal id).
    pg_finfo_pg_string_to_s2,
    pg_string_to_s2,
    |fcinfo| string_to_grid(fcinfo, GridKind::S2)
);
grid_text_v1!(
    /// `s2_is_valid(text) -> bool`
    pg_finfo_pg_s2_is_valid_text,
    pg_s2_is_valid_text,
    |fcinfo| grid_is_valid_text(fcinfo, GridKind::S2)
);
grid_text_v1!(
    /// `s2_to_wkb(int8) -> bytea`
    pg_finfo_pg_s2_to_wkb,
    pg_s2_to_wkb,
    |fcinfo| grid_to_wkb(fcinfo, GridKind::S2)
);

grid_text_v1!(
    /// `healpix_to_string(int8) -> text`
    pg_finfo_pg_healpix_to_string,
    pg_healpix_to_string,
    |fcinfo| grid_to_string(fcinfo, GridKind::Healpix)
);
grid_text_v1!(
    /// `string_to_healpix(text) -> int8` (NULL when the text is not a cell's hexadecimal id).
    pg_finfo_pg_string_to_healpix,
    pg_string_to_healpix,
    |fcinfo| string_to_grid(fcinfo, GridKind::Healpix)
);
grid_text_v1!(
    /// `healpix_is_valid(text) -> bool`
    pg_finfo_pg_healpix_is_valid_text,
    pg_healpix_is_valid_text,
    |fcinfo| grid_is_valid_text(fcinfo, GridKind::Healpix)
);
grid_text_v1!(
    /// `healpix_to_wkb(int8) -> bytea`
    pg_finfo_pg_healpix_to_wkb,
    pg_healpix_to_wkb,
    |fcinfo| grid_to_wkb(fcinfo, GridKind::Healpix)
);

/// `{grid}_auto_resolution(raster_path text, res_offset int4, source_crs text) -> int4`:
/// the resolution whose cells match the raster's pixel size. Raises an error for a NULL
/// or unreadable raster; a NULL offset is 0 and a NULL CRS uses the raster's own.
///
/// # Safety
/// `fcinfo` must be the valid call info of a function declared `(text, int4, text) -> int4`.
unsafe fn grid_auto_resolution(fcinfo: pg_func_call_info, grid: GridKind) -> Datum {
    // SAFETY: `fcinfo` is valid with arguments `(text, int4, text)` (caller contract).
    // The borrowed argument slices live for the call, and `resolved` is consumed by the
    // match before `raise_error` can longjmp, so no Rust value with a destructor is live.
    unsafe {
        let (path, offset, crs) = (arg_str(fcinfo, 0), arg(fcinfo, 1), arg_str(fcinfo, 2));
        let resolved = guarded(|| {
            let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
            let path = path
                .map(text)
                .filter(|s| !s.is_empty())
                .ok_or("raster_path must not be NULL or empty")?;
            let offset = offset.map_or(0, |d| (d as i32).clamp(-1000, 1000));
            let crs = crs.map(text).filter(|s| !s.is_empty());
            crate::pg_auto_resolution(grid, &path, offset, crs.as_deref())
                .map_err(|e| e.to_string())
        });
        match resolved {
            Ok(res) => usize::from(res),
            Err(msg) => raise_error(msg),
        }
    }
}

grid_text_v1!(
    /// `h3_auto_resolution(text, int4, text) -> int4`
    pg_finfo_pg_h3_auto_resolution,
    pg_h3_auto_resolution,
    |fcinfo| grid_auto_resolution(fcinfo, GridKind::H3)
);
grid_text_v1!(
    /// `a5_auto_resolution(text, int4, text) -> int4`
    pg_finfo_pg_a5_auto_resolution,
    pg_a5_auto_resolution,
    |fcinfo| grid_auto_resolution(fcinfo, GridKind::A5)
);
grid_text_v1!(
    /// `s2_auto_resolution(text, int4, text) -> int4`
    pg_finfo_pg_s2_auto_resolution,
    pg_s2_auto_resolution,
    |fcinfo| grid_auto_resolution(fcinfo, GridKind::S2)
);
grid_text_v1!(
    /// `healpix_auto_resolution(text, int4, text) -> int4`
    pg_finfo_pg_healpix_auto_resolution,
    pg_healpix_auto_resolution,
    |fcinfo| grid_auto_resolution(fcinfo, GridKind::Healpix)
);
