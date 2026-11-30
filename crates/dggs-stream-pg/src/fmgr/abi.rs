//! Raw PostgreSQL server ABI declarations and call/memory/error primitives.
//!
//! Everything here is internal to `fmgr`; public entry points live in the scalar and
//! SRF modules. The safety comments document the backend-thread, memory-lifetime, and
//! longjmp contracts that the entry points rely on.

use std::ffi::{c_char, c_int, c_short, c_void};
use std::ptr;

use dggs_stream_core::error::safe_panic_payload_to_string;

use crate::{pg_func_call_info, Datum, NullableDatum, Oid};

const fn parse_u32(s: &str) -> u32 {
    let b = s.as_bytes();
    let mut i = 0;
    let mut v = 0u32;
    while i < b.len() {
        v = v * 10 + (b[i] - b'0') as u32;
        i += 1;
    }
    v
}

pub(super) const PG_MAJOR: c_int = parse_u32(env!("DGGS_STREAM_PG_MAJOR")) as c_int;
const ERROR_LEVEL: c_int = parse_u32(env!("DGGS_STREAM_PG_ERROR_LEVEL")) as c_int;

// =============================================================================
// Server ABI (fmgr / funcapi / memory contexts / elog)
// =============================================================================

#[repr(C)]
pub(super) struct FmgrInfo {
    pub(super) fn_addr: *mut c_void,
    pub(super) fn_oid: Oid,
    pub(super) fn_nargs: c_short,
    pub(super) fn_strict: bool,
    pub(super) fn_retset: bool,
    pub(super) fn_stats: u8,
    pub(super) fn_extra: *mut c_void,
    pub(super) fn_mcxt: *mut c_void,
    pub(super) fn_expr: *mut c_void,
}

#[repr(C)]
pub(super) struct ReturnSetInfo {
    pub(super) node_tag: c_int,
    pub(super) econtext: *mut c_void,
    pub(super) expected_desc: *mut c_void,
    pub(super) allowed_modes: c_int,
    pub(super) return_mode: c_int,
    pub(super) is_done: c_int,
    pub(super) set_result: *mut c_void,
    pub(super) set_desc: *mut c_void,
}

#[repr(C)]
pub(super) struct FuncCallContext {
    pub(super) call_cntr: u64,
    pub(super) max_calls: u64,
    pub(super) user_fctx: *mut c_void,
    pub(super) attinmeta: *mut c_void,
    pub(super) multi_call_memory_ctx: *mut c_void,
    pub(super) tuple_desc: *mut c_void,
}

#[repr(C)]
pub(super) struct HeapTupleData {
    pub(super) t_len: u32,
    pub(super) t_self: [u16; 3],
    pub(super) t_table_oid: Oid,
    pub(super) t_data: *mut c_void,
}

#[repr(C)]
pub(super) struct MemoryContextCallback {
    pub(super) func: Option<unsafe extern "C" fn(arg: *mut c_void)>,
    pub(super) arg: *mut c_void,
    pub(super) next: *mut MemoryContextCallback,
}

/// `WARNING` elevel (elog.h); unchanged across the supported majors (13–18).
const WARNING_LEVEL: c_int = 19;
pub(super) const EXPR_MULTIPLE_RESULT: c_int = 1;
pub(super) const EXPR_END_RESULT: c_int = 2;
pub(super) const TYPEFUNC_COMPOSITE: c_int = 1;
pub(super) const TYPEFUNC_COMPOSITE_DOMAIN: c_int = 2;

extern "C" {
    pub(super) static mut CurrentMemoryContext: *mut c_void;

    pub(super) fn palloc(size: usize) -> *mut c_void;
    pub(super) fn pg_detoast_datum_packed(datum: *mut c_void) -> *mut c_void;

    fn errstart(elevel: c_int, domain: *const c_char) -> bool;
    fn errmsg(fmt: *const c_char, ...) -> c_int;
    fn errfinish(filename: *const c_char, lineno: c_int, funcname: *const c_char);

    pub(super) fn init_MultiFuncCall(fcinfo: pg_func_call_info) -> *mut FuncCallContext;
    pub(super) fn per_MultiFuncCall(fcinfo: pg_func_call_info) -> *mut FuncCallContext;
    pub(super) fn end_MultiFuncCall(fcinfo: pg_func_call_info, funcctx: *mut FuncCallContext);
    pub(super) fn get_call_result_type(
        fcinfo: pg_func_call_info,
        result_type_id: *mut Oid,
        result_tuple_desc: *mut *mut c_void,
    ) -> c_int;
    pub(super) fn TupleDescGetAttInMetadata(tupdesc: *mut c_void) -> *mut c_void;
    pub(super) fn BuildTupleFromCStrings(
        attinmeta: *mut c_void,
        values: *mut *mut c_char,
    ) -> *mut HeapTupleData;
    pub(super) fn HeapTupleHeaderGetDatum(tuple: *mut c_void) -> Datum;
    pub(super) fn MemoryContextRegisterResetCallback(
        context: *mut c_void,
        cb: *mut MemoryContextCallback,
    );
}

/// Copy `s` into a NUL-terminated `palloc`'d string (interior NULs are dropped).
///
/// # Safety
/// Must be called inside a backend function call. `palloc` may longjmp on out-of-memory,
/// skipping destructors of the caller's live values.
pub(super) unsafe fn pstrdup(s: &str) -> *mut c_char {
    // SAFETY: `palloc` either returns `len + 1` writable bytes in `CurrentMemoryContext` or
    // longjmps (ERROR on out-of-memory), never null; at most `len` non-NUL bytes plus the
    // terminator are written. The longjmp would skip destructors of the caller's live
    // values, which the caller must tolerate (see the module docs).
    unsafe {
        let bytes = s.as_bytes();
        let out = palloc(bytes.len() + 1) as *mut u8;
        let mut n = 0;
        for &b in bytes.iter().filter(|&&b| b != 0) {
            *out.add(n) = b;
            n += 1;
        }
        *out.add(n) = 0;
        out as *mut c_char
    }
}

/// `ereport(ERROR, errmsg("%s", msg))`. Never returns: the server longjmps out.
///
/// # Safety
/// No live values with destructors may exist in calling Rust frames.
pub(super) unsafe fn raise_error(msg: *const c_char) -> ! {
    // SAFETY: `errstart`/`errmsg`/`errfinish` are the backend's `ereport` sequence, called
    // in order on the backend thread; `msg` is a NUL-terminated string that survives the
    // longjmp (palloc'd or static, caller contract), formatted through a constant `%s`.
    // Skipping Rust frames is sound because the caller guarantees none has pending
    // destructors.
    unsafe {
        if errstart(ERROR_LEVEL, ptr::null()) {
            errmsg(c"%s".as_ptr(), msg);
            errfinish(c"dggs_stream_pg".as_ptr(), line!() as c_int, ptr::null());
        }
        // errstart never declines ERROR and errfinish never returns from it.
        std::process::abort()
    }
}

/// `ereport(WARNING, errmsg("%s", msg))`. Returns normally, but `errfinish` may
/// longjmp on a pending query cancel.
///
/// # Safety
/// No live values with destructors may exist in calling Rust frames.
pub(super) unsafe fn raise_warning(msg: *const c_char) {
    // SAFETY: the backend's `ereport` sequence on the backend thread, as in
    // `raise_error`; `msg` is a NUL-terminated string that outlives the call, formatted
    // through a constant `%s`. A cancel longjmp from `errfinish` skips only frames
    // without pending destructors (caller contract).
    unsafe {
        if errstart(WARNING_LEVEL, ptr::null()) {
            errmsg(c"%s".as_ptr(), msg);
            errfinish(c"dggs_stream_pg".as_ptr(), line!() as c_int, ptr::null());
        }
    }
}

/// The `WARNING` text for valid samples dropped by failed coordinate transforms.
pub fn transform_failure_warning(failures: u64) -> String {
    format!(
        "dggs_stream: {failures} valid sample(s) were dropped because their coordinate \
         transform failed or fell outside the valid latitude/longitude range; check source_crs"
    )
}

/// Run `f`, turning errors and panics into a `palloc`'d message for [`raise_error`].
pub(super) fn guarded<T>(f: impl FnOnce() -> Result<T, String>) -> Result<T, *mut c_char> {
    let msg = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(Ok(v)) => return Ok(v),
        Ok(Err(m)) => m,
        Err(payload) => format!(
            "dggs_stream panicked: {}",
            safe_panic_payload_to_string(payload)
        ),
    };
    // SAFETY: called from a backend function call, so `palloc` is usable. `pstrdup`
    // only longjmps on out-of-memory, which would leak `msg` (see `pstrdup`).
    Err(unsafe { pstrdup(&msg) })
}

/// # Safety
/// `fcinfo` must be the valid call info of the current function call.
#[inline]
pub(super) unsafe fn arg(fcinfo: pg_func_call_info, idx: usize) -> Option<Datum> {
    // SAFETY: `fcinfo` is a valid call info (caller contract). The header fields are always
    // allocated, and slot `idx` is read through a raw pointer, not a reference to the
    // 8-slot array, only after checking `idx < nargs`, so it stays within the server's
    // `SizeForFunctionCallInfo(nargs)` allocation.
    unsafe {
        if idx >= (*fcinfo).nargs.max(0) as usize {
            return None;
        }
        // Index through a raw pointer: the server allocates only `nargs` slots.
        let slot = ptr::addr_of!((*fcinfo).args)
            .cast::<NullableDatum>()
            .add(idx)
            .read();
        if slot.isnull {
            None
        } else {
            Some(slot.value)
        }
    }
}

/// # Safety
/// `fcinfo` must be the valid call info of the current function call.
#[inline]
pub(super) unsafe fn return_null(fcinfo: pg_func_call_info) -> Datum {
    // SAFETY: `fcinfo` is a valid call info (caller contract), and `isnull` lies in its
    // always-allocated header.
    unsafe {
        ptr::addr_of_mut!((*fcinfo).isnull).write(true);
        0
    }
}

/// Borrow the payload of a `text`/`bytea` argument (detoasting it if needed).
///
/// # Safety
/// `fcinfo` must be the valid call info of the current call, argument `idx` must be
/// `text`/`bytea`, and the returned slice must not outlive the call.
pub(super) unsafe fn arg_str<'a>(fcinfo: pg_func_call_info, idx: usize) -> Option<&'a [u8]> {
    // SAFETY: `fcinfo` is valid and argument `idx` is `text`/`bytea` (caller contract), so
    // a non-null Datum is a varlena pointer. `pg_detoast_datum_packed` returns it unchanged
    // or as a palloc'd, decompressed copy in `CurrentMemoryContext`, so the result is never
    // a TOAST pointer or compressed. A 1-byte header (low bit set) or an uncompressed
    // 4-byte header, read unaligned because packed values need not be aligned, gives the
    // total length including the header, and the payload follows it. The memory lives at
    // least until the current call returns, which bounds how long callers may keep the
    // slice.
    unsafe {
        let datum = arg(fcinfo, idx)?;
        let p = pg_detoast_datum_packed(datum as *mut c_void) as *const u8;
        let first = *p;
        if first & 0x01 == 0x01 {
            // 1-byte header: total length (including the header byte) in the upper 7 bits.
            let total = (first >> 1) as usize;
            Some(std::slice::from_raw_parts(
                p.add(1),
                total.saturating_sub(1),
            ))
        } else {
            let header = (p as *const u32).read_unaligned();
            let total = ((header >> 2) & 0x3FFF_FFFF) as usize;
            Some(std::slice::from_raw_parts(
                p.add(4),
                total.saturating_sub(4),
            ))
        }
    }
}

/// Build a `palloc`'d varlena (`text`/`bytea`) Datum from `bytes`.
///
/// # Safety
/// Must be called inside a backend function call. `palloc` may longjmp on out-of-memory.
pub(super) unsafe fn varlena_datum(bytes: &[u8]) -> Datum {
    // SAFETY: `palloc(total)` returns `total` writable, MAXALIGN'd bytes in
    // `CurrentMemoryContext` (or longjmps on out-of-memory, never null). We write a 4-byte
    // uncompressed little-endian header (`VARSIZE << 2`) and copy the payload right after
    // it from a separate Rust slice, so the regions don't overlap. Payloads are tiny (H3
    // hex or WKB), far below the 1 GB varlena limit.
    unsafe {
        let total = bytes.len() + 4;
        let p = palloc(total) as *mut u8;
        (p as *mut u32).write_unaligned((total as u32) << 2);
        ptr::copy_nonoverlapping(bytes.as_ptr(), p.add(4), bytes.len());
        p as Datum
    }
}
