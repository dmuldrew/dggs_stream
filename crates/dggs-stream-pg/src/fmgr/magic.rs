//! PostgreSQL module magic block and ABI-version descriptor.

#[cfg(pg_magic = "v18")]
use std::ffi::c_char;
use std::ffi::c_int;
use std::mem::size_of;

use super::abi::PG_MAJOR;

// =============================================================================
// PG_MODULE_MAGIC
// =============================================================================

const FUNC_MAX_ARGS: c_int = 100;
const INDEX_MAX_KEYS: c_int = 32;
const NAMEDATALEN: c_int = 64;

#[cfg(any(pg_magic = "v15", pg_magic = "v18"))]
const fn abi_extra() -> [u8; 32] {
    let mut out = [0u8; 32];
    let s = b"PostgreSQL";
    let mut i = 0;
    while i < s.len() {
        out[i] = s[i];
        i += 1;
    }
    out
}

#[cfg(pg_magic = "v13")]
#[repr(C)]
pub struct Pg_magic_struct {
    len: c_int,
    version: c_int,
    funcmaxargs: c_int,
    indexmaxkeys: c_int,
    namedatalen: c_int,
    float8byval: c_int,
}

#[cfg(pg_magic = "v13")]
static PG_MAGIC: Pg_magic_struct = Pg_magic_struct {
    len: size_of::<Pg_magic_struct>() as c_int,
    version: PG_MAJOR * 100,
    funcmaxargs: FUNC_MAX_ARGS,
    indexmaxkeys: INDEX_MAX_KEYS,
    namedatalen: NAMEDATALEN,
    float8byval: 1,
};

#[cfg(pg_magic = "v15")]
#[repr(C)]
pub struct Pg_magic_struct {
    len: c_int,
    version: c_int,
    funcmaxargs: c_int,
    indexmaxkeys: c_int,
    namedatalen: c_int,
    float8byval: c_int,
    abi_extra: [u8; 32],
}

#[cfg(pg_magic = "v15")]
static PG_MAGIC: Pg_magic_struct = Pg_magic_struct {
    len: size_of::<Pg_magic_struct>() as c_int,
    version: PG_MAJOR * 100,
    funcmaxargs: FUNC_MAX_ARGS,
    indexmaxkeys: INDEX_MAX_KEYS,
    namedatalen: NAMEDATALEN,
    float8byval: 1,
    abi_extra: abi_extra(),
};

#[cfg(pg_magic = "v18")]
#[repr(C)]
struct Pg_abi_values {
    version: c_int,
    funcmaxargs: c_int,
    indexmaxkeys: c_int,
    namedatalen: c_int,
    float8byval: c_int,
    abi_extra: [u8; 32],
}

#[cfg(pg_magic = "v18")]
#[repr(C)]
pub struct Pg_magic_struct {
    len: c_int,
    abi_fields: Pg_abi_values,
    name: *const c_char,
    version: *const c_char,
}

// SAFETY: the pointers reference immutable 'static C string literals.
#[cfg(pg_magic = "v18")]
unsafe impl Sync for Pg_magic_struct {}

#[cfg(pg_magic = "v18")]
static PG_MAGIC: Pg_magic_struct = Pg_magic_struct {
    len: size_of::<Pg_magic_struct>() as c_int,
    abi_fields: Pg_abi_values {
        version: PG_MAJOR * 100,
        funcmaxargs: FUNC_MAX_ARGS,
        indexmaxkeys: INDEX_MAX_KEYS,
        namedatalen: NAMEDATALEN,
        float8byval: 1,
        abi_extra: abi_extra(),
    },
    name: c"dggs_stream".as_ptr(),
    version: c"0.10.0".as_ptr(),
};

/// `PG_MODULE_MAGIC`: lets the server verify the module was built for its ABI.
#[no_mangle]
pub extern "C" fn Pg_magic_func() -> *const Pg_magic_struct {
    &PG_MAGIC
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_magic_block_size() {
        #[cfg(pg_magic = "v13")]
        assert_eq!(size_of::<Pg_magic_struct>(), 24);
        #[cfg(pg_magic = "v15")]
        assert_eq!(size_of::<Pg_magic_struct>(), 56);
        #[cfg(pg_magic = "v18")]
        assert_eq!(size_of::<Pg_magic_struct>(), 72);
    }
}
