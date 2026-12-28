//! Aggregate functions whose state is a Rust value built from a group's rows.
//!
//! [`RowState`] says what a row adds, how two states merge and how the result is written;
//! [`register`] turns one into a DuckDB aggregate with any number of overloads.

use std::ffi::{c_char, c_void};

use crate::error::Result;
use crate::ffi::duckdb_c::*;
use crate::ffi::to_c_string;
use crate::functions::partition_functions::{agg_guard, state_size};

/// A flat input column's data and validity.
pub(super) struct Column {
    data: *const c_void,
    validity: *mut u64,
}

impl Column {
    /// # Safety
    /// `input` must be a live, flat data chunk with a column `k`.
    pub(super) unsafe fn of(input: duckdb_data_chunk, k: usize) -> Self {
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
    pub(super) unsafe fn valid(&self, row: usize) -> bool {
        // SAFETY: caller contract; a null validity mask means every row is valid.
        unsafe { duckdb_validity_is_valid(self.validity, row as idx_t) }
    }

    /// # Safety
    /// The column must hold `T`s and `row` be below the chunk's size.
    pub(super) unsafe fn get<T: Copy>(&self, row: usize) -> T {
        // SAFETY: caller contract.
        unsafe { *(self.data as *const T).add(row) }
    }

    /// # Safety
    /// The column must be VARCHAR and `row` below the chunk's size; the string borrows
    /// the chunk.
    pub(super) unsafe fn str<'a>(&self, row: usize) -> &'a str {
        // SAFETY: caller contract.
        unsafe { (*(self.data as *const duckdb_string_t).add(row)).as_str() }
    }
}

/// What one group's rows add up to.
pub(super) trait RowState: Clone {
    /// The number of fields of a `STRUCT` result; 0 for any other.
    const STRUCT_FIELDS: usize = 0;

    /// The state a row alone makes, or `None` for a row that adds nothing.
    ///
    /// # Safety
    /// `columns` must be the flat columns of the registered signature and `row` below
    /// their length.
    unsafe fn read(columns: &[Column], row: usize) -> Result<Option<Self>>;

    /// Add `other` to this state.
    fn merge(&mut self, other: Self) -> Result<()>;

    /// Write the result to row `row` of `result`.
    ///
    /// # Safety
    /// `result` must be the live result vector, of the registered type, with capacity
    /// above `row`.
    unsafe fn write(&self, result: duckdb_vector, row: idx_t) -> Result<()>;
}

/// The pointer slot DuckDB allocates for each group's state.
type Slot<S> = *mut *mut S;

unsafe extern "C" fn init(_info: duckdb_function_info, state: duckdb_aggregate_state) {
    // SAFETY: `state` points to `state_size` (one pointer) writable bytes owned by DuckDB.
    unsafe { *(state as *mut *mut c_void) = std::ptr::null_mut() };
}

unsafe extern "C" fn destroy<S: RowState>(states: *mut duckdb_aggregate_state, count: idx_t) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for i in 0..count as usize {
            // SAFETY: `states` holds `count` initialized slots; each non-null pointer is a
            // `Box<S>` we own, freed here exactly once (combine copies, so no two slots
            // share a box).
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

/// Add `value` to the state in `slot`.
///
/// # Safety
/// `slot` must be an initialized slot: null or a box this aggregate owns.
unsafe fn absorb<S: RowState>(slot: Slot<S>, value: S) -> Result<()> {
    // SAFETY: caller contract.
    unsafe {
        match (*slot).as_mut() {
            Some(state) => state.merge(value),
            None => {
                *slot = Box::into_raw(Box::new(value));
                Ok(())
            }
        }
    }
}

unsafe extern "C" fn update<S: RowState>(
    info: duckdb_function_info,
    input: duckdb_data_chunk,
    states: *mut duckdb_aggregate_state,
) {
    // SAFETY: DuckDB passes a live, flat input chunk typed as registered and one
    // initialized state slot per row.
    unsafe {
        agg_guard(info, || {
            let rows = duckdb_data_chunk_get_size(input) as usize;
            let columns: Vec<Column> = (0..duckdb_data_chunk_get_column_count(input) as usize)
                .map(|k| Column::of(input, k))
                .collect();
            for row in 0..rows {
                if let Some(value) = S::read(&columns, row)? {
                    absorb(*states.add(row) as Slot<S>, value)?;
                }
            }
            Ok(())
        });
    }
}

/// Merge each source state into its target, leaving the source as it is: a window's
/// segment tree reads a source again (and it is freed by [`destroy`]).
unsafe extern "C" fn combine<S: RowState>(
    info: duckdb_function_info,
    source: *mut duckdb_aggregate_state,
    target: *mut duckdb_aggregate_state,
    count: idx_t,
) {
    // SAFETY: both arrays hold `count` initialized slots, each null or a box this
    // aggregate owns; a source box is only read here.
    unsafe {
        agg_guard(info, || {
            for i in 0..count as usize {
                if let Some(from) = (*(*source.add(i) as Slot<S>)).as_ref() {
                    absorb(*target.add(i) as Slot<S>, from.clone())?;
                }
            }
            Ok(())
        });
    }
}

unsafe extern "C" fn finalize<S: RowState>(
    info: duckdb_function_info,
    source: *mut duckdb_aggregate_state,
    result: duckdb_vector,
    count: idx_t,
    offset: idx_t,
) {
    // SAFETY: `result` is the live result vector, typed as registered, with capacity for
    // rows `offset..offset + count`; `source` holds `count` initialized slots.
    unsafe {
        agg_guard(info, || {
            for i in 0..count as usize {
                let row = offset + i as idx_t;
                match (*(*source.add(i) as Slot<S>)).as_ref() {
                    Some(state) => state.write(result, row)?,
                    None => {
                        duckdb_vector_set_row_invalid(result, row);
                        // A NULL struct does not make its fields NULL.
                        for k in 0..S::STRUCT_FIELDS {
                            let field = duckdb_struct_vector_get_child(result, k as idx_t);
                            duckdb_vector_set_row_invalid(field, row);
                        }
                    }
                }
            }
            Ok(())
        });
    }
}

/// A result type to build: a scalar, or structs in a list.
pub(super) enum ResultType<'a> {
    Scalar(duckdb_type),
    Struct(&'a [(&'a str, duckdb_type)]),
    StructList(&'a [(&'a str, duckdb_type)]),
}

impl ResultType<'_> {
    /// The logical type, to destroy after use.
    unsafe fn create(&self) -> duckdb_logical_type {
        // SAFETY: each intermediate type is destroyed once, after DuckDB copied it; names
        // are NUL-terminated and outlive the call.
        unsafe {
            let fields = match self {
                Self::Scalar(t) => return duckdb_create_logical_type(*t),
                Self::Struct(fields) | Self::StructList(fields) => fields,
            };
            let mut types: Vec<duckdb_logical_type> = fields
                .iter()
                .map(|(_, t)| duckdb_create_logical_type(*t))
                .collect();
            let names: Vec<_> = fields.iter().map(|(n, _)| to_c_string(n)).collect();
            let mut name_ptrs: Vec<*const c_char> = names.iter().map(|n| n.as_ptr()).collect();
            let mut entry = duckdb_create_struct_type(
                types.as_mut_ptr(),
                name_ptrs.as_mut_ptr(),
                types.len() as idx_t,
            );
            for t in &mut types {
                duckdb_destroy_logical_type(t);
            }
            if matches!(self, Self::Struct(_)) {
                return entry;
            }
            let list = duckdb_create_list_type(entry);
            duckdb_destroy_logical_type(&mut entry);
            list
        }
    }
}

/// One signature of an aggregate function.
pub(super) struct Overload {
    parameters: Vec<duckdb_type>,
    add: unsafe fn(duckdb_aggregate_function),
    result: duckdb_logical_type,
}

impl Overload {
    /// An overload taking `parameters` whose state is `S`.
    pub(super) fn new<S: RowState>(parameters: &[duckdb_type], result: &ResultType<'_>) -> Self {
        /// # Safety
        /// `f` must be a live aggregate function.
        unsafe fn add<S: RowState>(f: duckdb_aggregate_function) {
            // SAFETY: caller contract.
            unsafe {
                duckdb_aggregate_function_set_functions(
                    f,
                    Some(state_size),
                    Some(init),
                    Some(update::<S>),
                    Some(combine::<S>),
                    Some(finalize::<S>),
                );
                duckdb_aggregate_function_set_destructor(f, Some(destroy::<S>));
            }
        }
        Self {
            parameters: parameters.to_vec(),
            add: add::<S>,
            // SAFETY: called while the extension's API is loaded; `Drop` destroys it.
            result: unsafe { result.create() },
        }
    }
}

impl Drop for Overload {
    fn drop(&mut self) {
        // SAFETY: created in `new`, destroyed once.
        unsafe { duckdb_destroy_logical_type(&mut self.result) };
    }
}

/// Register the aggregate `name` with `overloads`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub(super) unsafe fn register(
    con: duckdb_connection,
    name: &str,
    overloads: &[Overload],
) -> std::result::Result<(), String> {
    // SAFETY: `con` is live (caller contract). Types, functions and the set are destroyed
    // once, after DuckDB copied them; `fn_name` outlives the calls.
    unsafe {
        let fn_name = to_c_string(name);
        let mut set = duckdb_create_aggregate_function_set(fn_name.as_ptr());
        let mut ok = true;
        for overload in overloads {
            let mut f = duckdb_create_aggregate_function();
            duckdb_aggregate_function_set_name(f, fn_name.as_ptr());
            for &t in &overload.parameters {
                let mut t = duckdb_create_logical_type(t);
                duckdb_aggregate_function_add_parameter(f, t);
                duckdb_destroy_logical_type(&mut t);
            }
            duckdb_aggregate_function_set_return_type(f, overload.result);
            (overload.add)(f);
            ok &= duckdb_add_aggregate_function_to_set(set, f) == DuckDBState::Success;
            duckdb_destroy_aggregate_function(&mut f);
        }
        ok = ok && duckdb_register_aggregate_function_set(con, set) == DuckDBState::Success;
        duckdb_destroy_aggregate_function_set(&mut set);
        if ok {
            Ok(())
        } else {
            Err(format!("Failed to register {name}"))
        }
    }
}

/// Write `text` to row `row` of a VARCHAR vector.
///
/// # Safety
/// `v` must be a live VARCHAR result vector with capacity above `row`.
pub(super) unsafe fn put_text(v: duckdb_vector, row: idx_t, text: &str) {
    // SAFETY: caller contract; DuckDB copies the bytes.
    unsafe {
        duckdb_vector_assign_string_element_len(
            v,
            row,
            text.as_ptr() as *const c_char,
            text.len() as idx_t,
        );
    }
}

/// Append `len` structs to a list vector as row `row`, returning the struct's child vectors
/// and the first new entry's index in them.
///
/// # Safety
/// `result` must be a live `STRUCT(...)[]` result vector of `fields` fields with capacity
/// above `row`.
pub(super) unsafe fn append_structs(
    result: duckdb_vector,
    row: idx_t,
    len: usize,
    fields: usize,
) -> Result<(Vec<duckdb_vector>, usize)> {
    // SAFETY: caller contract; the children are fetched after the reserve that may move
    // their buffers.
    unsafe {
        let start = duckdb_list_vector_get_size(result);
        let total = start + len as idx_t;
        if duckdb_list_vector_reserve(result, total) != DuckDBState::Success {
            return Err(crate::error::DggsStreamError::InvalidParameter(
                "failed to reserve list storage".into(),
            ));
        }
        duckdb_list_vector_set_size(result, total);
        *(duckdb_vector_get_data(result) as *mut duckdb_list_entry).add(row as usize) =
            duckdb_list_entry {
                offset: start,
                length: len as u64,
            };
        let entry = duckdb_list_vector_get_child(result);
        let children = (0..fields)
            .map(|k| duckdb_struct_vector_get_child(entry, k as idx_t))
            .collect();
        Ok((children, start as usize))
    }
}
