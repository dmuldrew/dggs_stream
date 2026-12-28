//! Grid-generic scalar functions: `cell_to_lat(cell [, grid])` and friends, named like
//! the Python helpers (`dggs_stream.cell_to_lat(cell, grid=...)`).
//!
//! Each takes the grid as an optional trailing `VARCHAR` (H3 when left out) and runs the
//! per-grid kernel behind `{grid}_to_lat` etc. The kernels read their arguments by
//! position, so the trailing grid column is simply not read by them. One call names one
//! grid: every non-NULL row of the grid argument must agree (a constant, in practice), and
//! a row whose grid is NULL returns NULL.

use crate::ffi::duckdb_c::*;
use crate::ffi::{ffi_scalar_guard, to_c_string};
use crate::functions::scalar::*;
use crate::grid::GridKind;

/// A per-grid scalar kernel, as registered for `{grid}_...`.
pub(crate) type Kernel =
    unsafe extern "C" fn(duckdb_function_info, duckdb_data_chunk, duckdb_vector);

/// The kernel of each grid, indexed by `GridKind as usize`.
pub(crate) type PerGrid = [Kernel; 4];

/// Every instantiation of a const-generic kernel, in `GridKind` order.
macro_rules! per_grid {
    ($kernel:ident) => {
        [
            $kernel::<{ GridKind::H3 as u8 }> as Kernel,
            $kernel::<{ GridKind::A5 as u8 }> as Kernel,
            $kernel::<{ GridKind::S2 as u8 }> as Kernel,
            $kernel::<{ GridKind::Healpix as u8 }> as Kernel,
        ]
    };
}

/// The grid that every non-NULL row of column `col` names, `Ok(None)` when every row is
/// NULL, or the error message for an unknown or mixed grid.
///
/// # Safety
/// `input` must be a live, flat data chunk whose column `col` is VARCHAR.
unsafe fn uniform_grid(input: duckdb_data_chunk, col: idx_t) -> Result<Option<GridKind>, String> {
    // SAFETY: live chunk with a VARCHAR column `col` (caller contract); the data and
    // validity buffers hold `count` rows, and each borrowed string is used in the loop only.
    unsafe {
        let count = duckdb_data_chunk_get_size(input);
        let vector = duckdb_data_chunk_get_vector(input, col);
        if vector.is_null() {
            return Ok(None);
        }
        let data = duckdb_vector_get_data(vector) as *const duckdb_string_t;
        let validity = duckdb_vector_get_validity(vector);
        let mut found: Option<GridKind> = None;
        for i in 0..count {
            if !duckdb_validity_is_valid(validity, i) {
                continue;
            }
            let name = (*data.add(i as usize)).as_str();
            let grid = GridKind::parse(name).ok_or_else(|| {
                format!("unknown grid '{name}': expected 'h3', 'a5', 's2' or 'healpix'")
            })?;
            match found {
                Some(seen) if seen != grid => {
                    return Err(format!(
                        "one call takes one grid, but its rows name '{seen}' and '{grid}'"
                    ))
                }
                _ => found = Some(grid),
            }
        }
        Ok(found)
    }
}

/// Run the kernel of the grid named by column `grid_col`, then make NULL the rows whose
/// grid is NULL.
///
/// # Safety
/// The handles must be those DuckDB passes to a scalar callback whose column `grid_col`
/// is VARCHAR and whose other columns and result are typed as each kernel expects.
pub(crate) unsafe fn dispatch(
    info: duckdb_function_info,
    input: duckdb_data_chunk,
    output: duckdb_vector,
    grid_col: idx_t,
    kernels: &PerGrid,
) {
    // SAFETY: live handles typed per the caller contract; each kernel has the contract of
    // this callback minus the grid column, which it does not read.
    unsafe {
        if input.is_null() || output.is_null() {
            return;
        }
        let grid = match uniform_grid(input, grid_col) {
            Ok(grid) => grid,
            Err(message) => {
                let message = to_c_string(&message);
                duckdb_scalar_function_set_error(info, message.as_ptr());
                return;
            }
        };
        // All-NULL grids still run a kernel so list outputs get well-formed entries.
        kernels[grid.unwrap_or_default() as usize](info, input, output);
        let count = duckdb_data_chunk_get_size(input);
        let vector = duckdb_data_chunk_get_vector(input, grid_col);
        let validity = duckdb_vector_get_validity(vector);
        for i in 0..count {
            if !duckdb_validity_is_valid(validity, i) {
                duckdb_vector_set_row_invalid(output, i);
            }
        }
    }
}

/// Declare `extern "C"` callbacks that dispatch on a trailing grid column.
macro_rules! generic_scalars {
    ($($(#[$doc:meta])* $name:ident: $kernels:expr, grid column $col:expr;)+) => {
        $(
            $(#[$doc])*
            ///
            /// # Safety
            /// `info`, `input` and `output` must be the handles DuckDB passes to this
            /// scalar callback, typed as registered.
            pub unsafe extern "C" fn $name(
                info: duckdb_function_info,
                input: duckdb_data_chunk,
                output: duckdb_vector,
            ) {
                // SAFETY: forwarded with the same contract; the grid is column `$col`.
                unsafe {
                    ffi_scalar_guard(info, || dispatch(info, input, output, $col, &$kernels));
                }
            }
        )+
    };
}

/// The same non-generic kernel for every grid (cell strings do not depend on the grid).
const fn every_grid(kernel: Kernel) -> PerGrid {
    [kernel; 4]
}

generic_scalars! {
    /// `cell_to_string(UBIGINT, VARCHAR) -> VARCHAR`.
    generic_cell_to_string: every_grid(scalar_h3_to_string as Kernel), grid column 1;
    /// `string_to_cell(VARCHAR, VARCHAR) -> UBIGINT`.
    generic_string_to_cell: every_grid(scalar_string_to_h3 as Kernel), grid column 1;
    /// `cell_to_lat(UBIGINT, VARCHAR) -> DOUBLE`.
    generic_cell_to_lat: per_grid!(scalar_grid_to_lat), grid column 1;
    /// `cell_to_lng(UBIGINT, VARCHAR) -> DOUBLE`.
    generic_cell_to_lng: per_grid!(scalar_grid_to_lng), grid column 1;
    /// `cell_resolution(UBIGINT, VARCHAR) -> BIGINT`.
    generic_cell_resolution: per_grid!(scalar_grid_get_resolution), grid column 1;
    /// `cell_is_valid(UBIGINT, VARCHAR) -> BOOLEAN`.
    generic_cell_is_valid_u64: per_grid!(scalar_grid_is_valid_u64), grid column 1;
    /// `cell_is_valid(VARCHAR, VARCHAR) -> BOOLEAN`.
    generic_cell_is_valid_str: per_grid!(scalar_grid_is_valid_str), grid column 1;
    /// `cell_to_wkb` / `cell_to_geometry(UBIGINT, VARCHAR)`.
    generic_cell_to_wkb_u64: per_grid!(scalar_grid_to_wkb_u64), grid column 1;
    /// `cell_to_wkb` / `cell_to_geometry(VARCHAR, VARCHAR)`.
    generic_cell_to_wkb_str: per_grid!(scalar_grid_to_wkb_str), grid column 1;
    /// `cell_to_parent(UBIGINT, BIGINT, VARCHAR) -> UBIGINT`.
    generic_cell_to_parent_u64: per_grid!(scalar_grid_cell_to_parent_u64), grid column 2;
    /// `cell_to_parent(VARCHAR, BIGINT, VARCHAR) -> VARCHAR`.
    generic_cell_to_parent_str: per_grid!(scalar_grid_cell_to_parent_str), grid column 2;
    /// `lonlat_to_cell(DOUBLE, DOUBLE, BIGINT, VARCHAR) -> UBIGINT`.
    generic_lonlat_to_cell: per_grid!(scalar_grid_lonlat_to_cell), grid column 3;
    /// `polygon_to_cells(geometry, BIGINT, VARCHAR containment, VARCHAR) -> UBIGINT[]`.
    generic_polygon_to_cells: per_grid!(scalar_grid_polygon_to_cells_mode), grid column 3;
}
