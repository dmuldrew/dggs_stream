//! Arrow C Data Interface array representation, buffers, and ownership.
//!
//! This module owns `ArrowArray` export/import, physical buffer packing, histogram
//! arrays, release callbacks, and validation of foreign buffer layouts.

use std::ffi::c_void;
use std::ptr;
use std::sync::Arc;

use crate::columnar::{ArrowDataType, ColumnArray, ColumnSchema, HistogramColumn, RecordBatch};
use crate::encoding::fast_hex_u64;
use crate::error::{DggsStreamError, Result};

/// Official Apache Arrow C Data Interface `ArrowArray` struct (`#[repr(C)]`).
#[repr(C)]
pub struct ArrowArray {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut ArrowArray,
    pub dictionary: *mut ArrowArray,
    pub release: Option<unsafe extern "C" fn(array: *mut ArrowArray)>,
    pub private_data: *mut c_void,
}

// SAFETY: an `ArrowArray` we produce owns its buffers through
// `ArrayPrivateData` (plain `Vec`s and boxed children, none thread-affine), and
// the C Data Interface allows moving an array across threads and releasing it
// from any of them. Imported arrays are only read, never mutated, through it.
unsafe impl Send for ArrowArray {}

#[allow(dead_code)]
enum OwnedArrowBuffer {
    U8(Vec<u8>),
    U64(Vec<u64>),
    I64(Vec<i64>),
    F64(Vec<f64>),
    I32(Vec<i32>),
}

struct ArrayPrivateData {
    _owned_buffers: Vec<OwnedArrowBuffer>,
    buffer_ptrs: Vec<*const c_void>,
    children_vec: Vec<*mut ArrowArray>,
}

/// # Safety
/// `array` must be null or point to a live `ArrowArray` built by
/// [`ArrowArray::from_column_array`] / [`ArrowArray::from_record_batch`].
pub(super) unsafe extern "C" fn release_arrow_array(array: *mut ArrowArray) {
    if array.is_null() {
        return;
    }
    // SAFETY: non-null and, per this callback's contract, a live `ArrowArray`
    // that nobody else is accessing while it is being released.
    let a = unsafe { &mut *array };
    if a.release.is_none() {
        return;
    }
    if !a.private_data.is_null() {
        // SAFETY: `release` is still set, so `private_data` is the pointer we
        // produced with `Box::into_raw(Box<ArrayPrivateData>)` and has not been
        // freed yet; it is nulled below so it can't be freed twice.
        let mut priv_data = unsafe { Box::from_raw(a.private_data as *mut ArrayPrivateData) };
        for child_ptr in priv_data.children_vec.drain(..) {
            if !child_ptr.is_null() {
                // SAFETY: each child came from `Box::into_raw(Box<ArrowArray>)` in
                // `from_record_batch` and is owned solely by this parent, so it is
                // live here and is freed exactly once by the `Box::from_raw` below.
                unsafe {
                    if let Some(rel) = (*child_ptr).release {
                        rel(child_ptr);
                    }
                    drop(Box::from_raw(child_ptr));
                }
            }
        }
        a.private_data = ptr::null_mut();
    }
    a.release = None;
}

/// Pack a boolean slice into an LSB-first Arrow bitmap.
fn pack_bits(bits: &[bool]) -> Vec<u8> {
    let n_bytes = bits.len().div_ceil(8);
    let mut out = vec![0u8; n_bytes];
    for (i, &b) in bits.iter().enumerate() {
        if b {
            out[i / 8] |= 1u8 << (i % 8);
        }
    }
    out
}

/// Pack variable-width values into Arrow `i32` offsets and a contiguous data buffer,
/// dropping each value once copied.
fn pack_var_width(
    values: impl Iterator<Item = Vec<u8>>,
    len: usize,
    total_bytes: usize,
) -> (Vec<i32>, Vec<u8>) {
    let mut offsets = Vec::with_capacity(len + 1);
    let mut data = Vec::with_capacity(total_bytes.max(1));
    offsets.push(0i32);
    for v in values {
        data.extend_from_slice(&v);
        offsets.push(data.len() as i32);
    }
    (offsets, data)
}

/// Unpack an LSB-first Arrow bitmap of length `len`.
///
/// # Safety
/// `ptr` must be null or valid for reads of `(offset + len).div_ceil(8)` bytes.
unsafe fn unpack_bits(ptr: *const u8, offset: usize, len: usize) -> Vec<bool> {
    if ptr.is_null() {
        return vec![true; len];
    }
    let n_bytes = (offset + len).div_ceil(8);
    // SAFETY: the caller guarantees `ptr` is readable for `n_bytes`; `u8` has no
    // alignment requirement and the bytes are not mutated while borrowed.
    let bytes = unsafe { std::slice::from_raw_parts(ptr, n_bytes) };
    let mut out = Vec::with_capacity(len);
    for i in offset..offset + len {
        let bit = (bytes[i / 8] >> (i % 8)) & 1 != 0;
        out.push(bit);
    }
    out
}

/// Copy `len` fixed-width values starting at logical index `start`.
///
/// # Safety
/// `ptr` must be null or aligned for `T` and valid for reads of `start + len`
/// elements.
unsafe fn read_values<T: Copy>(ptr: *const T, start: usize, len: usize) -> Vec<T> {
    if len == 0 || ptr.is_null() {
        return Vec::new();
    }
    // SAFETY: the caller guarantees `ptr` is `T`-aligned (the C Data Interface
    // requires buffers to be aligned for their element type) and readable for
    // `start + len` elements, so `[start, start + len)` is in bounds.
    unsafe { std::slice::from_raw_parts(ptr.add(start), len).to_vec() }
}

/// Copy `len` rows from logical row `start` of a histogram list array.
///
/// # Safety
/// `list` must be a live, valid list-of-struct `ArrowArray` whose schema
/// the schema-level histogram layout check accepted, with at least `start + len` rows.
unsafe fn import_histogram(
    list: &ArrowArray,
    binned: bool,
    start: usize,
    len: usize,
) -> Result<HistogramColumn> {
    let invalid =
        |what: &str| DggsStreamError::InvalidParameter(format!("ArrowArray histogram {what}"));
    let mut column = HistogramColumn::new(binned);
    if len == 0 {
        return Ok(column);
    }
    let fields = if binned { 3 } else { 2 };
    if list.n_children != 1 || list.children.is_null() {
        return Err(invalid("has no item array"));
    }
    // SAFETY: `buffers` has at least 2 entries (checked by the caller); entry 1 is the
    // offsets buffer of a list.
    let off_ptr = unsafe { *list.buffers.add(1) } as *const i32;
    if off_ptr.is_null() {
        return Err(invalid("has no offsets"));
    }
    // SAFETY: a list of at least `start + len` rows stores `start + len + 1` aligned
    // offsets.
    let offsets = unsafe { std::slice::from_raw_parts(off_ptr.add(start), len + 1) };
    if offsets[0] < 0 || offsets.windows(2).any(|w| w[0] > w[1]) {
        return Err(invalid("offsets are not monotonically non-decreasing"));
    }
    let (first, last) = (offsets[0] as usize, offsets[len] as usize);
    // SAFETY: a valid list's `children` holds its one live item array.
    let item = unsafe { (*list.children).as_ref() }.ok_or_else(|| invalid("has no item array"))?;
    if item.n_children != fields || item.children.is_null() {
        return Err(invalid("has the wrong entry fields"));
    }
    let item_offset = item.offset.max(0) as usize;
    if (item.length.max(0) as usize) < last {
        return Err(invalid("offsets exceed its entries"));
    }
    // The values of entry field `index`, rows `first..last` of the struct.
    let values = |index: usize| -> Result<*const c_void> {
        // SAFETY: `children` holds `n_children` live pointers; `index < n_children`.
        let field = unsafe { (*item.children.add(index)).as_ref() }
            .ok_or_else(|| invalid("has a null entry field"))?;
        if field.n_buffers < 2 || field.buffers.is_null() {
            return Err(invalid("entry field has no values"));
        }
        let field_offset = field.offset.max(0) as usize + item_offset;
        if (field.length.max(0) as usize) < item_offset + last {
            return Err(invalid("entry field is shorter than its struct"));
        }
        // SAFETY: `buffers` has at least 2 entries; entry 1 holds the 8-byte values,
        // of which `field_offset + first` precede the ones wanted (length check above).
        Ok(
            unsafe { (*field.buffers.add(1) as *const u64).add(field_offset + first) }
                as *const c_void,
        )
    };
    let count = last - first;
    // SAFETY: each pointer from `values` is aligned for 8-byte values and readable for
    // `count` of them (length checks in `values`).
    unsafe {
        if binned {
            column.lower = read_values(values(0)? as *const f64, 0, count);
            column.upper = read_values(values(1)? as *const f64, 0, count);
            column.weights = read_values(values(2)? as *const f64, 0, count);
        } else {
            column.classes = read_values(values(0)? as *const i64, 0, count);
            column.weights = read_values(values(1)? as *const f64, 0, count);
        }
    }
    if column.weights.len() != count {
        return Err(invalid("entry field has no values"));
    }
    column.offsets = offsets.iter().map(|&o| o - first as i32).collect();
    Ok(column)
}

/// Borrow `len` variable-length values (Utf8/Binary layout) starting at logical index `start`.
/// Offsets are absolute positions into the data buffer, so slicing only shifts the offsets window.
///
/// # Safety
/// `off_ptr` must be null or `i32`-aligned and valid for reads of `start + len + 1`
/// offsets; `data_ptr` must be valid for reads up to the largest offset read. Both
/// buffers must outlive `'a` and stay unmodified for it.
unsafe fn read_var_len<'a>(
    off_ptr: *const i32,
    data_ptr: *const u8,
    start: usize,
    len: usize,
) -> Result<Vec<&'a [u8]>> {
    if len == 0 || off_ptr.is_null() {
        return Ok(Vec::new());
    }
    // SAFETY: per the caller contract the offsets buffer is aligned and holds at
    // least `start + len + 1` entries (Arrow stores `length + 1` offsets).
    let offsets = unsafe { std::slice::from_raw_parts(off_ptr.add(start), len + 1) };
    // A foreign producer can hand us offsets that are negative or not
    // monotonically non-decreasing; either would panic (or read out of order)
    // in the per-row slices below, so validate instead of trusting the layout.
    if offsets[0] < 0 || offsets[..len].iter().zip(&offsets[1..]).any(|(a, b)| a > b) {
        return Err(DggsStreamError::InvalidParameter(
            "ArrowArray variable-length offsets are not monotonically non-decreasing".into(),
        ));
    }
    let total_bytes = offsets[len] as usize;
    if total_bytes > 0 && data_ptr.is_null() {
        return Err(DggsStreamError::InvalidParameter(
            "ArrowArray variable-length column has data offsets but a null data buffer".into(),
        ));
    }
    let bytes = if total_bytes == 0 {
        &[][..]
    } else {
        // SAFETY: `offsets[len]` is the end of the last visible value, which the
        // caller guarantees is within the data buffer; it lives for `'a`.
        unsafe { std::slice::from_raw_parts(data_ptr, total_bytes) }
    };
    Ok((0..len)
        .map(|r| &bytes[offsets[r] as usize..offsets[r + 1] as usize])
        .collect())
}

impl ArrowArray {
    /// Create an empty/released `ArrowArray` (used to signal end-of-stream in `ArrowArrayStream`).
    pub const fn empty() -> Self {
        Self {
            length: 0,
            null_count: 0,
            offset: 0,
            n_buffers: 0,
            n_children: 0,
            buffers: ptr::null_mut(),
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    /// Construct a leaf `ArrowArray` from a [`ColumnArray`], taking ownership of its buffers.
    /// Fixed-width columns are handed to the consumer without copying; variable-width columns
    /// are packed into offsets + data, freeing each source value as it is copied.
    pub fn from_column_array(col: ColumnArray) -> Self {
        let col = match col {
            ColumnArray::Histogram(column) => return Self::from_histogram(column),
            other => other,
        };
        let len = col.len();
        let null_count = col.null_count();
        let mut owned_buffers = Vec::with_capacity(3);
        let mut buffer_ptrs = Vec::with_capacity(3);

        // Buffer 0: Validity bitmap (NULL if null_count == 0 per Arrow C Data Interface spec)
        match col.validity() {
            Some(val) if null_count > 0 => {
                let bitmap = pack_bits(val);
                buffer_ptrs.push(bitmap.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::U8(bitmap));
            }
            _ => buffer_ptrs.push(ptr::null()),
        }

        // Remaining buffers depend on physical layout. Moving a Vec does not move its heap
        // allocation, so pointers taken before the move stay valid.
        match col {
            ColumnArray::UInt64 { values, .. } => {
                buffer_ptrs.push(values.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::U64(values));
            }
            ColumnArray::Int64 { values, .. } => {
                buffer_ptrs.push(values.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::I64(values));
            }
            ColumnArray::UInt8 { values, .. } => {
                buffer_ptrs.push(values.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::U8(values));
            }
            ColumnArray::Float64 { values, .. } => {
                buffer_ptrs.push(values.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::F64(values));
            }
            ColumnArray::Boolean { values, .. } => {
                let packed = pack_bits(&values);
                buffer_ptrs.push(packed.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::U8(packed));
            }
            ColumnArray::Utf8 { values, .. } => {
                let total_bytes: usize = values.iter().map(|s| s.len()).sum();
                let (offsets, data) =
                    pack_var_width(values.into_iter().map(String::into_bytes), len, total_bytes);
                buffer_ptrs.push(offsets.as_ptr() as *const c_void);
                buffer_ptrs.push(data.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::I32(offsets));
                owned_buffers.push(OwnedArrowBuffer::U8(data));
            }
            ColumnArray::CellHex(cells) => {
                let mut offsets = Vec::with_capacity(len + 1);
                let mut data = Vec::with_capacity(len.max(1) * 16);
                offsets.push(0i32);
                for cell in cells {
                    data.extend_from_slice(fast_hex_u64(cell, &mut [0; 16]));
                    offsets.push(
                        i32::try_from(data.len()).expect("Arrow Utf8 buffer exceeds i32::MAX"),
                    );
                }
                // Coarse cells of some grids have short ids; do not hold 16 bytes for each.
                data.shrink_to_fit();
                buffer_ptrs.push(offsets.as_ptr() as *const c_void);
                buffer_ptrs.push(data.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::I32(offsets));
                owned_buffers.push(OwnedArrowBuffer::U8(data));
            }
            ColumnArray::Binary { values, .. } => {
                let total_bytes: usize = values.iter().map(|b| b.len()).sum();
                let (offsets, data) = pack_var_width(values.into_iter(), len, total_bytes);
                buffer_ptrs.push(offsets.as_ptr() as *const c_void);
                buffer_ptrs.push(data.as_ptr() as *const c_void);
                owned_buffers.push(OwnedArrowBuffer::I32(offsets));
                owned_buffers.push(OwnedArrowBuffer::U8(data));
            }
            ColumnArray::Histogram(_) => unreachable!("handled above"),
        }

        let n_buffers = buffer_ptrs.len() as i64;
        let mut priv_box = Box::new(ArrayPrivateData {
            _owned_buffers: owned_buffers,
            buffer_ptrs,
            children_vec: Vec::new(),
        });
        let buffers_ptr = priv_box.buffer_ptrs.as_mut_ptr();

        Self {
            length: len as i64,
            null_count: null_count as i64,
            offset: 0,
            n_buffers,
            n_children: 0,
            buffers: buffers_ptr,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: Some(release_arrow_array),
            private_data: Box::into_raw(priv_box) as *mut c_void,
        }
    }

    /// A list array of structs from a [`HistogramColumn`]: the list holds the
    /// offsets, its struct child the entry columns.
    fn from_histogram(column: HistogramColumn) -> Self {
        let rows = column.len();
        let entries = column.weights.len();
        let f64s = |values: Vec<f64>| {
            Self::from_column_array(ColumnArray::Float64 {
                values,
                validity: None,
            })
        };
        let fields = if column.binned {
            vec![f64s(column.lower), f64s(column.upper), f64s(column.weights)]
        } else {
            vec![
                Self::from_column_array(ColumnArray::Int64 {
                    values: column.classes,
                    validity: None,
                }),
                f64s(column.weights),
            ]
        };
        let item = Self::nested(entries, vec![ptr::null()], Vec::new(), fields);
        let offsets = column.offsets;
        let buffers = vec![ptr::null(), offsets.as_ptr() as *const c_void];
        Self::nested(
            rows,
            buffers,
            vec![OwnedArrowBuffer::I32(offsets)],
            vec![item],
        )
    }

    /// Construct a top-level struct `ArrowArray` from a [`RecordBatch`], taking ownership
    /// of its column buffers.
    pub fn from_record_batch(batch: RecordBatch) -> Self {
        let num_rows = batch.num_rows;
        let children = batch
            .columns
            .into_iter()
            .map(Self::from_column_array)
            .collect();
        // Struct arrays have 1 buffer: the null bitmap (NULL: a batch has no null rows).
        Self::nested(num_rows, vec![ptr::null()], Vec::new(), children)
    }

    /// An array node without nulls that owns `children` and the buffers behind
    /// `buffer_ptrs`.
    fn nested(
        length: usize,
        buffer_ptrs: Vec<*const c_void>,
        owned_buffers: Vec<OwnedArrowBuffer>,
        children: Vec<ArrowArray>,
    ) -> Self {
        let num_rows = length;
        let n_buffers = buffer_ptrs.len() as i64;
        let mut children_vec: Vec<*mut ArrowArray> = children
            .into_iter()
            .map(|c| Box::into_raw(Box::new(c)))
            .collect();
        let n_children = children_vec.len() as i64;
        let children_ptr = if children_vec.is_empty() {
            ptr::null_mut()
        } else {
            children_vec.as_mut_ptr()
        };

        let mut priv_box = Box::new(ArrayPrivateData {
            _owned_buffers: owned_buffers,
            buffer_ptrs,
            children_vec,
        });
        let buffers_ptr = priv_box.buffer_ptrs.as_mut_ptr();

        Self {
            length: num_rows as i64,
            null_count: 0,
            offset: 0,
            n_buffers,
            n_children,
            buffers: buffers_ptr,
            children: children_ptr,
            dictionary: ptr::null_mut(),
            release: Some(release_arrow_array),
            private_data: Box::into_raw(priv_box) as *mut c_void,
        }
    }

    /// Import an `ArrowArray` into a [`RecordBatch`] given its [`ColumnSchema`].
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArray` matching `schema`.
    pub unsafe fn to_record_batch(&self, schema: Arc<ColumnSchema>) -> Result<RecordBatch> {
        if self.release.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowArray is already released".into(),
            ));
        }
        if self.n_children as usize != schema.fields.len() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "ArrowArray n_children ({}) != schema field count ({})",
                self.n_children,
                schema.fields.len()
            )));
        }
        let num_rows = self.length.max(0) as usize;
        let parent_offset = self.offset.max(0) as usize;
        let mut columns = Vec::with_capacity(schema.fields.len());

        if self.n_children > 0 && self.children.is_null() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowArray has children but a null children array".into(),
            ));
        }
        for (i, field) in schema.fields.iter().enumerate() {
            // SAFETY: `children` is non-null and holds `n_children` entries (valid
            // array, caller contract); `i < n_children` was checked above.
            let child_ptr = unsafe { *self.children.add(i) };
            if child_ptr.is_null() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Null child pointer {i} in ArrowArray"
                )));
            }
            // SAFETY: non-null child of a valid array, owned by `self` and not
            // released while `self` is borrowed.
            let child = unsafe { &*child_ptr };
            let expected_buffers = match field.data_type {
                ArrowDataType::Utf8 | ArrowDataType::Binary => 3,
                _ => 2,
            };
            if child.n_buffers < expected_buffers || child.buffers.is_null() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "ArrowArray child {i} has {} buffers, expected {expected_buffers}",
                    child.n_buffers
                )));
            }
            // A struct's offset applies to its children on top of their own offsets, and the
            // struct's length bounds how many child rows are visible.
            let start = child.offset.max(0) as usize + parent_offset;
            let len = num_rows;
            if (child.length.max(0) as usize) < parent_offset + len {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "ArrowArray child {i} length ({}) is shorter than parent offset + length ({})",
                    child.length,
                    parent_offset + len
                )));
            }
            // `null_count == -1` means the count was not computed, so the bitmap must be read.
            let validity = if child.null_count != 0 {
                // SAFETY: `buffers` is non-null with at least 2 entries (checked
                // above); entry 0 is the validity bitmap.
                let bmp_ptr = unsafe { *child.buffers } as *const u8;
                if bmp_ptr.is_null() {
                    None
                } else {
                    // SAFETY: a non-null validity bitmap covers the child's
                    // `offset + length` slots, and `start + len` is within that
                    // (length check above).
                    Some(unsafe { unpack_bits(bmp_ptr, start, len) })
                }
            } else {
                None
            };

            // SAFETY: for every buffer read below, `buffers` holds at least
            // `expected_buffers` entries (checked above) laid out per the Arrow
            // C Data Interface for `field.data_type`, i.e. buffer 1 holds values
            // (or offsets) aligned for their type and buffer 2 the var-width data,
            // each covering the child's `offset + length` slots, which bounds
            // `start + len`. The caller guarantees the array matches `schema` and
            // stays alive and unmodified for the duration of this call; values
            // are copied out before returning.
            let col = unsafe {
                match field.data_type {
                    ArrowDataType::UInt64 => ColumnArray::UInt64 {
                        values: read_values(*child.buffers.add(1) as *const u64, start, len),
                        validity,
                    },
                    ArrowDataType::Int64 => ColumnArray::Int64 {
                        values: read_values(*child.buffers.add(1) as *const i64, start, len),
                        validity,
                    },
                    ArrowDataType::UInt8 => ColumnArray::UInt8 {
                        values: read_values(*child.buffers.add(1) as *const u8, start, len),
                        validity,
                    },
                    ArrowDataType::Float64 => ColumnArray::Float64 {
                        values: read_values(*child.buffers.add(1) as *const f64, start, len),
                        validity,
                    },
                    ArrowDataType::Boolean => {
                        let data_ptr = *child.buffers.add(1) as *const u8;
                        let values = unpack_bits(data_ptr, start, len);
                        ColumnArray::Boolean { values, validity }
                    }
                    ArrowDataType::Utf8 => {
                        let values = read_var_len(
                            *child.buffers.add(1) as *const i32,
                            *child.buffers.add(2) as *const u8,
                            start,
                            len,
                        )?
                        .into_iter()
                        .map(|b| std::str::from_utf8(b).unwrap_or_default().to_owned())
                        .collect();
                        ColumnArray::Utf8 { values, validity }
                    }
                    ArrowDataType::Binary => {
                        let values = read_var_len(
                            *child.buffers.add(1) as *const i32,
                            *child.buffers.add(2) as *const u8,
                            start,
                            len,
                        )?
                        .into_iter()
                        .map(<[u8]>::to_vec)
                        .collect();
                        ColumnArray::Binary { values, validity }
                    }
                    ArrowDataType::ValueHistogram | ArrowDataType::BinHistogram => {
                        ColumnArray::Histogram(import_histogram(
                            child,
                            field.data_type == ArrowDataType::BinHistogram,
                            start,
                            len,
                        )?)
                    }
                }
            };
            columns.push(col);
        }

        Ok(RecordBatch {
            schema,
            columns,
            num_rows,
        })
    }
}

impl Drop for ArrowArray {
    fn drop(&mut self) {
        if let Some(rel) = self.release {
            // SAFETY: a set `release` means `self` is a live, unreleased array and
            // `rel` is the producer's callback for it; we own it, so this is the
            // single release the C Data Interface requires.
            unsafe { rel(self) };
        }
    }
}
