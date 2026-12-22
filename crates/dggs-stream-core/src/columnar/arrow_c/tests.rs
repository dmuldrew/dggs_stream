//! Unit tests for Arrow C schema, array, stream ownership, and foreign-input validation.

use std::ffi::{c_void, CStr};
use std::ptr;
use std::sync::Arc;

use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::error::DggsStreamError;

use super::array::{release_arrow_array, ArrowArray};
use super::schema::{release_arrow_schema, ArrowSchema};
use super::stream::{release_arrow_stream, ArrowArrayStream};

#[test]
fn test_arrow_c_data_and_stream_roundtrip() {
    let schema = Arc::new(ColumnSchema::new(vec![
        ColumnField::new("h3_index", ArrowDataType::UInt64, false),
        ColumnField::new("h3_hex", ArrowDataType::Utf8, false),
        ColumnField::new("stddev", ArrowDataType::Float64, true),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new("is_valid", ArrowDataType::Boolean, false),
        ColumnField::new("wkb", ArrowDataType::Binary, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ColumnArray::UInt64 {
                values: vec![0x8828308281fffff, 0x8828308283fffff],
                validity: None,
            },
            ColumnArray::Utf8 {
                values: vec!["8828308281fffff".to_string(), "8828308283fffff".to_string()],
                validity: None,
            },
            ColumnArray::Float64 {
                values: vec![0.0, 4.25],
                validity: Some(vec![false, true]),
            },
            ColumnArray::UInt8 {
                values: vec![8, 8],
                validity: None,
            },
            ColumnArray::Boolean {
                values: vec![true, false],
                validity: None,
            },
            ColumnArray::Binary {
                values: vec![vec![1, 2, 3], vec![4, 5, 6, 7]],
                validity: None,
            },
        ],
    )
    .unwrap();

    let mut stream =
        ArrowArrayStream::from_iterator(Arc::clone(&schema), vec![Ok(batch.clone())].into_iter());
    // SAFETY: freshly built by `from_iterator`, so valid and unreleased.
    let (out_schema, out_batches) = unsafe { stream.collect_batches().unwrap() };
    assert_eq!(*out_schema, *schema);
    assert_eq!(out_batches.len(), 1);
    assert_eq!(out_batches[0], batch);
}

/// Cell ids kept as numbers leave every writer as the same hexadecimal text as strings.
#[test]
fn cell_hex_columns_are_written_like_strings() {
    let cells: Vec<u64> = vec![0, 7, 0x1f, 0x8828308281fffff, 0xabc, u64::MAX];
    let schema = Arc::new(ColumnSchema::new(vec![ColumnField::new(
        "h3_hex",
        ArrowDataType::Utf8,
        false,
    )]));
    let batch = |column| RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap();
    let strings = |cells: &[u64]| {
        batch(ColumnArray::Utf8 {
            values: cells.iter().map(|c| format!("{c:x}")).collect(),
            validity: None,
        })
    };
    let arrow = |batch: RecordBatch| {
        let array = ArrowArray::from_record_batch(batch);
        // SAFETY: freshly built from a batch of `schema`, so valid and unreleased.
        unsafe { array.to_record_batch(Arc::clone(&schema)).unwrap() }
    };
    let ipc = |batch: RecordBatch| {
        let mut out = Vec::new();
        crate::columnar::ipc::write_ipc_stream(&mut out, &schema, [Ok(batch)]).unwrap();
        out
    };
    let json = |batch: &RecordBatch| {
        let mut out = Vec::new();
        crate::columnar::json::write_jsonl_batch(&mut out, batch).unwrap();
        out
    };
    let hex = batch(ColumnArray::CellHex(cells.clone()));
    for (hex, text) in [
        (hex.clone(), strings(&cells)),
        (hex.slice(1, 3), strings(&cells[1..4])),
        (hex.slice(2, 0), strings(&[])),
        (
            batch(hex.columns[0].take(&[4, 0])),
            strings(&[cells[4], cells[0]]),
        ),
    ] {
        assert_eq!(hex.num_rows, text.num_rows);
        assert_eq!(json(&hex), json(&text));
        assert_eq!(ipc(hex.clone()), ipc(text.clone()));
        assert_eq!(arrow(hex), text);
    }
}

/// Histogram columns leave as a list of structs and come back unchanged.
#[test]
fn histogram_columns_roundtrip_as_lists_of_structs() {
    use crate::columnar::HistogramColumn;
    use crate::histogram::HistogramEntry;
    let entry = |class: i64, lower: f64, upper: f64, weight: f64| HistogramEntry {
        class,
        lower,
        upper,
        weight,
    };
    let mut values = HistogramColumn::new(false);
    values.push(&[entry(3, 3.0, 3.0, 2.0), entry(9, 9.0, 9.0, 0.5)]);
    values.push(&[]);
    values.push(&[entry(-1, -1.0, -1.0, 7.0)]);
    let mut bins = HistogramColumn::new(true);
    for row in 0..3 {
        bins.push(&[entry(0, 0.0, 1.5, f64::from(row)), entry(1, 1.5, 4.0, 0.25)]);
    }
    let schema = Arc::new(ColumnSchema::new(vec![
        ColumnField::new("cell", ArrowDataType::UInt64, false),
        ColumnField::new("by_value", ArrowDataType::ValueHistogram, false),
        ColumnField::new("by_bin", ArrowDataType::BinHistogram, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ColumnArray::UInt64 {
                values: vec![1, 2, 3],
                validity: None,
            },
            ColumnArray::Histogram(values),
            ColumnArray::Histogram(bins),
        ],
    )
    .unwrap();

    let exported = ArrowSchema::from_column_schema(&schema);
    // SAFETY: `exported` is a live schema with three children; the list children
    // and their struct items were built by `from_field`.
    unsafe {
        let list = &**exported.children.add(1);
        assert_eq!(CStr::from_ptr(list.format).to_bytes(), b"+l");
        let item = &**list.children;
        assert_eq!(CStr::from_ptr(item.format).to_bytes(), b"+s");
        assert_eq!(item.n_children, 2);
        assert_eq!((**exported.children.add(2)).n_children, 1);
        assert_eq!((**(**exported.children.add(2)).children).n_children, 3);
    }
    drop(exported);

    // Whole batches and a slice (rows 1..3) both survive the stream.
    let sliced = batch.slice(1, 2);
    let mut stream = ArrowArrayStream::from_iterator(
        Arc::clone(&schema),
        vec![Ok(batch.clone()), Ok(sliced.clone())].into_iter(),
    );
    // SAFETY: freshly built by `from_iterator`, so valid and unreleased.
    let (out_schema, out_batches) = unsafe { stream.collect_batches().unwrap() };
    assert_eq!(*out_schema, *schema);
    assert_eq!(out_batches, vec![batch, sliced]);
}

fn sliceable_batch() -> (Arc<ColumnSchema>, RecordBatch) {
    let schema = Arc::new(ColumnSchema::new(vec![
        ColumnField::new("v", ArrowDataType::Int64, true),
        ColumnField::new("s", ArrowDataType::Utf8, false),
        ColumnField::new("b", ArrowDataType::Boolean, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ColumnArray::Int64 {
                values: vec![10, 20, 30],
                validity: Some(vec![true, false, true]),
            },
            ColumnArray::Utf8 {
                values: vec!["a".into(), "bb".into(), "ccc".into()],
                validity: None,
            },
            ColumnArray::Boolean {
                values: vec![true, false, true],
                validity: None,
            },
        ],
    )
    .unwrap();
    (schema, batch)
}

#[test]
fn release_callbacks_are_null_safe_and_idempotent() {
    let (schema, batch) = sliceable_batch();
    let mut raw_schema = ArrowSchema::from_column_schema(&schema);
    let mut array = ArrowArray::from_record_batch(batch.clone());
    let mut stream = ArrowArrayStream::from_iterator(schema, vec![Ok(batch)].into_iter());
    // SAFETY: null is supported; each non-null argument is owned and produced
    // by the matching constructor, and remains live until after both releases.
    unsafe {
        release_arrow_schema(ptr::null_mut());
        release_arrow_array(ptr::null_mut());
        release_arrow_stream(ptr::null_mut());
        for _ in 0..2 {
            release_arrow_schema(&mut raw_schema);
            release_arrow_array(&mut array);
            release_arrow_stream(&mut stream);
        }
    }
    assert!(raw_schema.release.is_none() && raw_schema.private_data.is_null());
    assert!(array.release.is_none() && array.private_data.is_null());
    assert!(stream.release.is_none() && stream.private_data.is_null());
}

#[test]
fn owned_exports_can_be_released_on_another_thread() {
    let (schema, batch) = sliceable_batch();
    let raw_schema = ArrowSchema::from_column_schema(&schema);
    let array = ArrowArray::from_record_batch(batch.clone());
    let stream = ArrowArrayStream::from_iterator(schema, vec![Ok(batch)].into_iter());
    std::thread::spawn(move || {
        drop(raw_schema);
        drop(array);
        drop(stream);
    })
    .join()
    .unwrap();
}

#[test]
fn test_import_respects_parent_and_child_offsets() {
    let (schema, batch) = sliceable_batch();
    let expected = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ColumnArray::Int64 {
                values: vec![20, 30],
                validity: Some(vec![false, true]),
            },
            ColumnArray::Utf8 {
                values: vec!["bb".into(), "ccc".into()],
                validity: None,
            },
            ColumnArray::Boolean {
                values: vec![false, true],
                validity: None,
            },
        ],
    )
    .unwrap();

    // Slice via the struct's offset.
    let mut arr = ArrowArray::from_record_batch(batch.clone());
    arr.offset = 1;
    arr.length = 2;
    // SAFETY: built from `batch` with `schema`; offset 1 + length 2 stays
    // within the 3-row children.
    let got = unsafe { arr.to_record_batch(Arc::clone(&schema)).unwrap() };
    assert_eq!(got, expected);

    // Slice via each child's offset.
    let mut arr = ArrowArray::from_record_batch(batch);
    arr.length = 2;
    for i in 0..arr.n_children as usize {
        // SAFETY: `i < n_children` and each child is a live box owned by `arr`.
        let child = unsafe { &mut **arr.children.add(i) };
        child.offset = 1;
        child.length = 2;
    }
    // SAFETY: each child's offset 1 + length 2 stays within its 3 rows.
    let got = unsafe { arr.to_record_batch(Arc::clone(&schema)).unwrap() };
    assert_eq!(got, expected);
}

#[test]
fn test_import_reads_validity_when_null_count_unknown() {
    let (schema, batch) = sliceable_batch();
    let arr = ArrowArray::from_record_batch(batch.clone());
    // SAFETY: the batch has 3 columns, so child 0 exists and is owned by `arr`.
    unsafe { (**arr.children).null_count = -1 };
    // SAFETY: `arr` was built from `batch` with this `schema`.
    let got = unsafe { arr.to_record_batch(Arc::clone(&schema)).unwrap() };
    assert_eq!(got, batch);
}

/// Point child `i`'s buffer `slot` at test-owned storage, forging a
/// malformed foreign buffer.
///
/// # Safety
/// `arr` must own at least `i + 1` children and child `i` must have at
/// least `slot + 1` buffer-pointer slots. The pointed-to data must stay
/// valid until `arr.to_record_batch` returns.
unsafe fn set_child_buffer(arr: &mut ArrowArray, i: usize, slot: usize, p: *const c_void) {
    // SAFETY: the caller guarantees `arr` owns at least `i + 1` children.
    let child = unsafe { &mut **arr.children.add(i) };
    // SAFETY: the caller guarantees child `i` has at least `slot + 1`
    // buffer-pointer slots.
    unsafe { *child.buffers.add(slot) = p };
}

/// Non-monotonic Utf8 offsets used to panic on `bytes[hi..lo]`; they must
/// instead be rejected at the FFI boundary.
#[test]
fn test_import_rejects_non_monotonic_var_len_offsets() {
    let (schema, batch) = sliceable_batch();
    let mut arr = ArrowArray::from_record_batch(batch);
    let bad_offsets = [0i32, 5, 2, 9];
    // SAFETY: child 1 is the Utf8 column (3 buffer slots); `bad_offsets`
    // provides the `length + 1` offsets the layout requires.
    unsafe { set_child_buffer(&mut arr, 1, 1, bad_offsets.as_ptr().cast()) };
    // SAFETY: `arr` matches `schema` apart from the deliberately forged
    // offsets buffer under test.
    let err = unsafe { arr.to_record_batch(Arc::clone(&schema)) }.unwrap_err();
    assert!(matches!(err, DggsStreamError::InvalidParameter(_)));
}

/// A negative first offset used to be silently clamped to 0 by `.max(0)`,
/// mis-slicing foreign data; it must instead be rejected.
#[test]
fn test_import_rejects_negative_var_len_offsets() {
    let (schema, batch) = sliceable_batch();
    let mut arr = ArrowArray::from_record_batch(batch);
    let bad_offsets = [-1i32, 0, 3, 6];
    // SAFETY: child 1 is the Utf8 column (3 buffer slots); `bad_offsets`
    // provides the `length + 1` offsets the layout requires.
    unsafe { set_child_buffer(&mut arr, 1, 1, bad_offsets.as_ptr().cast()) };
    // SAFETY: `arr` matches `schema` apart from the deliberately forged
    // offsets buffer under test.
    let err = unsafe { arr.to_record_batch(Arc::clone(&schema)) }.unwrap_err();
    assert!(matches!(err, DggsStreamError::InvalidParameter(_)));
}

/// Offsets that reach into a null data buffer used to panic indexing an
/// empty slice; they must instead be rejected.
#[test]
fn test_import_rejects_var_len_data_past_null_buffer() {
    let (schema, batch) = sliceable_batch();
    let mut arr = ArrowArray::from_record_batch(batch);
    // SAFETY: child 1 is the Utf8 column (3 buffer slots). The factory
    // offsets still end at 6 data bytes, but the data buffer is now null.
    unsafe { set_child_buffer(&mut arr, 1, 2, ptr::null()) };
    // SAFETY: `arr` matches `schema` apart from the deliberately forged
    // data buffer under test.
    let err = unsafe { arr.to_record_batch(Arc::clone(&schema)) }.unwrap_err();
    assert!(matches!(err, DggsStreamError::InvalidParameter(_)));
}
