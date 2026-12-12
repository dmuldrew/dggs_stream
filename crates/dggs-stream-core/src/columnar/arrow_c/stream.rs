//! Arrow C Stream Interface lifecycle and batch handoff.
//!
//! This module owns `ArrowArrayStream`, its schema/next/error callbacks, panic-safe
//! iterator ownership, and conversion of consumed arrays back into record batches.

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr;
use std::sync::Arc;

use crate::columnar::{ColumnSchema, RecordBatch};
use crate::error::{DggsStreamError, Result};

use super::array::ArrowArray;
use super::schema::ArrowSchema;

/// Official Apache Arrow C Stream Interface `ArrowArrayStream` struct (`#[repr(C)]`).
#[repr(C)]
pub struct ArrowArrayStream {
    pub get_schema:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowSchema) -> c_int>,
    pub get_next:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int>,
    pub get_last_error:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream) -> *const c_char>,
    pub release: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream)>,
    pub private_data: *mut c_void,
}

// SAFETY: `StreamPrivateData` holds an `Arc<ColumnSchema>`, a `Send` iterator
// and a `CString`, so streams built by `from_iterator` may be driven and released
// from another thread as long as calls are not concurrent (which the C Stream
// Interface forbids). Callers importing a foreign `ArrowArrayStream` must ensure
// it is likewise safe to use and release from whichever thread drives or drops it.
unsafe impl Send for ArrowArrayStream {}

struct StreamPrivateData {
    schema: Arc<ColumnSchema>,
    iter: Box<dyn Iterator<Item = Result<RecordBatch>> + Send>,
    last_error: Option<CString>,
}

unsafe extern "C" fn stream_get_schema(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowSchema,
) -> c_int {
    if stream.is_null() || out.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: non-null, and the C Stream Interface passes the stream this
    // callback was installed on, with no concurrent calls.
    let s = unsafe { &mut *stream };
    if s.private_data.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: a non-null `private_data` on a stream we built is the live
    // `Box<StreamPrivateData>` from `from_iterator` (freed only by release).
    let priv_data = unsafe { &*(s.private_data as *const StreamPrivateData) };
    // SAFETY: `out` is non-null consumer storage for one `ArrowSchema`; it is
    // treated as uninitialized, so `write` avoids dropping whatever was there.
    unsafe { ptr::write(out, ArrowSchema::from_column_schema(&priv_data.schema)) };
    0
}

unsafe extern "C" fn stream_get_next(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int {
    if stream.is_null() || out.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: non-null, and the C Stream Interface passes the stream this
    // callback was installed on, with no concurrent calls.
    let s = unsafe { &mut *stream };
    if s.private_data.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: a non-null `private_data` on a stream we built is the live
    // `Box<StreamPrivateData>` from `from_iterator`; calls are not concurrent,
    // so this is the only reference to it.
    let priv_data = unsafe { &mut *(s.private_data as *mut StreamPrivateData) };
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| priv_data.iter.next()));
    match step {
        Ok(Some(Ok(batch))) => {
            // SAFETY: `out` is non-null consumer storage for one `ArrowArray`,
            // treated as uninitialized, so `write` avoids dropping it.
            unsafe { ptr::write(out, ArrowArray::from_record_batch(batch)) };
            0
        }
        Ok(None) => {
            // SAFETY: as above; a released (empty) array signals end of stream.
            unsafe { ptr::write(out, ArrowArray::empty()) };
            0
        }
        Ok(Some(Err(err))) => {
            priv_data.last_error = Some(CString::new(err.to_string()).unwrap_or_default());
            libc::EIO
        }
        Err(payload) => {
            let msg = crate::error::safe_panic_payload_to_string(payload);
            priv_data.last_error =
                Some(CString::new(format!("Arrow stream panicked: {msg}")).unwrap_or_default());
            libc::EIO
        }
    }
}

unsafe extern "C" fn stream_get_last_error(stream: *mut ArrowArrayStream) -> *const c_char {
    if stream.is_null() {
        return ptr::null();
    }
    // SAFETY: non-null, and the C Stream Interface passes the stream this
    // callback was installed on.
    let s = unsafe { &*stream };
    if s.private_data.is_null() {
        return ptr::null();
    }
    // SAFETY: a non-null `private_data` is our live `Box<StreamPrivateData>`. The
    // returned pointer borrows `last_error`, which the C Stream Interface only
    // requires to stay valid until the next call on the stream or its release.
    let priv_data = unsafe { &*(s.private_data as *const StreamPrivateData) };
    match &priv_data.last_error {
        Some(c) => c.as_ptr(),
        None => ptr::null(),
    }
}

pub(super) unsafe extern "C" fn release_arrow_stream(stream: *mut ArrowArrayStream) {
    if stream.is_null() {
        return;
    }
    // SAFETY: non-null and the stream this callback was installed on; release is
    // the last call the consumer makes, so nothing else is accessing it.
    let s = unsafe { &mut *stream };
    if s.release.is_none() {
        return;
    }
    if !s.private_data.is_null() {
        // Dropping the iterator may join worker threads; never unwind into the consumer.
        // SAFETY: `release` is still set, so `private_data` is the unfreed
        // `Box<StreamPrivateData>` from `from_iterator`; it is nulled below.
        let priv_data = unsafe { Box::from_raw(s.private_data as *mut StreamPrivateData) };
        crate::error::catch_unwind_or((), || drop(priv_data));
        s.private_data = ptr::null_mut();
    }
    s.get_schema = None;
    s.get_next = None;
    s.get_last_error = None;
    s.release = None;
}

impl ArrowArrayStream {
    /// Wrap any `Iterator<Item = Result<RecordBatch>> + Send + 'static` into an `ArrowArrayStream`.
    pub fn from_iterator<I>(schema: Arc<ColumnSchema>, iter: I) -> Self
    where
        I: Iterator<Item = Result<RecordBatch>> + Send + 'static,
    {
        let priv_box = Box::new(StreamPrivateData {
            schema,
            iter: Box::new(iter),
            last_error: None,
        });
        Self {
            get_schema: Some(stream_get_schema),
            get_next: Some(stream_get_next),
            get_last_error: Some(stream_get_last_error),
            release: Some(release_arrow_stream),
            private_data: Box::into_raw(priv_box) as *mut c_void,
        }
    }

    /// Consume all batches from an `ArrowArrayStream` into a `(Arc<ColumnSchema>, Vec<RecordBatch>)`.
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArrayStream`.
    pub unsafe fn collect_batches(&mut self) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
        let mut batches = Vec::new();
        // SAFETY: forwards the caller's contract.
        let schema = unsafe {
            self.for_each_batch(|batch| {
                batches.push(batch);
                Ok(())
            })
        }?;
        Ok((schema, batches))
    }

    /// Read an `ArrowArrayStream` one batch at a time, passing each to `f`, so the whole
    /// stream is never held in memory. Stops at the first error, from the stream or `f`.
    /// Returns the stream's schema.
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArrayStream`.
    pub unsafe fn for_each_batch(
        &mut self,
        mut f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<Arc<ColumnSchema>> {
        // SAFETY: forwards the caller's contract.
        let schema = unsafe { self.read_schema() }?;
        // SAFETY: as above; `schema` is the stream's own.
        while let Some(batch) = unsafe { self.next_batch(&schema) }? {
            f(batch)?;
        }
        Ok(schema)
    }

    fn last_error_message(&mut self, rc: c_int) -> String {
        if let Some(err_fn) = self.get_last_error {
            // SAFETY: the stream's own callback, called on an active stream.
            let ptr = unsafe { err_fn(self) };
            if !ptr.is_null() {
                // SAFETY: a non-null last-error is a NUL-terminated string valid until
                // the next call on the stream; we copy it now.
                return unsafe { CStr::from_ptr(ptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        format!("ArrowArrayStream error code {rc}")
    }

    /// The stream's schema, to pass to [`Self::next_batch`].
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArrayStream`.
    pub unsafe fn read_schema(&mut self) -> Result<Arc<ColumnSchema>> {
        if self.release.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowArrayStream is released".into(),
            ));
        }
        let get_schema_fn = self.get_schema.ok_or_else(|| {
            DggsStreamError::InvalidParameter("ArrowArrayStream missing get_schema".into())
        })?;
        let mut raw_schema = ArrowSchema::empty();
        // SAFETY: `self` is a valid unreleased stream (caller contract) and
        // `get_schema_fn` is its own callback; `raw_schema` is writable storage
        // whose (empty) contents need no release if overwritten.
        let rc = unsafe { get_schema_fn(self, &mut raw_schema) };
        if rc != 0 {
            return Err(DggsStreamError::StreamFailed(self.last_error_message(rc)));
        }
        // SAFETY: `get_schema` returned 0, so `raw_schema` is now a valid,
        // unreleased schema owned by us.
        Ok(Arc::new(unsafe { raw_schema.to_column_schema() }?))
    }

    /// The stream's next batch, or `None` at its end.
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArrayStream` and `schema` the one
    /// [`Self::read_schema`] returned for it.
    pub unsafe fn next_batch(&mut self, schema: &Arc<ColumnSchema>) -> Result<Option<RecordBatch>> {
        if self.release.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowArrayStream is released".into(),
            ));
        }
        let get_next_fn = self.get_next.ok_or_else(|| {
            DggsStreamError::InvalidParameter("ArrowArrayStream missing get_next".into())
        })?;
        let mut raw_array = ArrowArray::empty();
        // SAFETY: `self` is a valid unreleased stream (caller contract) and `get_next_fn`
        // is its own callback; `raw_array` is writable storage for one array.
        let rc = unsafe { get_next_fn(self, &mut raw_array) };
        if rc != 0 {
            return Err(DggsStreamError::StreamFailed(self.last_error_message(rc)));
        }
        if raw_array.release.is_none() {
            return Ok(None);
        }
        // SAFETY: `get_next` succeeded with a non-released array, which the
        // producer guarantees matches the schema it reported.
        Ok(Some(unsafe {
            raw_array.to_record_batch(Arc::clone(schema))
        }?))
    }
}

/// The batches of an owned `ArrowArrayStream`, read one at a time; see
/// [`ArrowArrayStream::into_batches`]. Ends after the stream's last batch or its first
/// error.
pub struct ArrowStreamBatches {
    stream: ArrowArrayStream,
    schema: Arc<ColumnSchema>,
    done: bool,
}

impl ArrowStreamBatches {
    /// The stream's schema.
    pub fn schema(&self) -> &Arc<ColumnSchema> {
        &self.schema
    }
}

impl Iterator for ArrowStreamBatches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.done {
            return None;
        }
        // SAFETY: `into_batches` took a valid, unreleased stream, which only this struct
        // owns, and read `schema` from it.
        let next = unsafe { self.stream.next_batch(&self.schema) }.transpose();
        if !matches!(next, Some(Ok(_))) {
            self.done = true;
        }
        next
    }
}

impl ArrowArrayStream {
    /// Take ownership of the stream as an iterator of its batches, reading its schema
    /// first. The stream is released when the iterator is dropped.
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowArrayStream`, and any foreign stream must
    /// be safe to drive and release from the owning thread (and across threads if moved).
    pub unsafe fn into_batches(mut self) -> Result<ArrowStreamBatches> {
        // SAFETY: forwards the caller's contract.
        let schema = unsafe { self.read_schema() }?;
        Ok(ArrowStreamBatches {
            stream: self,
            schema,
            done: false,
        })
    }
}

impl Drop for ArrowArrayStream {
    fn drop(&mut self) {
        if let Some(rel) = self.release {
            // SAFETY: a set `release` means `self` is a live, unreleased stream and
            // `rel` is the producer's callback for it; we own it, so this is the
            // single release the C Stream Interface requires.
            unsafe { rel(self) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columnar::{ArrowDataType, ColumnField};

    #[test]
    fn released_stream_rejects_read_schema_and_next_batch() {
        let schema = Arc::new(ColumnSchema::new(vec![ColumnField::new(
            "x",
            ArrowDataType::Float64,
            false,
        )]));
        let mut stream = ArrowArrayStream::from_iterator(Arc::clone(&schema), std::iter::empty());
        // Simulate a broken consumer/stream whose `release` is already None while callbacks exist.
        unsafe extern "C" fn dummy_schema(
            _s: *mut ArrowArrayStream,
            _out: *mut ArrowSchema,
        ) -> c_int {
            0
        }
        if let Some(rel) = stream.release {
            // SAFETY: `rel` is `stream`'s own release callback on a live stream.
            unsafe { rel(&mut stream) };
        }
        stream.get_schema = Some(dummy_schema);
        assert!(stream.release.is_none());
        assert!(stream.get_schema.is_some());
        // SAFETY: tests guard against calling into a released stream.
        assert!(unsafe { stream.read_schema() }
            .unwrap_err()
            .to_string()
            .contains("released"));
        // SAFETY: tests guard against calling into a released stream.
        assert!(unsafe { stream.next_batch(&schema) }
            .unwrap_err()
            .to_string()
            .contains("released"));
    }
}
