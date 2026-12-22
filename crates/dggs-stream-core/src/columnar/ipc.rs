//! Binary Columnar IPC Stream (`write_ipc_stream` / `read_ipc_stream`) and JSONL
//! (`JSONEachRow`) streaming serializers for [`RecordBatch`].
//!
//! Used by `dggs-stream-cli` (for ClickHouse executable table functions and shell pipelines)
//! and `dggs-stream-python` for zero-dependency binary batch exchange.

use std::io::{Read, Write};
use std::sync::Arc;

use crate::columnar::json::write_jsonl_batch;
use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::encoding::fast_hex_u64;
use crate::error::{DggsStreamError, Result};

const IPC_MAGIC: &[u8; 8] = b"DGGSIPC1";
const IPC_STAGING_CAPACITY: usize = 256 * 1024;

/// Reusable staging buffer that batches small IPC writes into 256 KiB chunks before
/// writing to `W`, eliminating per-element virtual `Write::write_all` calls.
struct IpcStagingBuf<'a, W: Write> {
    writer: &'a mut W,
    buf: Vec<u8>,
}

impl<'a, W: Write> IpcStagingBuf<'a, W> {
    fn new(writer: &'a mut W) -> Self {
        Self {
            writer,
            buf: Vec::with_capacity(IPC_STAGING_CAPACITY),
        }
    }

    #[inline]
    fn flush_staging(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            self.writer.write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }

    #[inline]
    fn flush_if_full(&mut self) -> Result<()> {
        if self.buf.len() >= IPC_STAGING_CAPACITY {
            self.flush_staging()?;
        }
        Ok(())
    }

    #[inline]
    fn put_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    #[inline]
    fn put_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    fn put_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    fn put_f64(&mut self, v: f64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    fn put_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() >= IPC_STAGING_CAPACITY {
            self.flush_staging()?;
            self.writer.write_all(bytes)?;
        } else {
            if self.buf.len() + bytes.len() > IPC_STAGING_CAPACITY {
                self.flush_staging()?;
            }
            self.buf.extend_from_slice(bytes);
        }
        Ok(())
    }

    #[inline]
    fn put_len_prefixed(&mut self, bytes: &[u8]) -> Result<()> {
        let needed = 4 + bytes.len();
        if self.buf.len() + needed > IPC_STAGING_CAPACITY {
            self.flush_staging()?;
        }
        if needed > IPC_STAGING_CAPACITY {
            self.put_u32(bytes.len() as u32);
            self.flush_staging()?;
            self.writer.write_all(bytes)?;
        } else {
            self.put_u32(bytes.len() as u32);
            self.buf.extend_from_slice(bytes);
        }
        Ok(())
    }

    fn write_validity(&mut self, validity: Option<&[bool]>) -> Result<()> {
        match validity {
            None => {
                self.put_u8(0);
                self.flush_if_full()
            }
            Some(v) => {
                self.put_u8(1);
                self.put_u32(v.len() as u32);
                self.write_bools(v)
            }
        }
    }

    fn write_bools(&mut self, values: &[bool]) -> Result<()> {
        for chunk in values.chunks(IPC_STAGING_CAPACITY / 4) {
            if self.buf.len() + chunk.len() > IPC_STAGING_CAPACITY {
                self.flush_staging()?;
            }
            self.buf.extend(chunk.iter().map(|&b| u8::from(b)));
        }
        Ok(())
    }

    fn write_le_u64s(&mut self, values: &[u64]) -> Result<()> {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `u64` has no padding or uninitialized bytes and native layout is little-endian.
            let bytes = unsafe {
                std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), size_of_val(values))
            };
            self.put_bytes(bytes)
        }
        #[cfg(not(target_endian = "little"))]
        {
            for &v in values {
                self.buf.extend_from_slice(&v.to_le_bytes());
                self.flush_if_full()?;
            }
            Ok(())
        }
    }

    fn write_le_i64s(&mut self, values: &[i64]) -> Result<()> {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `i64` has no padding or uninitialized bytes and native layout is little-endian.
            let bytes = unsafe {
                std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), size_of_val(values))
            };
            self.put_bytes(bytes)
        }
        #[cfg(not(target_endian = "little"))]
        {
            for &v in values {
                self.put_i64(v);
                self.flush_if_full()?;
            }
            Ok(())
        }
    }

    fn write_le_f64s(&mut self, values: &[f64]) -> Result<()> {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `f64` has no padding or uninitialized bytes and native layout is little-endian.
            let bytes = unsafe {
                std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), size_of_val(values))
            };
            self.put_bytes(bytes)
        }
        #[cfg(not(target_endian = "little"))]
        {
            for &v in values {
                self.put_f64(v);
                self.flush_if_full()?;
            }
            Ok(())
        }
    }
}

fn read_u8<R: Read>(r: &mut R) -> Result<u8> {
    let mut b = [0u8; 1];
    r.read_exact(&mut b)?;
    Ok(b[0])
}

fn read_u32<R: Read>(r: &mut R) -> Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}

fn read_u64<R: Read>(r: &mut R) -> Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn read_le_chunks<R: Read, T>(
    r: &mut R,
    num_rows: usize,
    decode: impl Fn([u8; 8]) -> T,
) -> Result<Vec<T>> {
    const CHUNK_ELEMS: usize = 512;
    let mut values = Vec::with_capacity(num_rows.min(MAX_ROW_PREALLOC));
    let mut chunk_buf = [0u8; CHUNK_ELEMS * 8];
    let mut remaining = num_rows;
    while remaining > 0 {
        let take = remaining.min(CHUNK_ELEMS);
        let bytes = &mut chunk_buf[..take * 8];
        r.read_exact(bytes)?;
        let (chunks, _) = bytes.as_chunks::<8>();
        for &slot in chunks {
            values.push(decode(slot));
        }
        remaining -= take;
    }
    Ok(values)
}

fn encode_dtype(dt: ArrowDataType) -> u8 {
    match dt {
        ArrowDataType::UInt64 => 1,
        ArrowDataType::Int64 => 2,
        ArrowDataType::UInt8 => 3,
        ArrowDataType::Float64 => 4,
        ArrowDataType::Boolean => 5,
        ArrowDataType::Utf8 => 6,
        ArrowDataType::Binary => 7,
        ArrowDataType::ValueHistogram => 8,
        ArrowDataType::BinHistogram => 9,
    }
}

fn decode_dtype(tag: u8) -> Result<ArrowDataType> {
    match tag {
        1 => Ok(ArrowDataType::UInt64),
        2 => Ok(ArrowDataType::Int64),
        3 => Ok(ArrowDataType::UInt8),
        4 => Ok(ArrowDataType::Float64),
        5 => Ok(ArrowDataType::Boolean),
        6 => Ok(ArrowDataType::Utf8),
        7 => Ok(ArrowDataType::Binary),
        8 => Ok(ArrowDataType::ValueHistogram),
        9 => Ok(ArrowDataType::BinHistogram),
        other => Err(DggsStreamError::InvalidParameter(format!(
            "Unknown IPC data type tag: {}",
            other
        ))),
    }
}

/// Read exactly `len` bytes, growing the buffer only as data actually arrives.
/// Declared lengths in an untrusted stream may far exceed the real payload, so
/// this must not pre-allocate `len` bytes the way `vec![0u8; len]` would.
fn read_exact_vec<R: Read>(r: &mut R, len: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut take = r.take(len as u64);
    take.read_to_end(&mut buf)?;
    if buf.len() != len {
        return Err(
            std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "IPC stream truncated").into(),
        );
    }
    Ok(buf)
}

/// Bound for `Vec::with_capacity` on declared row counts: the read loop grows
/// the vec to the real number of rows anyway, so the pre-allocation is only a
/// fast path and must stay small enough to be harmless on a hostile stream.
const MAX_ROW_PREALLOC: usize = 1 << 16;

fn read_validity<R: Read>(r: &mut R) -> Result<Option<Vec<bool>>> {
    let has = read_u8(r)?;
    if has == 0 {
        return Ok(None);
    }
    let len = read_u32(r)? as usize;
    let bytes = read_exact_vec(r, len)?;
    Ok(Some(bytes.into_iter().map(|b| b != 0).collect()))
}

/// Write a stream of [`RecordBatch`]es in binary columnar IPC format to `writer`.
pub fn write_ipc_stream<W, I>(writer: &mut W, schema: &ColumnSchema, batches: I) -> Result<usize>
where
    W: Write,
    I: IntoIterator<Item = Result<RecordBatch>>,
{
    let mut out = IpcStagingBuf::new(writer);
    out.put_bytes(IPC_MAGIC)?;
    out.put_u32(schema.fields.len() as u32);
    for field in &schema.fields {
        out.put_len_prefixed(field.name.as_bytes())?;
        out.put_u8(encode_dtype(field.data_type));
        out.put_u8(u8::from(field.nullable));
    }

    let mut total_rows = 0usize;
    for batch_res in batches {
        let batch = match batch_res {
            Ok(batch) => batch,
            Err(err) => {
                // Hand the header and every completed batch to the writer, as an
                // unstaged writer would have, but leave out the end-of-stream marker
                // so readers still see the stream as truncated.
                out.flush_staging()?;
                out.writer.flush()?;
                return Err(err);
            }
        };
        if batch.num_rows == 0 {
            continue;
        }
        out.put_u8(1); // RecordBatch marker
        out.put_u32(batch.num_rows as u32);
        for col in &batch.columns {
            out.write_validity(col.validity())?;
            match col {
                ColumnArray::UInt64 { values, .. } => out.write_le_u64s(values)?,
                ColumnArray::Int64 { values, .. } => out.write_le_i64s(values)?,
                ColumnArray::UInt8 { values, .. } => out.put_bytes(values)?,
                ColumnArray::Float64 { values, .. } => out.write_le_f64s(values)?,
                ColumnArray::Boolean { values, .. } => out.write_bools(values)?,
                ColumnArray::Utf8 { values, .. } => {
                    for s in values {
                        out.put_len_prefixed(s.as_bytes())?;
                    }
                }
                ColumnArray::CellHex(cells) => {
                    for &cell in cells {
                        out.put_len_prefixed(fast_hex_u64(cell, &mut [0; 16]))?;
                    }
                }
                ColumnArray::Binary { values, .. } => {
                    for b in values {
                        out.put_len_prefixed(b)?;
                    }
                }
                // Per row: an entry count, then `class, weight` or `lower, upper,
                // weight` per entry.
                ColumnArray::Histogram(column) => {
                    for row in 0..column.len() {
                        let start = column.offsets[row] as usize;
                        let end = column.offsets[row + 1] as usize;
                        out.put_u32((end - start) as u32);
                        if column.binned {
                            for i in start..end {
                                out.put_f64(column.lower[i]);
                                out.put_f64(column.upper[i]);
                                out.put_f64(column.weights[i]);
                                out.flush_if_full()?;
                            }
                        } else {
                            for i in start..end {
                                out.put_i64(column.classes[i]);
                                out.put_f64(column.weights[i]);
                                out.flush_if_full()?;
                            }
                        }
                        out.flush_if_full()?;
                    }
                }
            }
        }
        total_rows += batch.num_rows;
    }

    out.put_u8(0); // End-of-stream marker
    out.flush_staging()?;
    out.writer.flush()?;
    Ok(total_rows)
}

/// Read a binary columnar IPC stream from `reader` into `(Arc<ColumnSchema>, Vec<RecordBatch>)`.
/// [`IpcStreamReader`] reads it one batch at a time instead.
pub fn read_ipc_stream<R: Read>(reader: &mut R) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    let stream = IpcStreamReader::new(reader)?;
    let schema = stream.schema();
    let batches = stream.collect::<Result<Vec<_>>>()?;
    Ok((schema, batches))
}

/// Incremental reader of a binary columnar IPC stream: the header is parsed by
/// [`Self::new`], then each [`Iterator::next`] decodes one batch, so memory is bounded by
/// the largest batch rather than the stream.
pub struct IpcStreamReader<R: Read> {
    reader: R,
    schema: Arc<ColumnSchema>,
    done: bool,
}

impl<R: Read> IpcStreamReader<R> {
    /// Read and validate the stream header (magic and schema).
    pub fn new(mut reader: R) -> Result<Self> {
        let mut magic = [0u8; 8];
        reader.read_exact(&mut magic)?;
        if &magic != IPC_MAGIC {
            return Err(DggsStreamError::InvalidParameter(
                "Invalid IPC stream magic header (expected DGGSIPC1; regenerate legacy streams)"
                    .into(),
            ));
        }

        let num_fields = read_u32(&mut reader)? as usize;
        let mut fields = Vec::with_capacity(num_fields.min(1024));
        for _ in 0..num_fields {
            let name_len = read_u32(&mut reader)? as usize;
            let name_bytes = read_exact_vec(&mut reader, name_len)?;
            let name = String::from_utf8(name_bytes).map_err(|e| {
                DggsStreamError::InvalidParameter(format!("Invalid UTF-8 field name in IPC: {e}"))
            })?;
            let dt = decode_dtype(read_u8(&mut reader)?)?;
            let nullable = read_u8(&mut reader)? != 0;
            fields.push(ColumnField::new(name, dt, nullable));
        }
        Ok(Self {
            reader,
            schema: Arc::new(ColumnSchema::new(fields)),
            done: false,
        })
    }

    /// The stream's schema.
    pub fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    fn read_batch(&mut self) -> Result<Option<RecordBatch>> {
        let reader = &mut self.reader;
        let schema = &self.schema;
        let marker = read_u8(reader)?;
        if marker == 0 {
            return Ok(None);
        }
        if marker != 1 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Invalid IPC batch marker: {}",
                marker
            )));
        }
        let num_rows = read_u32(reader)? as usize;
        let mut columns = Vec::with_capacity(schema.fields.len());

        for field in &schema.fields {
            let validity = read_validity(reader)?;
            let col = match field.data_type {
                ArrowDataType::UInt64 => ColumnArray::UInt64 {
                    values: read_le_chunks(reader, num_rows, u64::from_le_bytes)?,
                    validity,
                },
                ArrowDataType::Int64 => ColumnArray::Int64 {
                    values: read_le_chunks(reader, num_rows, i64::from_le_bytes)?,
                    validity,
                },
                ArrowDataType::UInt8 => {
                    let values = read_exact_vec(reader, num_rows)?;
                    ColumnArray::UInt8 { values, validity }
                }
                ArrowDataType::Float64 => ColumnArray::Float64 {
                    values: read_le_chunks(reader, num_rows, f64::from_le_bytes)?,
                    validity,
                },
                ArrowDataType::Boolean => {
                    let bytes = read_exact_vec(reader, num_rows)?;
                    let values = bytes.into_iter().map(|b| b != 0).collect();
                    ColumnArray::Boolean { values, validity }
                }
                ArrowDataType::Utf8 => {
                    let mut values = Vec::with_capacity(num_rows.min(MAX_ROW_PREALLOC));
                    for _ in 0..num_rows {
                        let slen = read_u32(reader)? as usize;
                        let sb = read_exact_vec(reader, slen)?;
                        values.push(String::from_utf8_lossy(&sb).into_owned());
                    }
                    ColumnArray::Utf8 { values, validity }
                }
                ArrowDataType::Binary => {
                    let mut values = Vec::with_capacity(num_rows.min(MAX_ROW_PREALLOC));
                    for _ in 0..num_rows {
                        let blen = read_u32(reader)? as usize;
                        let bb = read_exact_vec(reader, blen)?;
                        values.push(bb);
                    }
                    ColumnArray::Binary { values, validity }
                }
                ArrowDataType::ValueHistogram | ArrowDataType::BinHistogram => {
                    let binned = field.data_type == ArrowDataType::BinHistogram;
                    let mut column = super::HistogramColumn::new(binned);
                    let mut entries = Vec::new();
                    for _ in 0..num_rows {
                        entries.clear();
                        for i in 0..read_u32(reader)? {
                            let mut entry = crate::histogram::HistogramEntry {
                                class: i64::from(i),
                                lower: 0.0,
                                upper: 0.0,
                                weight: 0.0,
                            };
                            if binned {
                                entry.lower = f64::from_bits(read_u64(reader)?);
                                entry.upper = f64::from_bits(read_u64(reader)?);
                            } else {
                                entry.class = read_u64(reader)? as i64;
                            }
                            entry.weight = f64::from_bits(read_u64(reader)?);
                            entries.push(entry);
                        }
                        column.push(&entries);
                    }
                    ColumnArray::Histogram(column)
                }
            };
            columns.push(col);
        }
        Ok(Some(RecordBatch::try_new(Arc::clone(schema), columns)?))
    }
}

impl<R: Read> Iterator for IpcStreamReader<R> {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let batch = self.read_batch();
        if !matches!(batch, Ok(Some(_))) {
            self.done = true;
        }
        batch.transpose()
    }
}

/// Write a stream of [`RecordBatch`]es as newline-delimited JSON (`JSONEachRow` / NDJSON),
/// ideal for ClickHouse executable table functions (`FORMAT JSONEachRow`) and CLI piping.
pub fn write_jsonl_stream<W, I>(writer: &mut W, batches: I) -> Result<usize>
where
    W: Write,
    I: IntoIterator<Item = Result<RecordBatch>>,
{
    let mut total_rows = 0usize;
    for batch_res in batches {
        let batch = batch_res?;
        write_jsonl_batch(writer, &batch)?;
        total_rows += batch.num_rows;
    }
    writer.flush()?;
    Ok(total_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ipc_stream_and_jsonl_roundtrip() {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("h3_index", ArrowDataType::UInt64, false),
            ColumnField::new("h3_hex", ArrowDataType::Utf8, false),
            ColumnField::new("mean", ArrowDataType::Float64, false),
            ColumnField::new("stddev", ArrowDataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                ColumnArray::UInt64 {
                    values: vec![0x8828308281fffff, 0x8828308283fffff],
                    validity: None,
                },
                ColumnArray::Utf8 {
                    values: vec!["8828308281fffff".into(), "8828308283fffff".into()],
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: vec![10.5, 20.25],
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: vec![0.0, 1.5],
                    validity: Some(vec![false, true]),
                },
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let rows = write_ipc_stream(&mut buf, &schema, vec![Ok(batch.clone())]).expect("write ipc");
        assert_eq!(rows, 2);

        let mut cursor = std::io::Cursor::new(buf);
        let (out_schema, out_batches) = read_ipc_stream(&mut cursor).expect("read ipc");
        assert_eq!(*out_schema, *schema);
        assert_eq!(out_batches, vec![batch.clone()]);

        // A producer error after a completed batch still leaves that batch readable,
        // followed by a truncated stream (no end-of-stream marker).
        let mut buf = Vec::new();
        let err = write_ipc_stream(
            &mut buf,
            &schema,
            vec![
                Ok(batch.clone()),
                Err(DggsStreamError::InvalidParameter("corrupt strip".into())),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("corrupt strip"), "{err}");
        let mut cursor = std::io::Cursor::new(buf);
        let mut reader = IpcStreamReader::new(&mut cursor).expect("header written");
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(matches!(reader.next(), Some(Err(_))));

        let mut jsonl_buf = Vec::new();
        let jrows = write_jsonl_stream(&mut jsonl_buf, vec![Ok(batch)]).expect("write jsonl");
        assert_eq!(jrows, 2);
        let jsonl_str = String::from_utf8(jsonl_buf).unwrap();
        let lines: Vec<&str> = jsonl_str.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("\"8828308281fffff\""));
        assert!(lines[0].contains("\"stddev\":null"));
    }

    #[test]
    fn test_ipc_stream_reader_yields_batches_one_at_a_time() {
        let schema = Arc::new(ColumnSchema::new(vec![ColumnField::new(
            "h3_index",
            ArrowDataType::UInt64,
            false,
        )]));
        let batch = |v: Vec<u64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![ColumnArray::UInt64 {
                    values: v,
                    validity: None,
                }],
            )
            .unwrap()
        };
        let batches = vec![batch(vec![1, 2]), batch(vec![3])];
        let mut buf = Vec::new();
        write_ipc_stream(&mut buf, &schema, batches.clone().into_iter().map(Ok)).unwrap();

        let mut reader = IpcStreamReader::new(buf.as_slice()).unwrap();
        assert_eq!(*reader.schema(), *schema);
        assert_eq!(reader.next().unwrap().unwrap(), batches[0]);
        assert_eq!(reader.next().unwrap().unwrap(), batches[1]);
        assert!(reader.next().is_none());
        assert!(reader.next().is_none());

        // A truncated stream yields its complete batches, then one error.
        let truncated = &buf[..buf.len() - 3];
        let mut reader = IpcStreamReader::new(truncated).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), batches[0]);
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
        assert!(IpcStreamReader::new(&b"RH3IPC00"[..]).is_err());
        assert!(IpcStreamReader::new(&b"RH3IPC01"[..]).is_err());
    }

    /// Header bytes for a one-field stream; `dtype`/`name` pick the column.
    fn ipc_header(dtype: u8, name: &str) -> Vec<u8> {
        let mut buf = IPC_MAGIC.to_vec();
        buf.extend_from_slice(&1u32.to_le_bytes()); // num_fields
        buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.push(dtype);
        buf.push(0); // not nullable
        buf
    }

    /// A declared string length of `u32::MAX` used to demand a 4 GiB
    /// allocation before any data was read; the reader must instead fail on
    /// the real (truncated) payload.
    #[test]
    fn test_ipc_inflated_string_length_fails_without_huge_alloc() {
        let mut buf = ipc_header(6, "s"); // Utf8
        buf.push(1); // batch marker
        buf.extend_from_slice(&1u32.to_le_bytes()); // num_rows
        buf.push(0); // no validity
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // slen
        buf.extend_from_slice(b"tiny"); // far fewer than u32::MAX payload bytes

        let mut reader = IpcStreamReader::new(buf.as_slice()).unwrap();
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
    }

    /// A declared row count of `u32::MAX` used to pre-allocate a ~34 GiB value
    /// vector; the reader must instead fail on the first missing row.
    #[test]
    fn test_ipc_inflated_row_count_fails_without_huge_alloc() {
        let mut buf = ipc_header(1, "v"); // UInt64
        buf.push(1); // batch marker
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // num_rows
        buf.push(0); // no validity
        buf.extend_from_slice(&42u64.to_le_bytes()); // one real row, not billions

        let mut reader = IpcStreamReader::new(buf.as_slice()).unwrap();
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
    }

    /// An inflated field-name length must fail on truncation, not allocate
    /// gigabytes before noticing the stream ended.
    #[test]
    fn test_ipc_inflated_field_name_fails_without_huge_alloc() {
        let mut buf = IPC_MAGIC.to_vec();
        buf.extend_from_slice(&1u32.to_le_bytes()); // num_fields
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // name_len
        buf.extend_from_slice(b"s");

        assert!(IpcStreamReader::new(buf.as_slice()).is_err());
    }

    #[test]
    fn test_ipc_large_staged_roundtrip_all_column_types() {
        use crate::columnar::HistogramColumn;
        use crate::histogram::HistogramEntry;

        // Large enough to cross multiple 256 KiB staging-buffer flushes and > 512-row
        // chunk reads across every fixed- and variable-width column type.
        let n = 4096usize;
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("u64_col", ArrowDataType::UInt64, false),
            ColumnField::new("i64_col", ArrowDataType::Int64, true),
            ColumnField::new("u8_col", ArrowDataType::UInt8, false),
            ColumnField::new("f64_col", ArrowDataType::Float64, true),
            ColumnField::new("bool_col", ArrowDataType::Boolean, false),
            ColumnField::new("utf8_col", ArrowDataType::Utf8, false),
            ColumnField::new("bin_col", ArrowDataType::Binary, false),
            ColumnField::new("val_hist", ArrowDataType::ValueHistogram, false),
            ColumnField::new("bin_hist", ArrowDataType::BinHistogram, false),
        ]));

        let mut val_hist = HistogramColumn::new(false);
        let mut bin_hist = HistogramColumn::new(true);
        for i in 0..n {
            val_hist.push(&[
                HistogramEntry {
                    class: -(i as i64),
                    lower: -(i as f64),
                    upper: -(i as f64),
                    weight: 1.5,
                },
                HistogramEntry {
                    class: (i as i64) * 3,
                    lower: (i as f64) * 3.0,
                    upper: (i as f64) * 3.0,
                    weight: 2.25,
                },
            ]);
            bin_hist.push(&[HistogramEntry {
                class: 0,
                lower: i as f64,
                upper: (i + 1) as f64,
                weight: 0.75,
            }]);
        }

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                ColumnArray::UInt64 {
                    values: (0..n as u64).map(|i| 0x8928_3082_8000_0000 ^ i).collect(),
                    validity: None,
                },
                ColumnArray::Int64 {
                    values: (0..n as i64).map(|i| i - 2000).collect(),
                    validity: Some((0..n).map(|i| i % 7 != 0).collect()),
                },
                ColumnArray::UInt8 {
                    values: (0..n).map(|i| (i % 16) as u8).collect(),
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: (0..n).map(|i| i as f64 * 0.125).collect(),
                    validity: Some((0..n).map(|i| i % 11 != 0).collect()),
                },
                ColumnArray::Boolean {
                    values: (0..n).map(|i| i % 2 == 0).collect(),
                    validity: None,
                },
                ColumnArray::Utf8 {
                    values: (0..n).map(|i| format!("cell-{i:016x}")).collect(),
                    validity: None,
                },
                ColumnArray::Binary {
                    values: (0..n).map(|i| vec![(i & 0xff) as u8; 125]).collect(),
                    validity: None,
                },
                ColumnArray::Histogram(val_hist),
                ColumnArray::Histogram(bin_hist),
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let rows = write_ipc_stream(&mut buf, &schema, vec![Ok(batch.clone())]).unwrap();
        assert_eq!(rows, n);
        assert!(buf.len() > IPC_STAGING_CAPACITY * 2);

        let mut cursor = std::io::Cursor::new(buf);
        let (out_schema, out_batches) = read_ipc_stream(&mut cursor).unwrap();
        assert_eq!(*out_schema, *schema);
        assert_eq!(out_batches, vec![batch]);
    }
}
