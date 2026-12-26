//! The Arrow interchange layer.
//!
//! Data crosses the Rust/R boundary as an `ArrowArrayStream` through the Arrow
//! C stream interface, so batches are handed over by pointer rather than
//! serialised. R allocates the stream struct (via nanoarrow) and passes us its
//! address; we write an exported stream into it, or consume one from it.
//!
//! Addresses travel as decimal strings rather than as R doubles. A double holds
//! only 53 bits exactly, and while user-space pointers happen to fit today,
//! there is no reason to build that assumption in.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;

use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use extendr_api::prelude::*;
use futures::StreamExt;
use iceberg::scan::ArrowRecordBatchStream;

use crate::convert::ForR;
use crate::errors::{RError, RResult, ctx};
use crate::runtime::wait;

/// Parse a pointer address supplied by R.
fn parse_addr(addr: &str) -> RResult<usize> {
    let s = addr.trim();
    let parsed = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        usize::from_str_radix(hex, 16)
    } else {
        s.parse::<usize>()
    };
    let p = parsed.map_err(|e| ctx(&format!("not a valid Arrow stream address ({s:?})"), e))?;
    if p == 0 {
        return Err("received a null Arrow stream pointer from R".into());
    }
    Ok(p)
}

/// Adapts an async Iceberg record batch stream to the synchronous
/// `RecordBatchReader` that the C stream interface requires.
///
/// Each call to `next` blocks the calling thread -- R's thread -- until the
/// next batch is ready. That keeps memory bounded to one batch at a time
/// instead of collecting the whole scan up front, which matters for tables
/// larger than memory.
pub struct BlockingBatchReader {
    schema: SchemaRef,
    /// The batch consumed by `new` while establishing the schema.
    pending: Option<RecordBatch>,
    stream: Option<ArrowRecordBatchStream>,
    /// Decodes run-end encoding, and for R rewrites the types it cannot hold
    /// (uuid, fixed) into ones it can.
    for_r: Option<ForR>,
    /// How many rows may still be handed over. Counted here and not by whoever reads
    /// the stream, because not all of them are R: an append of a scan drains it in
    /// Rust, and wrote every row of a scan that was limited to five.
    left: Option<usize>,
}

impl BlockingBatchReader {
    /// `fallback_schema` is used only when the scan yields no batches at all,
    /// in which case there is nothing to read a schema from.
    pub fn new(
        stream: ArrowRecordBatchStream,
        fallback_schema: SchemaRef,
        for_r: Option<ForR>,
        limit: Option<usize>,
    ) -> RResult<Self> {
        let mut stream = stream;

        // Pull one batch eagerly and take the schema from it. Reconstructing the
        // schema from the Iceberg schema instead risks disagreeing with the
        // batches over field order or metadata, and a C stream whose schema does
        // not match its arrays is undefined behaviour on the consumer side.
        match wait(stream.next()).map_err(|e| ctx("scan failed", e))? {
            Some(Ok(batch)) => {
                let batch = match &for_r {
                    Some(conv) => conv
                        .convert_batch(batch)
                        .map_err(|e| ctx("could not convert the scan for R", e))?,
                    None => batch,
                };
                Ok(Self {
                    schema: batch.schema(),
                    pending: Some(batch),
                    stream: Some(stream),
                    for_r,
                    left: limit,
                })
            }
            Some(Err(e)) => Err(ctx("scan failed", e)),
            None => Ok(Self {
                schema: match &for_r {
                    Some(conv) => conv.convert_schema(&fallback_schema),
                    None => fallback_schema,
                },
                pending: None,
                stream: None,
                for_r,
                left: limit,
            }),
        }
    }

    /// The body of `next`, minus the panic guard around it.
    fn next_batch(&mut self) -> Option<RResult<RecordBatch>> {
        if self.left == Some(0) {
            return None;
        }
        let batch = match self.read_batch()? {
            Ok(batch) => batch,
            Err(e) => return Some(Err(e)),
        };
        let batch = match &mut self.left {
            None => batch,
            Some(left) => {
                let rows = batch.num_rows().min(*left);
                *left -= rows;
                if *left == 0 {
                    // Whatever is still being read ahead is for nobody.
                    self.stream = None;
                }
                batch.slice(0, rows)
            }
        };
        if let Some(conv) = &self.for_r {
            match conv.check(&batch) {
                Ok(found) => {
                    if let Ok(mut columns) = READ_AS_NA.lock() {
                        columns.extend(found);
                    }
                }
                Err(e) => return Some(Err(e)),
            }
        }
        Some(Ok(batch))
    }

    fn read_batch(&mut self) -> Option<RResult<RecordBatch>> {
        if let Some(batch) = self.pending.take() {
            return Some(Ok(batch));
        }
        let stream = self.stream.as_mut()?;
        match wait(stream.next()) {
            Ok(Some(Ok(batch))) => Some(match &self.for_r {
                Some(conv) => conv
                    .convert_batch(batch)
                    .map_err(|e| ctx("could not convert the scan for R", e)),
                None => Ok(batch),
            }),
            Ok(Some(Err(e))) => Some(Err(ctx("scan failed", e))),
            Ok(None) => None,
            Err(e) => Some(Err(ctx("scan failed", e))),
        }
    }
}

/// The error that ended the last read, with all that R needs to raise it.
///
/// An Arrow stream has only text for an error, and nanoarrow, which pulls the
/// batches, raises that as its own. `read_batches()` in R/errors.R asks here for the
/// real one.
static LAST_READ_ERROR: Mutex<Option<RError>> = Mutex::new(None);

/// The columns, with their types, in which R was handed a number that it reads as `NA`.
static READ_AS_NA: Mutex<BTreeSet<(String, &'static str)>> = Mutex::new(BTreeSet::new());

impl Iterator for BlockingBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        // This runs inside the C stream's `get_next` callback, which arrow-rs
        // declares `extern "C"` and does not guard. An unwind out of an
        // `extern "C"` frame aborts the process -- taking the whole R session
        // down, unsaved work included -- so a panic anywhere below (in
        // iceberg-rust, in a Parquet decoder, in tokio) has to be turned into an
        // ordinary error here rather than allowed to escape.
        let next = std::panic::catch_unwind(AssertUnwindSafe(|| self.next_batch()));
        let e = match next {
            Ok(Some(Ok(batch))) => return Some(Ok(batch)),
            Ok(Some(Err(e))) => e,
            Ok(None) => {
                self.stream = None;
                return None;
            }
            Err(payload) => RError::new(format!(
                "the Iceberg scan panicked while reading: {}",
                panic_message(&*payload)
            )),
        };
        // A stream that has failed is not safe to poll again.
        self.stream = None;
        let text = e.to_string();
        if let Ok(mut last) = LAST_READ_ERROR.lock() {
            *last = Some(e);
        }
        Some(Err(ArrowError::ComputeError(text)))
    }
}

/// The error that ended the last read, or `NULL` if none did since this was last
/// asked. Returned rather than raised, because it may be of another stream.
#[extendr]
fn rs_last_read_error() -> Robj {
    match LAST_READ_ERROR.lock().ok().and_then(|mut last| last.take()) {
        Some(e) => e.into(),
        None => ().into(),
    }
}

/// The columns of `READ_AS_NA` since this was last asked.
#[extendr]
fn rs_read_as_na() -> List {
    let found = READ_AS_NA
        .lock()
        .map(|mut found| std::mem::take(&mut *found));
    let (columns, types): (Vec<String>, Vec<&str>) = found.unwrap_or_default().into_iter().unzip();
    list!(column = columns, type_ = types)
}

/// Recover whatever text a panic payload carries, for the error message.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic with no message".to_string()
    }
}

impl RecordBatchReader for BlockingBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Write an exported Arrow stream into the struct R allocated at `addr`.
pub fn export_reader(addr: &str, reader: Box<dyn RecordBatchReader + Send>) -> RResult<()> {
    let ptr = parse_addr(addr)? as *mut FFI_ArrowArrayStream;
    let stream = FFI_ArrowArrayStream::new(reader);

    // SAFETY: `addr` is the address of a freshly allocated, released
    // ArrowArrayStream owned by R (nanoarrow_allocate_array_stream). Writing
    // over a released stream is what the C data interface prescribes, and
    // write_unaligned avoids assuming R's allocator aligned it for us.
    unsafe { std::ptr::write_unaligned(ptr, stream) };
    Ok(())
}

/// Read an Arrow schema that R exported at `addr`, without taking ownership.
///
/// Borrowed rather than moved on purpose: the struct still belongs to R, which
/// will release it when its nanoarrow object is collected. Moving it out here
/// would leave both sides believing they own it.
pub fn import_schema(addr: &str) -> RResult<arrow_schema::Schema> {
    let ptr = parse_addr(addr)? as *const arrow::ffi::FFI_ArrowSchema;

    // SAFETY: `addr` is the address of a populated ArrowSchema owned by R, and
    // the reference does not outlive this function.
    let ffi = unsafe { &*ptr };
    arrow_schema::Schema::try_from(ffi).map_err(|e| ctx("could not read the Arrow schema", e))
}

/// Take ownership of an Arrow stream that R has populated at `addr`.
pub fn import_reader(addr: &str) -> RResult<RecordBatchStreamReader> {
    let ptr = parse_addr(addr)? as *mut FFI_ArrowArrayStream;

    // SAFETY: `addr` points at an ArrowArrayStream that the R side has filled
    // in from a data frame or Arrow object. from_raw moves the stream out and
    // marks the source released, so ownership is unambiguous afterwards.
    unsafe { RecordBatchStreamReader::from_raw(ptr) }
        .map_err(|e| ctx("could not import the Arrow stream from R", e))
}

extendr_module! {
    mod arrow_bridge;
    fn rs_last_read_error;
    fn rs_read_as_na;
}
