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

use std::collections::{BTreeSet, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::compute::concat;
use arrow::ffi::FFI_ArrowSchema;
use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchIterator, RecordBatchOptions, RecordBatchReader,
    StringArray,
};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use extendr_api::prelude::*;
use futures::StreamExt;
use iceberg::writer::file_writer::variant_parquet_schema;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use crate::conditions::Conditions;
use crate::convert::ForR;
use crate::errors::{RError, RResult, ctx};
use crate::progress;
use crate::read::{Batches, Room};
use crate::runtime::{check_interrupt, wait};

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
/// next batch is ready. The tasks that decode the batches are ahead by as many as there is
/// room for, and not by the whole scan, which matters for tables larger than memory.
pub struct BlockingBatchReader {
    schema: SchemaRef,
    /// The batch consumed by `new` while establishing the schema.
    pending: Option<RecordBatch>,
    stream: Option<Batches>,
    room: Room,
    /// Decodes run-end encoding, and for R rewrites the types it cannot hold
    /// (uuid, fixed) into ones it can.
    for_r: Option<ForR>,
    conditions: Option<Conditions>,
    /// What to call the columns, if not as the table does.
    names: Option<Vec<String>>,
    /// How many rows may still be handed over. Counted here and not by whoever reads
    /// the stream, because not all of them are R: an append of a scan drains it in
    /// Rust, and wrote every row of a scan that was limited to five.
    left: Option<usize>,
}

impl BlockingBatchReader {
    /// `fallback_schema` is used only when the scan yields no batches at all,
    /// in which case there is nothing to read a schema from.
    pub fn new(
        (mut stream, room): (Batches, Room),
        fallback_schema: SchemaRef,
        for_r: Option<ForR>,
        conditions: Option<Conditions>,
        names: Option<Vec<String>>,
        limit: Option<usize>,
    ) -> RResult<Self> {
        // Pull one batch eagerly and take the schema from it. Reconstructing the
        // schema from the Iceberg schema instead risks disagreeing with the
        // batches over field order or metadata, and a C stream whose schema does
        // not match its arrays is undefined behaviour on the consumer side.
        let first = next_of(&mut stream).transpose()?;
        let schema = match &for_r {
            Some(conv) => conv.convert_schema(&fallback_schema),
            None => fallback_schema,
        };
        let mut reader = Self {
            schema: with_names(&schema, &names),
            pending: None,
            stream: first.is_some().then_some(stream),
            room,
            for_r,
            conditions,
            names,
            left: limit,
        };
        if let Some(batch) = first {
            let batch = reader.prepare(batch)?;
            reader.schema = batch.schema();
            reader.pending = Some(batch);
        }
        Ok(reader)
    }

    /// A batch as it is handed over, but for the limit.
    fn prepare(&self, batch: RecordBatch) -> RResult<RecordBatch> {
        let batch = match &self.for_r {
            Some(conv) => conv
                .convert_batch(batch)
                .map_err(|e| ctx("could not convert the scan for R", e))?,
            None => batch,
        };
        let batch = match &self.conditions {
            Some(conditions) => conditions.apply(batch)?,
            None => batch,
        };
        if self.names.is_none() {
            return Ok(batch);
        }
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(
            with_names(batch.schema_ref(), &self.names),
            batch.columns().to_vec(),
            &rows,
        )
        .map_err(|e| ctx("internal error: could not rename the columns", e))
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
        loop {
            let batch = match self.pending.take() {
                Some(batch) => Ok(batch),
                None => {
                    let batch = next_of(self.stream.as_mut()?)?;
                    batch.and_then(|batch| self.prepare(batch))
                }
            };
            // Of many batches, conditions that R evaluates leave nothing.
            match batch {
                Ok(batch) if batch.num_rows() == 0 && self.conditions.is_some() => {}
                batch => return Some(batch),
            }
        }
    }
}

/// `schema` with these names for its columns.
pub fn with_names(schema: &SchemaRef, names: &Option<Vec<String>>) -> SchemaRef {
    let Some(names) = names else {
        return schema.clone();
    };
    let fields = schema.fields().iter().zip(names);
    let fields = fields.map(|(field, name)| field.as_ref().clone().with_name(name));
    Arc::new(Schema::new_with_metadata(
        fields.collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// The next batch. The time limit is for each sign that the scan is getting on.
fn next_of(stream: &mut Batches) -> Option<RResult<RecordBatch>> {
    loop {
        match wait(stream.next()) {
            Ok(Some(Ok(Some(batch)))) => return Some(Ok(batch)),
            Ok(Some(Ok(None))) => {}
            Ok(Some(Err(e))) => return Some(Err(ctx("scan failed", e))),
            Ok(None) => return None,
            Err(e) => return Some(Err(ctx("scan failed", e))),
        }
    }
}

/// Whether to go on with the next batch. When they come quickly, nobody waits long enough to
/// see that the user has pressed Ctrl-C.
pub fn go_on() -> RResult<()> {
    check_interrupt().map_err(|e| ctx("scan failed", e))
}

/// The error that ended the last read, with all that R needs to raise it.
///
/// An Arrow stream has only text for an error, and nanoarrow, which pulls the
/// batches, raises that as its own. `read_batches()` in R/errors.R asks here for the
/// real one.
static LAST_READ_ERROR: Mutex<Option<RError>> = Mutex::new(None);

/// The columns, with their types, in which R was handed a number that it reads as `NA`.
static READ_AS_NA: Mutex<BTreeSet<(String, &'static str)>> = Mutex::new(BTreeSet::new());

impl BlockingBatchReader {
    /// The next batch, where a panic is an error too.
    pub fn guarded_next(&mut self) -> Option<RResult<RecordBatch>> {
        // Batches that come quickly leave nobody the time to say how far it is.
        progress::tick();
        let next = std::panic::catch_unwind(AssertUnwindSafe(|| self.next_batch()));
        let next = next.unwrap_or_else(|payload| {
            Some(Err(RError::new(format!(
                "the Iceberg scan panicked while reading: {}",
                panic_message(&*payload)
            ))))
        });
        // A stream that has failed is not safe to poll again.
        if !matches!(next, Some(Ok(_))) {
            self.stream = None;
        }
        next
    }
}

impl Iterator for BlockingBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        // This runs inside the C stream's `get_next` callback, which arrow-rs
        // declares `extern "C"` and does not guard. An unwind out of an
        // `extern "C"` frame aborts the process -- taking the whole R session
        // down, unsaved work included -- so a panic anywhere below (in
        // iceberg-rust, in a Parquet decoder, in tokio) has to be turned into an
        // ordinary error rather than allowed to escape.
        let e = match self.guarded_next()? {
            Ok(batch) => {
                handed_over(&batch);
                return Some(Ok(batch));
            }
            Err(e) => e,
        };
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

/// How many bytes of batches were handed over since R last looked for ones that it no longer
/// uses.
static HANDED_OVER: AtomicUsize = AtomicUsize::new(0);

pub fn handed_over(batch: &RecordBatch) {
    HANDED_OVER.fetch_add(batch.get_array_memory_size(), Ordering::Relaxed);
}

/// How many it should be until it looks again.
const MUCH_GARBAGE: usize = 64 << 20;

/// Whether R should look for batches that it no longer uses.
#[extendr]
fn rs_should_collect_garbage() -> bool {
    let much = HANDED_OVER.load(Ordering::Relaxed) >= MUCH_GARBAGE;
    if much {
        HANDED_OVER.store(0, Ordering::Relaxed);
    }
    much
}

/// Recover whatever text a panic payload carries, for the error message.
pub fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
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

/// A scan that has been started, for whichever way of reading it comes next to take.
pub struct RReader(Mutex<Option<BlockingBatchReader>>);

impl RReader {
    pub fn new(reader: BlockingBatchReader) -> Self {
        Self(Mutex::new(Some(reader)))
    }

    pub fn take(&self) -> RResult<BlockingBatchReader> {
        let reader = self.0.lock().ok().and_then(|mut reader| reader.take());
        reader.ok_or_else(Self::gone)
    }

    fn gone() -> RError {
        "internal error: this scan has been read already".into()
    }
}

/// Hand over the batches of a scan as an Arrow stream, one at a time.
#[extendr]
fn rs_reader_stream(reader: ExternalPtr<RReader>, stream_addr: &str) -> RResult<()> {
    export_reader(stream_addr, Box::new(reader.take()?))
}

/// How many rows a row group of such a file has: as many as DuckDB puts together itself, and
/// it reads several of them at a time.
const GROUP_ROWS: usize = 122_880;

/// Write the next rows of a scan to a new Parquet file, for a reader in this process that
/// takes no Arrow stream. The file ends once it has `most_bytes`, and the next one goes on.
///
/// Returns how many rows it has, and whether there may be more.
#[extendr]
fn rs_reader_parquet(reader: ExternalPtr<RReader>, path: &str, most_bytes: f64) -> RResult<List> {
    let mut held = reader.0.lock().map_err(|_| RReader::gone())?;
    let scan = held.as_mut().ok_or_else(RReader::gone)?;
    let failed = |e: &dyn std::fmt::Display| {
        RError::new(format!("could not write the temporary file {path:?}: {e}"))
    };
    let file = std::fs::File::create_new(path).map_err(|e| failed(&e))?;
    // Read once and at once, so what counts is how long it takes to write. Looking for values
    // that repeat, for a dictionary of them, took more than half of that.
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_max_row_group_row_count(Some(GROUP_ROWS))
        .build();
    // The writer by itself would say of a variant only that it is two pieces of bytes.
    let parquet_schema =
        variant_parquet_schema(&scan.schema, &properties).map_err(|e| failed(&e))?;
    let options = ArrowWriterOptions::new()
        .with_properties(properties)
        .with_parquet_schema(parquet_schema);
    let mut file = ArrowWriter::try_new_with_options(file, scan.schema.clone(), options)
        .map_err(|e| failed(&e))?;
    let mut rows = 0;
    let more = loop {
        let Some(batch) = scan.guarded_next() else {
            break false;
        };
        let batch = batch?;
        go_on()?;
        rows += batch.num_rows();
        file.write(&batch).map_err(|e| failed(&e))?;
        if (file.bytes_written() + file.in_progress_size()) as f64 >= most_bytes {
            break true;
        }
    };
    file.close().map_err(|e| failed(&e))?;
    if !more {
        *held = None;
    }
    Ok(list!(rows = rows as f64, more = more))
}

/// All that a scan returned, one column after another, each in the pieces it was read in.
///
/// R takes it in parts of a few columns, and each part is gone from here once it has, so
/// that this needs less memory in all than handing over whole batches did.
pub struct Collected {
    schema: SchemaRef,
    columns: Mutex<Vec<Vec<ArrayRef>>>,
}

/// The most rows that a data frame can have: its row names are counted with an `int`.
const MOST_ROWS: usize = i32::MAX as usize;

/// How much of a result is handed over at a time.
const PART_BYTES: usize = 256 << 20;

/// Read a scan to its end. The stream at `stream_addr` gets the columns' types, and no rows.
///
/// Returns what `rs_collected_columns()` takes, the two answers of `in_parts()`, and whether
/// it is so much that R should say when it no longer needs a part.
#[extendr]
fn rs_reader_collect(reader: ExternalPtr<RReader>, stream_addr: &str) -> RResult<List> {
    let mut reader = reader.take()?;
    reader.room.unlimited();
    let schema = reader.schema.clone();
    let mut columns: Vec<Vec<ArrayRef>> = vec![Vec::new(); schema.fields().len()];
    let mut rows = 0;
    while let Some(batch) = reader.guarded_next() {
        let batch = batch?;
        go_on()?;
        rows += batch.num_rows();
        if rows > MOST_ROWS {
            return Err(RError::new(format!(
                "the scan has more than {MOST_ROWS} rows, which is the most that a data frame \
                 can have.\nRead a part of it, with the `filter` or the `limit` of \
                 icebergr_scan(), or one batch at a time, with icebergr_scan_batches()."
            )));
        }
        for (pieces, column) in columns.iter_mut().zip(batch.columns()) {
            pieces.push(column.clone());
        }
    }

    let (joined, parts) = in_parts(&columns, rows, PART_BYTES);
    let large = columns.iter().map(|c| bytes_of(c)).sum::<usize>() > PART_BYTES;
    let none = RecordBatchIterator::new(std::iter::empty(), schema.clone());
    export_reader(stream_addr, Box::new(none))?;
    let columns = Mutex::new(columns);
    Ok(list!(
        columns = ExternalPtr::new(Collected { schema, columns }),
        rows = rows as i32,
        joined = joined,
        parts = List::from_values(parts),
        large = large
    ))
}

/// Move some columns, by their position, out of what was collected and into an Arrow stream
/// at `stream_addr`, in the pieces they were read in or in one.
#[extendr]
fn rs_collected_columns(
    all: ExternalPtr<Collected>,
    which: Vec<i32>,
    joined: bool,
    stream_addr: &str,
) -> RResult<()> {
    let which: Vec<usize> = which.into_iter().map(|i| i as usize).collect();
    let internal = |e: &dyn std::fmt::Display| RError::new(format!("internal error: {e}"));
    let schema = Arc::new(all.schema.project(&which).map_err(|e| internal(&e))?);
    let mut columns = all.columns.lock().map_err(|e| internal(&e))?;
    let mut taken = Vec::with_capacity(which.len());
    for i in which {
        let mut pieces = std::mem::take(&mut columns[i]);
        if joined && pieces.len() > 1 {
            let each: Vec<&dyn Array> = pieces.iter().map(AsRef::as_ref).collect();
            let whole = concat(&each).map_err(|e| ctx("could not join the batches", e))?;
            pieces = vec![whole];
        }
        taken.push(pieces.into_iter());
    }
    // One piece of every column at a time, and gone from here with that.
    let of = schema.clone();
    let batches = std::iter::from_fn(move || {
        let batch: Option<Vec<ArrayRef>> = taken.iter_mut().map(Iterator::next).collect();
        batch.map(|batch| RecordBatch::try_new(of.clone(), batch))
    });
    let batches = RecordBatchIterator::new(batches, schema);
    export_reader(stream_addr, Box::new(batches))
}

fn bytes_of(pieces: &[ArrayRef]) -> usize {
    pieces.iter().map(|p| p.get_array_memory_size()).sum()
}

/// Return the memory that is free to the system.
///
/// The batches of a scan are many small pieces of memory, and glibc keeps those for whoever
/// asks next. R's vectors are too large for them, so a large result took as much memory again
/// as it needed, for as long as R was running.
#[extendr]
fn rs_release_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: glibc's own, which may be called at any time and from any thread.
        unsafe { malloc_trim(0) };
    }
}

/// The columns, by their position, that R should ask for in one piece, and the others, as
/// many at a time as it should ask for: `part_bytes` of them, and what is left of the last.
///
/// nanoarrow leaves text where it is and makes R's strings of it when they are first asked
/// for, but only if it comes in one piece. That is worth joining the pieces for where the
/// strings differ, since making one takes R far longer than finding one it has made already.
/// It is not where they repeat: such a column costs little to convert, and one that was not
/// is slower to use from then on.
fn in_parts(
    columns: &[Vec<ArrayRef>],
    rows: usize,
    part_bytes: usize,
) -> (Vec<i32>, Vec<Vec<i32>>) {
    let (mut joined, mut parts, mut bytes) = (Vec::new(), Vec::<Vec<i32>>::new(), 0);
    for (i, pieces) in (0..).zip(columns) {
        if mostly_distinct_text(pieces, rows) {
            joined.push(i);
            continue;
        }
        match parts.last_mut() {
            Some(part) if bytes < part_bytes => part.push(i),
            _ => {
                parts.push(vec![i]);
                bytes = 0;
            }
        }
        bytes += bytes_of(pieces);
    }
    (joined, parts)
}

/// Whether a column is text of which most values are there only once, as far as a sample of
/// it tells. Not for a few rows, where it makes no difference, nor for so much text that its
/// strings would not find their ends with 32 bits if it were in one piece.
fn mostly_distinct_text(pieces: &[ArrayRef], rows: usize) -> bool {
    const SAMPLE: usize = 4096;
    if rows <= 1024 {
        return false;
    }
    let Some(pieces) = pieces
        .iter()
        .map(|p| p.as_string_opt::<i32>())
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let bytes = |p: &&StringArray| (p.value_offsets()[p.len()] - p.value_offsets()[0]) as usize;
    if pieces.iter().map(bytes).sum::<usize>() > i32::MAX as usize {
        return false;
    }
    let step = rows.div_ceil(SAMPLE);
    let (mut seen, mut strings) = (HashSet::new(), 0);
    let mut row = 0;
    for piece in pieces {
        while row < piece.len() {
            if piece.is_valid(row) {
                strings += 1;
                seen.insert(piece.value(row));
            }
            row += step;
        }
        row -= piece.len();
    }
    seen.len() * 2 > strings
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
    let ptr = parse_addr(addr)? as *const FFI_ArrowSchema;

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
    fn rs_reader_stream;
    fn rs_reader_parquet;
    fn rs_reader_collect;
    fn rs_collected_columns;
    fn rs_release_memory;
    fn rs_last_read_error;
    fn rs_read_as_na;
    fn rs_should_collect_garbage;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, LargeStringArray};

    /// `rows` strings, of which `kinds` differ, in pieces of 1,000 rows and one of 7.
    fn text(rows: usize, kinds: usize) -> Vec<ArrayRef> {
        let all: Vec<String> = (0..rows).map(|i| format!("s{}", i % kinds)).collect();
        let (head, rest) = all.split_at(7);
        std::iter::once(head)
            .chain(rest.chunks(1000))
            .map(|piece| Arc::new(StringArray::from(piece.to_vec())) as ArrayRef)
            .collect()
    }

    #[test]
    fn only_text_that_differs_is_joined() {
        assert!(mostly_distinct_text(&text(50_000, 50_000), 50_000));
        assert!(mostly_distinct_text(&text(50_000, 20_000), 50_000));
        assert!(!mostly_distinct_text(&text(50_000, 500), 50_000));
        assert!(!mostly_distinct_text(&text(1_024, 1_024), 1_024));
        let none: ArrayRef = Arc::new(StringArray::new_null(5_000));
        assert!(!mostly_distinct_text(&[none], 5_000));
        let long = (0..5_000).map(|i| Some(i.to_string()));
        let long: ArrayRef = Arc::new(LargeStringArray::from_iter(long));
        assert!(!mostly_distinct_text(&[long], 5_000));
        assert!(!mostly_distinct_text(&[], 0));
    }

    #[test]
    fn columns_are_handed_over_in_parts() {
        let numbers = || -> Vec<ArrayRef> { vec![Arc::new(Int32Array::from(vec![1; 2_000]))] };
        let each = numbers()[0].get_array_memory_size();
        let columns = vec![
            numbers(),
            text(2_000, 2_000),
            numbers(),
            numbers(),
            numbers(),
        ];
        let parts = |bytes| in_parts(&columns, 2_000, bytes);
        assert_eq!(parts(usize::MAX), (vec![1], vec![vec![0, 2, 3, 4]]));
        assert_eq!(parts(each + 1), (vec![1], vec![vec![0, 2], vec![3, 4]]));
        assert_eq!(
            parts(1),
            (vec![1], vec![vec![0], vec![2], vec![3], vec![4]])
        );
        assert_eq!(in_parts(&[], 0, 1), (vec![], vec![]));
    }
}
