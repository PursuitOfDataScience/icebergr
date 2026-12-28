//! Decoding files on the runtime's threads, with the rows in the order of the files.
//!
//! iceberg-rust decodes a scan on the thread that asks for the next batch, which is R's, and
//! hands over the batches of several files as they happen to come. Here tasks decode ahead of
//! R: each file is one, or several if it is large. The batches are put together again in the
//! order of the files, so that the same scan returns its rows in the same order each time.
//!
//! A large file is cut in one of two ways. If every row is wanted, each task takes some of the
//! columns, and the batches are joined side by side: that needs no more than one row group,
//! and little memory. A filter would then be evaluated by each of them, so with one, each task
//! takes some of the row groups.

use std::pin::pin;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use futures::future::{Either, select};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::ErrorKind;
use iceberg::arrow::ArrowReader;
use iceberg::scan::{ArrowRecordBatchStream, FileScanTask};
use iceberg::spec::{PrimitiveType, Type};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinHandle;

use crate::arrow_bridge::panic_message;
use crate::progress::Reading;
use crate::runtime::{Stopped, threads};

/// How many files are read at the same time when nobody says. Reading from a server is mostly
/// waiting, and how many are decoded at the same time is for the number of threads to say.
const FILES: usize = 8;

/// A file is cut if its columns take more than this once they are decoded, and a part with
/// some of its row groups has at least so much of it.
const LARGE: u64 = 4 << 20;

/// `LARGE`, unless the tests want every file to be cut.
fn large() -> u64 {
    let of = std::env::var("ICEBERGR_TEST_LARGE_FILE").ok();
    of.and_then(|v| v.parse().ok()).unwrap_or(LARGE)
}

/// What tasks may have decoded before somebody takes it: each of them so much, and all of them
/// together so much more.
const OWN_KB: usize = 2 << 10;
const SHARED_KB: usize = 128 << 10;

/// The room that there is for what the tasks of a scan have decoded.
#[derive(Clone)]
pub struct Room {
    /// For each task, in KB. Only what waits in a task's own queue takes from it, so when
    /// somebody waits for a task there is room for it, whatever the others have taken.
    own: usize,
    shared: Arc<Semaphore>,
}

impl Room {
    fn new(own: usize, shared: usize) -> Self {
        Self {
            own,
            shared: Arc::new(Semaphore::new(shared)),
        }
    }

    /// Room for a scan, or for several at the same time together.
    pub fn usual() -> Self {
        Self::new(OWN_KB, SHARED_KB)
    }

    /// Everything will be kept in memory anyway, so there is nothing to wait for.
    pub fn unlimited(&self) {
        // Petabytes, and far below where the semaphore's own count ends.
        self.shared.add_permits(1 << 40);
    }
}

/// Room for a batch, until it is taken.
struct Queued {
    batch: iceberg::Result<RecordBatch>,
    _room: Option<OwnedSemaphorePermit>,
}

/// A task that decodes a part of a file.
struct Decoder {
    batches: mpsc::UnboundedReceiver<Queued>,
    task: Option<JoinHandle<()>>,
}

impl Drop for Decoder {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Decoder {
    fn start(on: &Handle, mut decode: ArrowRecordBatchStream, room: Room) -> Self {
        let (sender, batches) = mpsc::unbounded_channel();
        let task = on.spawn(async move {
            let own = Arc::new(Semaphore::new(room.own));
            while let Some(batch) = decode.next().await {
                let kb = batch
                    .as_ref()
                    .map_or(0, |b| b.get_array_memory_size() >> 10);
                let of = |room: &Arc<Semaphore>, most: usize| {
                    room.clone().acquire_many_owned(kb.clamp(1, most) as u32)
                };
                let (own, shared) = (of(&own, room.own), of(&room.shared, SHARED_KB));
                let room = match select(pin!(own), pin!(shared)).await {
                    Either::Left((room, _)) | Either::Right((room, _)) => room.ok(),
                };
                let failed = batch.is_err();
                if sender.send(Queued { batch, _room: room }).is_err() || failed {
                    return;
                }
            }
        });
        Self {
            batches,
            task: Some(task),
        }
    }

    async fn next(&mut self) -> iceberg::Result<Option<RecordBatch>> {
        loop {
            match self.batches.recv().await {
                Some(Queued { batch, .. }) => match batch? {
                    batch if batch.num_rows() == 0 => {}
                    batch => return Ok(Some(batch)),
                },
                // The queue ends when the task does, however it does.
                None => {
                    if let Some(task) = self.task.take() {
                        task.await.map_err(|e| {
                            let why = match e.try_into_panic() {
                                Ok(payload) => panic_message(&*payload),
                                Err(e) => e.to_string(),
                            };
                            iceberg::Error::new(
                                ErrorKind::Unexpected,
                                format!("the Iceberg scan panicked while reading: {why}"),
                            )
                        })?;
                    }
                    return Ok(None);
                }
            }
        }
    }
}

/// A file, or some of its row groups, whose columns are decoded by one task or several.
struct Unit {
    parts: Vec<FileScanTask>,
    /// For each column the part that has it, and its place in there. Empty for one part.
    columns: Vec<(usize, usize)>,
}

impl Unit {
    fn whole(task: FileScanTask) -> Self {
        Self {
            parts: vec![task],
            columns: Vec::new(),
        }
    }

    /// The columns of `task` in `n` parts that take about as long as each other.
    fn by_columns(task: FileScanTask, n: usize) -> Self {
        let ids = task.project_field_ids().to_vec();
        let mut heaviest: Vec<(usize, u64)> =
            ids.iter().map(|id| width(&task, *id)).enumerate().collect();
        heaviest.sort_by_key(|(_, width)| std::cmp::Reverse(*width));
        let mut parts = vec![(0, Vec::new()); n.min(ids.len()).max(1)];
        for (column, width) in heaviest {
            if let Some(part) = parts.iter_mut().min_by_key(|(total, _)| *total) {
                part.0 += width.max(1);
                part.1.push(column);
            }
        }
        if parts.len() < 2 {
            return Self::whole(task);
        }
        let mut columns = vec![(0, 0); ids.len()];
        let parts = (0..).zip(&mut parts).map(|(i, (_, part))| {
            part.sort_unstable();
            for (at, column) in part.iter().enumerate() {
                columns[*column] = (i, at);
            }
            let ids = part.iter().map(|column| ids[*column]).collect();
            task.clone().with_project_field_ids(ids)
        });
        Self {
            parts: parts.collect(),
            columns,
        }
    }

    /// Start to decode it.
    fn start(self, on: &Handle, reader: &ArrowReader, room: &Room) -> ArrowRecordBatchStream {
        let mut decoders: Vec<Decoder> = self
            .parts
            .into_iter()
            .map(|part| {
                let part = futures::stream::iter([Ok(part)]).boxed();
                let batches = match reader.clone().read(part) {
                    Ok(batches) => batches.stream(),
                    Err(e) => futures::stream::iter([Err(e)]).boxed(),
                };
                Decoder::start(on, batches, room.clone())
            })
            .collect();
        if decoders.len() == 1
            && let Some(one) = decoders.pop()
        {
            return futures::stream::try_unfold(one, |mut one| async move {
                Ok(one.next().await?.map(|batch| (batch, one)))
            })
            .boxed();
        }
        let joined = SideBySide::new(decoders, self.columns);
        futures::stream::try_unfold(joined, |mut joined| async move {
            Ok(joined.next().await?.map(|batch| (batch, joined)))
        })
        .boxed()
    }
}

/// How many bytes a value of a column takes, more or less.
fn width(task: &FileScanTask, id: i32) -> u64 {
    fn of(field_type: &Type) -> u64 {
        use PrimitiveType::{Binary, Boolean, Date, Decimal, Fixed, Float, Int, String, Uuid};
        match field_type {
            Type::Primitive(Boolean) => 1,
            Type::Primitive(Int | Float | Date) => 4,
            Type::Primitive(Decimal { .. } | Uuid) => 16,
            Type::Primitive(Fixed(n)) => *n,
            Type::Primitive(String | Binary) => 24,
            Type::Primitive(_) => 8,
            Type::Struct(fields) => fields.fields().iter().map(|f| of(&f.field_type)).sum(),
            Type::List(list) => 4 * of(&list.element_field.field_type),
            Type::Map(map) => 4 * (of(&map.key_field.field_type) + of(&map.value_field.field_type)),
            _ => 24,
        }
    }
    // Iceberg's own columns have one value for a whole file.
    let field = task.schema().field_by_id(id);
    field.map_or(0, |field| of(&field.field_type))
}

/// Some columns each of the same rows, joined side by side.
struct SideBySide {
    decoders: Vec<Decoder>,
    /// The rest of the batch that each of them had last. How many rows a batch has can depend
    /// on its columns.
    waiting: Vec<Option<RecordBatch>>,
    columns: Vec<(usize, usize)>,
    schema: Option<SchemaRef>,
}

impl SideBySide {
    fn new(decoders: Vec<Decoder>, columns: Vec<(usize, usize)>) -> Self {
        Self {
            waiting: decoders.iter().map(|_| None).collect(),
            decoders,
            columns,
            schema: None,
        }
    }

    async fn next(&mut self) -> iceberg::Result<Option<RecordBatch>> {
        let mut parts = Vec::with_capacity(self.decoders.len());
        for (decoder, waiting) in self.decoders.iter_mut().zip(&mut self.waiting) {
            parts.push(match waiting.take() {
                Some(batch) => Some(batch),
                None => decoder.next().await?,
            });
        }
        if parts.iter().all(Option::is_none) {
            return Ok(None);
        }
        let parts: Option<Vec<RecordBatch>> = parts.into_iter().collect();
        let Some(parts) = parts else {
            return Err(iceberg::Error::new(
                ErrorKind::Unexpected,
                "internal error: the columns of a file have different numbers of rows",
            ));
        };
        let rows = parts.iter().map(RecordBatch::num_rows).min().unwrap_or(0);
        let schema = self.schema.get_or_insert_with(|| {
            let fields = self.columns.iter().map(|(part, at)| {
                let schema = parts[*part].schema_ref();
                schema.fields()[*at].clone()
            });
            let metadata = parts[0].schema_ref().metadata().clone();
            Arc::new(ArrowSchema::new_with_metadata(
                fields.collect::<Vec<_>>(),
                metadata,
            ))
        });
        let columns: Vec<ArrayRef> = self
            .columns
            .iter()
            .map(|(part, at)| {
                let column = parts[*part].column(*at);
                match column.len() {
                    len if len == rows => column.clone(),
                    _ => column.slice(0, rows),
                }
            })
            .collect();
        for (waiting, part) in self.waiting.iter_mut().zip(parts) {
            let more = part.num_rows() - rows;
            *waiting = (more > 0).then(|| part.slice(rows, more));
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Ok(Some(RecordBatch::try_new_with_options(
            schema.clone(),
            columns,
            &options,
        )?))
    }
}

/// The batches of a scan. `None` is a sign that it is getting on, for a filter can leave
/// nothing of many files.
pub type Batches = BoxStream<'static, iceberg::Result<Option<RecordBatch>>>;

/// Read `files`, in their order. `at_once` is how many at the same time, and with `first` only
/// the first rows are wanted: then nothing is read before it is asked for.
///
/// Returns the batches, and the room that is there for those that nobody has taken yet.
pub fn in_order(
    reader: ArrowReader,
    files: Vec<FileScanTask>,
    at_once: Option<usize>,
    first: bool,
) -> Result<(Batches, Room), Stopped> {
    let (on, threads) = threads()?;
    let (at_once, room) = if first {
        (1, Room::new(1, 0))
    } else {
        (at_once.unwrap_or(FILES.max(threads)), Room::usual())
    };
    let parts = if first { 1 } else { threads };
    let count = Reading::new(files.len());
    let batches = in_order_on(&on, reader, files, at_once, parts, &room, count);
    Ok((batches, room))
}

/// The same on the threads of `on`, with `at_once` files read ahead, each cut into so many
/// `parts` if it is large. `count` hears how far it is.
pub fn in_order_on(
    on: &Handle,
    reader: ArrowReader,
    files: Vec<FileScanTask>,
    at_once: usize,
    parts: usize,
    room: &Room,
    count: Arc<Reading>,
) -> Batches {
    let large = large();
    let cut = move |file: FileScanTask| -> Vec<Unit> {
        if parts < 2 {
            return vec![Unit::whole(file)];
        }
        if file.predicate().is_some() || !file.deletes().is_empty() {
            return file.split(large).into_iter().map(Unit::whole).collect();
        }
        let widths = file.project_field_ids().iter().map(|id| width(&file, *id));
        let bytes = widths.sum::<u64>() * file.record_count().unwrap_or(0);
        vec![if bytes > large {
            Unit::by_columns(file, parts)
        } else {
            Unit::whole(file)
        }]
    };
    let (on, shared) = (on.clone(), room.clone());
    let units = files.into_iter().flat_map(move |file| {
        let units = cut(file);
        let last = units.len();
        (1..)
            .zip(units)
            .map(move |(i, unit): (usize, Unit)| (unit, i == last))
    });
    futures::stream::iter(units)
        // Each starts here, up to `at_once` of them before the batches of the first are taken.
        .map(move |(unit, last)| {
            let (rows, end) = (count.clone(), count.clone());
            let batches = unit.start(&on, &reader, &shared).map_ok(move |batch| {
                rows.rows(batch.num_rows());
                Some(batch)
            });
            let end = futures::stream::once(async move {
                if last {
                    end.file();
                }
                Ok(None)
            });
            std::future::ready(batches.chain(end))
        })
        .buffered(at_once)
        .flatten()
        .boxed()
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{ArrayRef, Int32Array};

    use super::*;
    use crate::runtime::wait;

    /// A batch with a column for each name, that all have the values of `rows`.
    fn batch(names: &[&str], rows: std::ops::Range<i32>) -> RecordBatch {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(rows));
        RecordBatch::try_from_iter(names.iter().map(|name| (*name, values.clone()))).unwrap()
    }

    /// A task that decodes these batches, with so many KB of room for them.
    fn decoder(batches: Vec<iceberg::Result<RecordBatch>>, own: usize) -> Decoder {
        let (on, _) = threads().unwrap();
        Decoder::start(
            &on,
            futures::stream::iter(batches).boxed(),
            Room::new(own, 0),
        )
    }

    fn rows(batch: &RecordBatch) -> Vec<i32> {
        let columns = batch.columns().iter();
        let mut columns = columns.map(|c| c.as_primitive::<Int32Type>().values().to_vec());
        let first = columns.next().unwrap();
        assert!(columns.all(|column| column == first));
        first
    }

    #[test]
    fn columns_are_joined_in_their_order_whatever_the_batches() {
        let one = vec![Ok(batch(&["b", "d"], 0..5)), Ok(batch(&["b", "d"], 5..6))];
        let other = vec![
            Ok(batch(&["a"], 0..2)),
            Ok(batch(&["a"], 2..2)),
            Ok(batch(&["a"], 2..6)),
        ];
        let decoders = vec![decoder(one, 100), decoder(other, 100)];
        let mut joined = SideBySide::new(decoders, vec![(1, 0), (0, 0), (0, 1)]);
        let mut all = Vec::new();
        while let Some(batch) = wait(joined.next()).unwrap().unwrap() {
            let schema = batch.schema();
            let names: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
            assert_eq!(names, ["a", "b", "d"]);
            all.push(rows(&batch));
        }
        assert_eq!(all, [vec![0, 1], vec![2, 3, 4], vec![5]]);
    }

    #[test]
    fn columns_with_different_numbers_of_rows_are_an_error() {
        let decoders = vec![
            decoder(vec![Ok(batch(&["a"], 0..2)), Ok(batch(&["a"], 2..3))], 100),
            decoder(vec![Ok(batch(&["b"], 0..2))], 100),
        ];
        let mut joined = SideBySide::new(decoders, vec![(0, 0), (1, 0)]);
        assert_eq!(wait(joined.next()).unwrap().unwrap().unwrap().num_rows(), 2);
        let e = wait(joined.next()).unwrap().unwrap_err();
        assert!(e.to_string().contains("different numbers of rows"), "{e}");
    }

    #[test]
    fn a_task_is_ahead_by_as_much_as_there_is_room_for() {
        // Each batch is some KB, and there is room for one.
        let batches = (0..5).map(|_| Ok(batch(&["a"], 0..1000))).collect();
        let mut one = decoder(batches, 1);
        let ahead = |one: &Decoder| {
            std::thread::sleep(std::time::Duration::from_millis(100));
            one.batches.len()
        };
        assert_eq!(ahead(&one), 1);
        assert!(wait(one.next()).unwrap().unwrap().is_some());
        assert_eq!(ahead(&one), 1);
        for _ in 0..4 {
            assert!(wait(one.next()).unwrap().unwrap().is_some());
        }
        assert!(wait(one.next()).unwrap().unwrap().is_none());

        // The room that all share lets it go on.
        let (on, _) = threads().unwrap();
        let batches = (0..5).map(|_| Ok(batch(&["a"], 0..1000)));
        let room = Room::new(1, 0);
        let one = Decoder::start(&on, futures::stream::iter(batches).boxed(), room.clone());
        assert_eq!(ahead(&one), 1);
        room.unlimited();
        assert_eq!(ahead(&one), 5);
    }

    #[test]
    fn how_a_task_ends_is_not_lost() {
        let e = || iceberg::Error::new(ErrorKind::Unexpected, "no such file");
        let mut fails = decoder(vec![Ok(batch(&["a"], 0..1)), Err(e())], 100);
        assert!(wait(fails.next()).unwrap().unwrap().is_some());
        assert_eq!(
            wait(fails.next()).unwrap().unwrap_err().message(),
            "no such file"
        );

        let (on, _) = threads().unwrap();
        let batches = futures::stream::iter(0..2).map(|i| match i {
            0 => Ok(batch(&["a"], 0..1)),
            _ => std::panic::resume_unwind(Box::new("a bug".to_string())),
        });
        let mut panics = Decoder::start(&on, batches.boxed(), Room::new(100, 0));
        assert!(wait(panics.next()).unwrap().unwrap().is_some());
        let e = wait(panics.next()).unwrap().unwrap_err();
        assert!(
            e.to_string().contains("panicked while reading: a bug"),
            "{e}"
        );
    }
}
