//! Changing rows that are there.
//!
//! A data file is never changed. The files with rows that go are written again without
//! them, and one commit swaps the new files for the old: copy on write. Which rows go is
//! found by a scan with the same filter, so what is deleted is what the scan would have
//! returned.
//!
//! A change is worked out from the table as the user's handle has it, and another writer may
//! commit first. `Base` remembers what the change was worked out from, and looks at the table
//! again in each attempt to commit it. A commit that leaves these files and their rows alone,
//! such as an append to another partition, is not in the way. Any other is a conflict.
//!
//! From format version 3 on a row has a number for as long as it is in the table, and the number
//! of the commit that last changed it. Iceberg gives both to new rows without their being in a
//! file. A row that moves to another file takes them along, as columns; see `with_row_ids()`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::compute::filter_record_batch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, RecordBatch};
use extendr_api::prelude::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReader;
use iceberg::expr::Predicate;
use iceberg::metadata_columns::{
    RESERVED_FIELD_ID_POS, last_updated_sequence_number_field, row_id_field,
};
use iceberg::scan::{ArrowRecordBatchStream, FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
    ManifestContentType, ManifestStatus, PartitionSpecRef, PrimitiveLiteral, Schema, SchemaRef,
    Struct, TableMetadata,
};
use iceberg::table::Table;
use iceberg::transaction::{ActionCommit, ApplyTransactionAction, CustomAction};
use iceberg::{CommitErrorKind, ErrorKind};
use roaring::RoaringTreemap;

use crate::align::Aligner;
use crate::commit::{Written, commit, same_table};
use crate::errors::{RError, RResult, ctx};
use crate::predicate::build_predicate;
use crate::progress::Reading;
use crate::read::{Batches, Room, in_order_on};
use crate::runtime::{Progress, block_on, internal, run_all, threads};
use crate::scan::{reader_options, usual_batch_size};
use crate::table::{RTable, ReadAt, parse_json};
use crate::write::{Incoming, Joining, Output, Settings, Sink, check_writable, write_all};

/// The rows that a change is about.
#[derive(Clone)]
pub struct Scope {
    /// The branch they are in, or `None` for the table's current state.
    pub branch: Option<String>,
    /// `None` is for every row.
    pub filter: Option<Predicate>,
    /// Only the files in these partitions, by their values with `one_zero()`.
    pub partitions: Option<Arc<HashSet<Struct>>>,
    /// Only these files.
    pub paths: Option<Arc<HashSet<String>>>,
}

impl Scope {
    pub fn everything(branch: &Option<String>) -> Self {
        Self {
            branch: branch.clone(),
            filter: None,
            partitions: None,
            paths: None,
        }
    }

    /// The data files of `table` that may have such rows, in the order of their paths.
    pub async fn files(&self, table: &Table) -> iceberg::Result<Vec<FileScanTask>> {
        // See `configure()` in scan.rs for the case.
        let mut scan = table.scan().with_case_sensitive(true).select_all();
        if let Some(branch) = &self.branch {
            scan = scan.use_ref(branch.clone());
        }
        if let Some(filter) = &self.filter {
            scan = scan.with_filter(filter.clone());
        }
        let mut files: Vec<FileScanTask> = scan.build()?.plan_files().await?.try_collect().await?;
        if let Some(partitions) = &self.partitions {
            files.retain(|file| {
                file.partition()
                    .is_some_and(|p| partitions.contains(&one_zero(p)))
            });
        }
        if let Some(paths) = &self.paths {
            files.retain(|file| paths.contains(file.data_file_path()));
        }
        files.sort_by(|a, b| a.data_file_path().cmp(b.data_file_path()));
        Ok(files)
    }
}

/// The same partition with 0 for -0. Iceberg has them apart, and for R they are equal.
fn one_zero(partition: &Struct) -> Struct {
    use PrimitiveLiteral::{Double, Float};
    let one = |value: &Literal| match value {
        Literal::Primitive(Float(x)) => Literal::Primitive(Float(*x + 0.0)),
        Literal::Primitive(Double(x)) => Literal::Primitive(Double(*x + 0.0)),
        other => other.clone(),
    };
    partition.iter().map(|value| value.map(one)).collect()
}

/// The columns of rows that move to another file of the table: `schema`, and from format version 3
/// on those that say which row it is and which commit changed it last.
pub fn with_row_ids(metadata: &TableMetadata, schema: &SchemaRef) -> RResult<SchemaRef> {
    if metadata.format_version() < FormatVersion::V3 {
        return Ok(schema.clone());
    }
    let fields = schema.as_struct().fields().iter();
    let fields = fields.chain([row_id_field(), last_updated_sequence_number_field()]);
    Schema::builder()
        .with_fields(fields.cloned())
        .build()
        .map(Arc::new)
        .map_err(|e| ctx("the table's rows cannot be written again", e))
}

/// Whether a delete file is one of the deletion vectors in it, which format version 3 has. Each
/// is for one data file, and goes with that.
fn is_vector(delete: &DataFile) -> bool {
    delete.file_format() == DataFileFormat::Puffin
}

/// What a change was worked out from.
struct Base {
    scope: Scope,
    /// The columns, as the names in the filter mean them.
    schema: SchemaRef,
    snapshot: Option<i64>,
    /// Every data file of the scope, with the delete files that apply to it.
    files: Vec<(String, Vec<String>)>,
    /// Those that the change removes.
    removed: HashSet<String>,
    /// Delete files that apply to no other data file and are removed as well. If one holds several
    /// deletion vectors, it is here once for each.
    deletes: Vec<DataFile>,
    /// The new files have the rows of the removed ones, and no delete file stays that applies
    /// to nothing, whether or not it did before.
    same_rows: bool,
}

impl Base {
    /// Whether the change can be made to `table`, which other writers may have changed.
    async fn holds_for(&self, table: &Table) -> iceberg::Result<()> {
        if head(table.metadata(), &self.scope.branch) == self.snapshot {
            return Ok(());
        }
        let changed = |what: &str| {
            iceberg::Error::new(
                ErrorKind::Commit(CommitErrorKind::Conflict),
                format!(
                    "{what} have changed since the table was opened.\n\
                     Another writer did that, or an earlier call whose result was not assigned, as \
                     `tbl <- icebergr_delete(tbl, ...)` does.\n\
                     icebergr_reload() has the table as it is now. With `conflict = \"retry\"` the \
                     change is made to that, as often as it takes."
                ),
            )
        };
        let now = table.metadata().current_schema();
        let same = |name: &str, id: i32| now.field_by_name(name).is_some_and(|f| f.id == id);
        let mut columns = self.schema.as_struct().fields().iter();
        if !columns.all(|f| same(&f.name, f.id)) {
            return Err(changed("the table's columns"));
        }
        if listed(&self.scope.files(table).await?) != self.files {
            return Err(changed(
                "the rows that this is about, or the files they are in,",
            ));
        }
        if !self.deletes.is_empty() {
            let branch = &self.scope.branch;
            let needed = needed(table, branch, &self.removed).await?;
            let mut goes = !self.deletes.iter().any(|d| needed.contains(d.file_path()));
            if self.same_rows {
                let there = delete_files(table, branch).await?;
                let there: HashSet<&str> = there.iter().map(|d| d.file_path()).collect();
                goes &= self.deletes.iter().all(|d| there.contains(d.file_path()));
            }
            if !goes {
                return Err(changed("the files that the rows are in"));
            }
        }
        Ok(())
    }
}

/// The snapshot that a branch is at, or the table, if it has one.
pub fn head(metadata: &TableMetadata, branch: &Option<String>) -> Option<i64> {
    match branch {
        Some(name) => metadata.refs().get(name).map(|branch| branch.snapshot_id),
        None => metadata.current_snapshot_id(),
    }
}

fn listed(files: &[FileScanTask]) -> Vec<(String, Vec<String>)> {
    let deletes = |file: &FileScanTask| {
        let mut paths: Vec<String> = file
            .deletes()
            .iter()
            .map(|d| d.file_path().to_string())
            .collect();
        paths.sort_unstable();
        paths
    };
    files
        .iter()
        .map(|file| (file.data_file_path().to_string(), deletes(file)))
        .collect()
}

/// Every delete file that a branch has.
async fn delete_files(table: &Table, branch: &Option<String>) -> iceberg::Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let snapshot = head(metadata, branch).and_then(|id| metadata.snapshot_by_id(id));
    let Some(snapshot) = snapshot else {
        return Ok(Vec::new());
    };
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut files = Vec::new();
    for manifest in list.entries() {
        if manifest.content != ManifestContentType::Deletes {
            continue;
        }
        let manifest = table.manifest_reader().read(manifest).await?;
        for entry in manifest.entries() {
            if entry.status() != ManifestStatus::Deleted {
                files.push(entry.data_file().clone());
            }
        }
    }
    Ok(files)
}

/// The delete files of a branch that apply to nothing once these data files are `removed`. One
/// that holds several deletion vectors is there once for each, if none of them does.
pub async fn idle_deletes(
    table: &Table,
    branch: &Option<String>,
    removed: &HashSet<String>,
) -> iceberg::Result<Vec<DataFile>> {
    let mut deletes = delete_files(table, branch).await?;
    if !deletes.is_empty() {
        let needed = needed(table, branch, removed).await?;
        deletes.retain(|delete| !needed.contains(delete.file_path()));
    }
    deletes.sort_by(|a, b| a.file_path().cmp(b.file_path()));
    Ok(deletes)
}

/// The delete files that apply to any other data file than the `removed` ones.
async fn needed(
    table: &Table,
    branch: &Option<String>,
    removed: &HashSet<String>,
) -> iceberg::Result<HashSet<String>> {
    let files = Scope::everything(branch).files(table).await?;
    Ok(files
        .iter()
        .filter(|file| !removed.contains(file.data_file_path()))
        .flat_map(|file| file.deletes())
        .map(|delete| delete.file_path().to_string())
        .collect())
}

/// Reads a data file as a scan does: with the columns that the table has now, and without
/// the rows that a delete file has deleted.
#[derive(Clone)]
pub struct FileReader {
    reader: ArrowReader,
    count: Arc<Reading>,
}

impl FileReader {
    /// `files` is how many of them there are to read.
    fn new(tbl: &RTable, branch: &Option<String>, files: usize) -> Self {
        let at = match branch {
            Some(name) => ReadAt::Branch(name.clone()),
            None => ReadAt::Current,
        };
        let options = reader_options(usual_batch_size(tbl, &at, None), None, true, true);
        Self {
            reader: tbl.table.reader_builder().with_options(options).build(),
            count: Reading::new(files),
        }
    }

    /// One of the files needs no more reading.
    pub fn done_with_one(&self) {
        self.count.file();
    }

    /// All rows of `files`, one file after another, with the columns that have these ids.
    /// `None` is a sign that it is getting on. What waits to be taken shares the `room`.
    pub fn read_all(
        &self,
        files: Vec<FileScanTask>,
        columns: impl IntoIterator<Item = i32>,
        room: &Room,
    ) -> iceberg::Result<Batches> {
        /// Other tasks do the same at the same time.
        const FILES: usize = 2;
        let (on, threads) = threads().map_err(|e| internal(e.to_string()))?;
        let columns: Vec<i32> = columns.into_iter().collect();
        let files = files.into_iter().map(|file| {
            file.without_predicate()
                .with_project_field_ids(columns.clone())
        });
        Ok(in_order_on(
            &on,
            self.reader.clone(),
            files.collect(),
            FILES,
            threads,
            room,
            self.count.clone(),
        ))
    }

    /// The columns with these ids, and after them the place of each row in the file. The rows
    /// are those that match the file's predicate, if it has one.
    pub fn read(
        &self,
        file: FileScanTask,
        columns: impl IntoIterator<Item = i32>,
    ) -> iceberg::Result<ArrowRecordBatchStream> {
        let columns = columns.into_iter().chain([RESERVED_FIELD_ID_POS]).collect();
        let file = Ok(file.with_project_field_ids(columns));
        let files = futures::stream::iter([file]).boxed();
        Ok(self.reader.clone().read(files)?.stream())
    }
}

/// A batch of `FileReader::read()`, taken apart into the columns and the places of the rows.
pub fn with_places(mut batch: RecordBatch) -> iceberg::Result<(RecordBatch, Vec<u64>)> {
    let places = batch.remove_column(batch.num_columns() - 1);
    let Some(places) = places.as_primitive_opt::<Int64Type>() else {
        return Err(iceberg::Error::new(
            ErrorKind::Unexpected,
            "internal error: the places of the rows are missing",
        ));
    };
    Ok((batch, places.values().iter().map(|at| *at as u64).collect()))
}

/// What goes from a data file.
pub enum Goes {
    Nothing,
    /// All of it, with so many rows in it, or `None` if they could not be counted.
    File(Option<u64>),
    /// The rows at these places.
    Rows(RoaringTreemap),
}

/// What goes from a file if all of its rows do that match its predicate.
async fn matching(
    reader: FileReader,
    file: FileScanTask,
    progress: Progress,
) -> iceberg::Result<Goes> {
    let whole = file.partition_matches_predicate().unwrap_or(false);
    let deletes = !file.deletes().is_empty();
    let records = file.record_count();
    if whole && !deletes && records.is_some() {
        return Ok(Goes::File(records));
    }
    let file = if whole {
        file.without_predicate()
    } else {
        file
    };
    let found = async {
        let mut found = RoaringTreemap::new();
        let mut batches = reader.read(file, [])?;
        while let Some(batch) = batches.try_next().await? {
            found.extend(with_places(batch)?.1);
            progress.made();
        }
        iceberg::Result::Ok(found)
    };
    Ok(match found.await {
        Ok(found) if whole => Goes::File(Some(found.len())),
        // To drop a file it need not be readable.
        Err(_) if whole => Goes::File(None),
        Err(e) => return Err(e),
        Ok(found) => all_or_some(found, records.filter(|_| !deletes)),
    })
}

/// These rows, of a file that has so many if none of them is deleted.
pub fn all_or_some(rows: RoaringTreemap, records: Option<u64>) -> Goes {
    match rows.len() {
        0 => Goes::Nothing,
        n if records == Some(n) => Goes::File(Some(n)),
        _ => Goes::Rows(rows),
    }
}

/// How the rows are written that stay.
#[derive(Clone)]
struct Keep {
    reader: FileReader,
    output: Output,
    /// How the table is partitioned now.
    spec: PartitionSpecRef,
    max_partitions: usize,
}

impl Keep {
    /// Write a file again without the rows that are `gone`. No file is made for no rows.
    async fn write(
        self,
        file: FileScanTask,
        gone: RoaringTreemap,
        progress: Progress,
    ) -> iceberg::Result<Vec<DataFile>> {
        let schema = self.output.schema().clone();
        let columns: Vec<i32> = schema.as_struct().fields().iter().map(|f| f.id).collect();
        // The value of a partition arrives as a run, and is written as a column.
        let mut aligner = Aligner::new(schema, false, false).map_err(|e| e.into_iceberg())?;
        let mut batches = self
            .reader
            .read(file.clone().without_predicate(), columns)?;
        let mut sink = None;
        while let Some(batch) = batches.try_next().await? {
            progress.made();
            let (rows, places) = with_places(batch)?;
            let stays: BooleanArray = places.iter().map(|at| Some(!gone.contains(*at))).collect();
            if stays.true_count() == 0 {
                continue;
            }
            let rows = aligner.align(&rows).map_err(|e| e.into_iceberg())?;
            let rows = filter_record_batch(&rows, &stays)?;
            let sink = match &mut sink {
                Some(sink) => sink,
                None => sink.insert(self.sink(&file).await?),
            };
            for piece in sink.pieces(&rows).map_err(|e| e.into_iceberg())? {
                sink.write(piece).await?;
                progress.made();
            }
        }
        match sink {
            Some(sink) => sink.close().await,
            None => Ok(Vec::new()),
        }
    }

    /// The rows stay in their partition and in their order.
    async fn sink(&self, file: &FileScanTask) -> iceberg::Result<Sink> {
        let order = file.sort_order().map(|order| order.as_ref());
        let (spec, values) = (file.partition_spec(), file.partition());
        self.output
            .same_partition(spec, values, order, &self.spec, self.max_partitions)
            .await
    }
}

/// A change to rows that are there.
pub struct Rewrite<'a> {
    tbl: &'a RTable,
    settings: &'a Settings,
    what: &'static str,
    base: Base,
    /// The files that may have rows of the scope.
    pub files: Vec<FileScanTask>,
    pub reader: FileReader,
    written: Written,
}

/// What became of a change.
pub struct Changed {
    /// The table after it, or `None` if there was nothing to change.
    pub table: Option<ExternalPtr<RTable>>,
    /// How many rows are gone, if they could be counted.
    pub deleted: Option<u64>,
    /// How many files were written again, and how many removed whole.
    pub rewritten: usize,
    pub dropped: usize,
}

impl Changed {
    pub const NOTHING: Changed = Changed {
        table: None,
        deleted: Some(0),
        rewritten: 0,
        dropped: 0,
    };

    /// For R, with what else there is to say.
    pub fn report(self, more: impl IntoIterator<Item = (&'static str, u64)>) -> List {
        let count = |n: u64| Robj::from(n as f64);
        let mut report = vec![
            ("ptr", self.table.map_or_else(|| ().into(), Robj::from)),
            ("deleted", self.deleted.map_or(f64::NAN.into(), count)),
            ("rewritten", count(self.rewritten as u64)),
            ("dropped", count(self.dropped as u64)),
        ];
        report.extend(more.into_iter().map(|(name, n)| (name, count(n))));
        List::from_pairs(report)
    }
}

impl<'a> Rewrite<'a> {
    /// `now` is the table as the catalog has it, and `written` hears of every file.
    pub fn new(
        tbl: &'a RTable,
        now: &Table,
        settings: &'a Settings,
        what: &'static str,
        scope: Scope,
        written: &Written,
    ) -> RResult<Self> {
        let files = block_on(scope.files(&tbl.table)).map_err(|e| ctx(what, e))?;
        let base = Base {
            schema: tbl.metadata().current_schema().clone(),
            snapshot: head(tbl.metadata(), &scope.branch),
            files: listed(&files),
            removed: HashSet::new(),
            deletes: Vec::new(),
            same_rows: false,
            scope,
        };
        // Ask before the work, and not only after it.
        block_on(base.holds_for(now)).map_err(|e| ctx(what, e))?;
        Ok(Self {
            reader: FileReader::new(tbl, &settings.branch, files.len()),
            tbl,
            settings,
            what,
            base,
            files,
            written: written.clone(),
        })
    }

    /// Take all files of the scope out for `new` ones that have the same rows, and commit that.
    /// Delete files go that then apply to nothing.
    ///
    /// The files that were written are removed again if this fails.
    pub fn commit_same_rows(mut self, new: Vec<DataFile>) -> RResult<ExternalPtr<RTable>> {
        self.base.same_rows = true;
        let written = self.written.clone();
        let paths = self
            .files
            .iter()
            .map(|file| file.data_file_path().to_string());
        self.base.removed = paths.collect();
        let removed = self.removed_files().map_err(|e| written.remove(e))?;
        self.swap(removed, new, None)
    }

    /// What goes from each file if every row of the scope does.
    pub fn matching(&self) -> RResult<Vec<Goes>> {
        let reader = &self.reader;
        run_all(self.files.clone(), |file, progress| {
            let count = reader.clone();
            matching(reader.clone(), file, progress).inspect(move |_| count.done_with_one())
        })
        .map_err(|e| ctx(self.what, e))
    }

    /// Take from each file what `goes`, add the files `new`, and commit that.
    ///
    /// The files that were written are removed again if this fails.
    pub fn commit(
        mut self,
        goes: Vec<Goes>,
        new: Vec<DataFile>,
        joining: Option<&Joining>,
    ) -> RResult<Changed> {
        let counts = goes.iter().map(|goes| match goes {
            Goes::Nothing => Some(0),
            Goes::File(rows) => *rows,
            Goes::Rows(rows) => Some(rows.len()),
        });
        let deleted: Option<u64> = counts.sum();
        if new.is_empty() && deleted == Some(0) {
            return Ok(Changed::NOTHING);
        }
        let written = self.written.clone();
        let (kept, rewritten, dropped) = self.keep(goes).map_err(|e| written.remove(e))?;
        let removed = self.removed_files().map_err(|e| written.remove(e))?;
        let new = new.into_iter().chain(kept).collect();
        let table = self.swap(removed, new, joining)?;
        Ok(Changed {
            table: Some(table),
            deleted,
            rewritten,
            dropped,
        })
    }

    /// Commit that the files `removed` go, with the delete files that `removed_files()` has
    /// found, and that `new` come.
    fn swap(
        self,
        removed: Vec<DataFile>,
        new: Vec<DataFile>,
        joining: Option<&Joining>,
    ) -> RResult<ExternalPtr<RTable>> {
        let same_rows = self.base.same_rows;
        let mut deletes = self.base.deletes.clone();
        // The deletion vector of a data file goes with it, and cannot be named beside it.
        deletes.retain(|delete| {
            let of = delete.referenced_data_file();
            !(is_vector(delete) && of.is_some_and(|of| self.base.removed.contains(&of)))
        });
        let base = Arc::new(self.base);
        let branch = self.settings.branch.clone();
        commit(self.tbl, self.what, Some(&self.written), |tx| {
            let holds = CustomAction::with_table(move |now| {
                let base = base.clone();
                async move {
                    base.holds_for(&now).await?;
                    Ok(ActionCommit::new(Vec::new(), Vec::new()))
                }
            });
            let mut tx = holds.apply(tx)?;
            if let Some(joining) = joining {
                tx = joining.apply(tx)?;
            }
            let mut change = tx
                .overwrite()
                .add_data_files(new)
                .delete_data_files(removed)
                .remove_delete_files(deletes)
                .set_snapshot_properties(self.settings.properties.clone());
            if same_rows {
                // The lists of files are put together as well, however few they are.
                change = change
                    .rows_stay_as_they_are()
                    .with_manifest_min_merge_count(1);
            }
            if let Some(branch) = branch {
                change = change.to_branch(branch);
            }
            change.apply(tx)
        })
    }

    /// Write the rows that stay of files that do not stay as they are. Returns the new files,
    /// how many files were written again, and how many had no row left.
    fn keep(&mut self, mut goes: Vec<Goes>) -> RResult<(Vec<DataFile>, usize, usize)> {
        // A file is removed by its path. If the table has it more than once, all of them go,
        // and those with rows to keep are written again.
        let mut touched: HashMap<&str, bool> = HashMap::new();
        for (file, goes) in self.files.iter().zip(&goes) {
            *touched.entry(file.data_file_path()).or_default() |= !matches!(goes, Goes::Nothing);
        }
        for (file, goes) in self.files.iter().zip(&mut goes) {
            if matches!(goes, Goes::Nothing) && touched[file.data_file_path()] {
                *goes = Goes::Rows(RoaringTreemap::new());
            }
        }
        self.base.removed = touched
            .into_iter()
            .filter(|(_, touched)| *touched)
            .map(|(path, _)| path.to_string())
            .collect();

        let mut whole = 0;
        let mut again = Vec::new();
        for (file, goes) in self.files.iter().zip(goes) {
            match goes {
                Goes::Nothing => {}
                Goes::File(_) => whole += 1,
                Goes::Rows(rows) => again.push((file.clone(), rows)),
            }
        }
        let metadata = self.tbl.metadata();
        let keep = Keep {
            reader: self.reader.clone(),
            output: Output::new(
                &self.tbl.table,
                with_row_ids(metadata, metadata.current_schema())?,
                self.settings,
                &self.written,
            )?,
            spec: metadata.default_partition_spec().clone(),
            max_partitions: self.settings.max_partitions,
        };
        let kept = run_all(again, |(file, gone), progress| {
            keep.clone().write(file, gone, progress)
        })
        .map_err(|e| ctx(self.what, e))?;
        let rewritten = kept.iter().filter(|files| !files.is_empty()).count();
        whole += kept.len() - rewritten;
        Ok((kept.into_iter().flatten().collect(), rewritten, whole))
    }

    /// The data files that go. Looks for the delete files that go with them, too.
    fn removed_files(&mut self) -> RResult<Vec<DataFile>> {
        let removed = &self.base.removed;
        let mut seen = HashSet::new();
        let files: Vec<&FileScanTask> = self
            .files
            .iter()
            .filter(|file| removed.contains(file.data_file_path()))
            .filter(|file| seen.insert(file.data_file_path()))
            .collect();
        let (table, branch) = (&self.tbl.table, &self.settings.branch);
        let deletes = if self.base.same_rows {
            block_on(idle_deletes(table, branch, removed)).map_err(|e| ctx(self.what, e))?
        } else {
            let mut deletes: HashMap<&str, &FileScanTaskDeleteFile> = HashMap::new();
            for delete in files.iter().flat_map(|file| file.deletes()) {
                if delete.file_format() != DataFileFormat::Puffin {
                    deletes.insert(delete.file_path(), delete);
                }
            }
            if !deletes.is_empty() {
                let needed = block_on(needed(table, branch, removed));
                let needed = needed.map_err(|e| ctx(self.what, e))?;
                deletes.retain(|path, _| !needed.contains(*path));
            }
            let mut deletes: Vec<_> = deletes.into_values().collect();
            deletes.sort_by(|a, b| a.file_path().cmp(b.file_path()));
            let deletes = deletes.into_iter().map(delete_file);
            deletes
                .collect::<Result<_, _>>()
                .map_err(|e| ctx(self.what, e))?
        };
        let files = files.into_iter().map(data_file).collect::<Result<_, _>>();
        self.base.deletes = deletes;
        files.map_err(|e| ctx(self.what, e))
    }
}

/// A data file as something to remove, which happens by its path.
fn data_file(file: &FileScanTask) -> iceberg::Result<DataFile> {
    let mut of = DataFileBuilder::default();
    of.content(DataContentType::Data)
        .file_path(file.data_file_path().to_string())
        .file_format(file.data_file_format())
        .record_count(file.record_count().unwrap_or(0))
        .file_size_in_bytes(file.file_size_in_bytes());
    if let (Some(spec), Some(values)) = (file.partition_spec(), file.partition()) {
        of.partition_spec_id(spec.spec_id())
            .partition(values.clone());
    }
    built(&of)
}

fn delete_file(file: &FileScanTaskDeleteFile) -> iceberg::Result<DataFile> {
    let mut of = DataFileBuilder::default();
    of.content(file.file_type())
        .file_path(file.file_path().to_string())
        .file_format(DataFileFormat::Parquet)
        .record_count(file.record_count().unwrap_or(0))
        .file_size_in_bytes(0);
    built(&of)
}

fn built(file: &DataFileBuilder) -> iceberg::Result<DataFile> {
    file.build().map_err(|e| {
        iceberg::Error::new(ErrorKind::Unexpected, "internal error: an incomplete file")
            .with_source(e)
    })
}

/// Refuse a table whose rows cannot be changed, before anything is written.
pub fn check_rewritable(tbl: &RTable, settings: &Settings, what: &str) -> RResult<()> {
    tbl.check_unrestricted()?;
    check_writable(tbl, settings, what)
}

/// Delete the rows for which the filter is TRUE.
#[extendr]
fn rs_table_delete(
    tbl: ExternalPtr<RTable>,
    settings: &str,
    filter_json: Nullable<String>,
) -> RResult<List> {
    let what = "could not delete the rows";
    let settings: Settings = parse_json(settings, "settings")?;
    check_rewritable(&tbl, &settings, "delete rows from")?;
    let scope = Scope {
        filter: filter(&tbl, filter_json)?,
        ..Scope::everything(&settings.branch)
    };
    let now = same_table(&tbl, what)?;
    let written = Written::new(tbl.table.file_io().clone());
    let change = Rewrite::new(&tbl, &now, &settings, what, scope, &written)?;
    let goes = change.matching()?;
    Ok(change.commit(goes, Vec::new(), None)?.report([]))
}

/// Put the rows of a stream in the place of others: those for which the filter is TRUE, or
/// all of the partitions that the new rows are in, or simply all.
#[extendr]
fn rs_table_overwrite(
    tbl: ExternalPtr<RTable>,
    stream_addr: &str,
    new_columns_addr: Nullable<String>,
    settings: &str,
    filter_json: Nullable<String>,
    dynamic: bool,
) -> RResult<List> {
    let what = "could not overwrite the rows";
    let settings: Settings = parse_json(settings, "settings")?;
    check_rewritable(&tbl, &settings, "overwrite rows of")?;
    let scope = Scope {
        filter: filter(&tbl, filter_json)?,
        ..Scope::everything(&settings.branch)
    };
    if dynamic {
        one_partitioning(&tbl, &scope, what)?;
    }
    let now = same_table(&tbl, what)?;
    let joining = Joining::new(&tbl, &now, new_columns_addr)?;
    let mut rows = Incoming::new(stream_addr, joining.schema.clone(), &settings)?;
    let written = Written::new(tbl.table.file_io().clone());
    let output = Output::new(&tbl.table, joining.schema.clone(), &settings, &written)?;
    let find = |scope| {
        let change = Rewrite::new(&tbl, &now, &settings, what, scope, &written)?;
        let goes = change.matching()?;
        RResult::Ok((change, goes))
    };
    // What goes is found first if the new rows have no say in it: it takes less time than
    // writing them, and may fail.
    let found = if dynamic {
        None
    } else {
        Some(find(scope.clone())?)
    };

    let write = || {
        let new = write_all(rows.batches(), &output, &tbl.table, &settings)?;
        let (change, goes) = match found {
            Some(found) => found,
            None => {
                let partitions = new.iter().map(|file| one_zero(file.partition()));
                find(Scope {
                    partitions: Some(Arc::new(partitions.collect())),
                    ..scope
                })?
            }
        };
        RResult::Ok((change, goes, new))
    };
    let (change, goes, new) = write().map_err(|e| written.remove(e))?;
    let added = new.iter().map(|file| file.record_count()).sum();
    Ok(change
        .commit(goes, new, Some(&joining))?
        .report([("added", added)]))
}

/// `None` for every row.
pub fn filter(tbl: &RTable, json: Nullable<String>) -> RResult<Option<Predicate>> {
    let NotNull(json) = json else {
        return Ok(None);
    };
    let filter = build_predicate(&json, tbl.metadata().current_schema(), true)?;
    Ok(Some(filter).filter(|filter| *filter != Predicate::AlwaysTrue))
}

/// Refuse to replace whole partitions if it is not clear which these are.
fn one_partitioning(tbl: &RTable, all: &Scope, what: &str) -> RResult<()> {
    let spec = tbl.metadata().default_partition_spec();
    if spec.is_unpartitioned() {
        return Err(RError::new(
            "`partitions = \"dynamic\"` replaces the partitions that the data has rows for, and \
             the table is not partitioned.\n\
             Leave it out to replace all rows, or say which ones with `where`.",
        ));
    }
    let files = block_on(all.files(&tbl.table)).map_err(|e| ctx(what, e))?;
    let own = |file: &FileScanTask| file.partition_spec().map(|spec| spec.spec_id());
    if files.iter().any(|file| own(file) != Some(spec.spec_id())) {
        return Err(RError::new(
            "`partitions = \"dynamic\"` replaces the partitions that the data has rows for, and \
             some files of the table are from before it was partitioned as it is now.\n\
             Say which rows to replace with `where`.",
        ));
    }
    Ok(())
}

extendr_module! {
    mod rewrite;
    fn rs_table_delete;
    fn rs_table_overwrite;
}
