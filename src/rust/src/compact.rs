//! Putting small files together.
//!
//! To read a file costs a request, a footer and at least one row group, so many small ones are
//! slow. So is a file with rows that a delete file has deleted since: they are read and left
//! out again each time. A compaction writes the rows of such files again, in files of the size
//! that the table asks for. The rows stay what they are, and the snapshot says so.
//!
//! What is too small or too large, and when it is worth the work, is as in Spark's
//! `rewrite_data_files`. A table that both of them look after is then not written back and
//! forth.

use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;

use arrow::compute::interleave_record_batch;
use arrow_array::RecordBatch;
use extendr_api::prelude::*;
use futures::TryStreamExt;
use iceberg::ErrorKind;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, PartitionSpec, PartitionSpecRef, SortOrderRef, Struct};
use tokio::sync::Semaphore;

use crate::align::Aligner;
use crate::commit::{Written, same_table};
use crate::errors::{RError, RResult, ctx};
use crate::read::{Batches, Room};
use crate::rewrite::{
    FileReader, Rewrite, Scope, check_rewritable, filter, idle_deletes, with_row_ids,
};
use crate::runtime::{Progress, block_on, internal, run_all};
use crate::scan::by_age;
use crate::sort::sorted_places;
use crate::table::{RTable, parse_json};
use crate::write::{Output, Settings, Sink};

/// So many files of a partition that are too small are worth the work, whatever they add up to.
const FILES: usize = 5;

/// How many MB of files are in memory at the same time to be sorted. They take several times as
/// much there. What goes into one file has to be there together, so one that is larger is
/// sorted while no other is.
const SORTING_MB: u32 = 256;

/// How many bytes a file should have.
#[derive(Clone, Copy)]
struct Size(u64);

impl Size {
    /// Files that are left as they are: from three quarters of it to nine fifths.
    fn right(self) -> RangeInclusive<u64> {
        let twentieths = |n| self.0.saturating_mul(n) / 20;
        twentieths(15)..=twentieths(36)
    }

    /// Into how many files so many bytes go. They have the right size then, or it is one that is
    /// too small.
    fn files(self, bytes: u64) -> u64 {
        (bytes.saturating_add(self.0 / 2) / self.0).max(1)
    }
}

/// Files whose rows are written again together.
struct Group {
    /// The partition that they are in and stay in. `None` if the table has none, or if the files
    /// are from before it had those that it has now.
    partition: Option<Struct>,
    /// Oldest first.
    files: Vec<FileScanTask>,
}

impl Group {
    fn bytes(&self) -> u64 {
        self.files
            .iter()
            .map(|file| file.file_size_in_bytes())
            .sum()
    }

    /// With the rows that a delete file has deleted.
    fn rows(&self) -> u64 {
        let rows = self.files.iter().map(|file| file.record_count());
        rows.map(|rows| rows.unwrap_or(0)).sum()
    }

    fn has_deletes(&self) -> bool {
        self.files.iter().any(|file| !file.deletes().is_empty())
    }

    /// How many different delete files apply to them.
    fn deletes(&self) -> u64 {
        let deletes = self.files.iter().flat_map(|file| file.deletes());
        let paths: HashSet<&str> = deletes.map(|delete| delete.file_path()).collect();
        paths.len() as u64
    }

    fn is_worth_it(&self, size: Size) -> bool {
        let (n, bytes) = (self.files.len(), self.bytes());
        self.has_deletes() || n >= FILES || (n > 1 && bytes > size.0) || bytes > *size.right().end()
    }

    /// How many rows go into each new file. No more than the 32 bits that number them while they
    /// are sorted, which only matters for rows of less than two bits each.
    fn rows_per_file(&self, size: Size) -> usize {
        let rows = self.rows().div_ceil(size.files(self.bytes()));
        usize::try_from(rows.clamp(1, 1 << 31)).unwrap_or(usize::MAX)
    }

    /// Whether the rows are in this order already.
    fn is_sorted(&self, order: &SortOrderRef) -> bool {
        match &self.files[..] {
            [file] => file.sort_order().is_some_and(|own| own == order),
            _ => false,
        }
    }
}

/// The groups of files to write again: those of the wrong size and those with deleted rows, or
/// simply all if they are `named`. `spec` is how the table is partitioned now.
fn groups(files: Vec<FileScanTask>, spec: &PartitionSpec, size: Size, named: bool) -> Vec<Group> {
    let right = size.right();
    let is_wrong = |file: &&FileScanTask| {
        named || !file.deletes().is_empty() || !right.contains(&file.file_size_in_bytes())
    };
    // A file is removed by its path. If the table has it more than once, all of them go, so the
    // rows of all of them are written again.
    let wrong = files.iter().filter(is_wrong);
    let mut times: HashMap<String, usize> =
        wrong.map(|f| (f.data_file_path().to_string(), 0)).collect();
    for file in &files {
        times
            .entry(file.data_file_path().to_string())
            .and_modify(|n| *n += 1);
    }

    let mut groups: Vec<Group> = Vec::new();
    let mut known: HashMap<Option<Struct>, usize> = HashMap::new();
    for file in files {
        if !times.contains_key(file.data_file_path()) {
            continue;
        }
        let as_now = file
            .partition_spec()
            .is_some_and(|own| own.spec_id() == spec.spec_id() && !own.is_unpartitioned());
        let partition = file.partition().filter(|_| as_now).cloned();
        let at = *known.entry(partition.clone()).or_insert(groups.len());
        if at == groups.len() {
            groups.push(Group {
                partition,
                files: Vec::new(),
            });
        }
        groups[at].files.push(file);
    }
    let more_than_once = |file: &FileScanTask| times[file.data_file_path()] > 1;
    groups
        .retain(|group| named || group.is_worth_it(size) || group.files.iter().any(more_than_once));
    for group in &mut groups {
        by_age(&mut group.files);
    }
    groups
}

/// The rows of some files, in batches that have no more rows than asked for.
struct Rows {
    batches: Batches,
    aligner: Aligner,
    rest: Option<RecordBatch>,
    progress: Progress,
    read: u64,
}

impl Rows {
    /// The next rows, `most` of them at most.
    async fn next(&mut self, most: usize) -> iceberg::Result<Option<RecordBatch>> {
        if most == 0 {
            return Ok(None);
        }
        let batch = loop {
            if let Some(rest) = self.rest.take() {
                break rest;
            }
            self.progress.made();
            match self.batches.try_next().await? {
                None => return Ok(None),
                Some(None) => {}
                // The value of a partition arrives as a run, and is written as a column.
                Some(Some(batch)) => break self.aligner.align(&batch).map_err(into_iceberg)?,
            }
        };
        let rows = batch.num_rows().min(most);
        if rows < batch.num_rows() {
            self.rest = Some(batch.slice(rows, batch.num_rows() - rows));
        }
        self.read += rows as u64;
        Ok(Some(batch.slice(0, rows)))
    }

    /// The next rows, so many of them or all that there are.
    async fn take(&mut self, rows: usize) -> iceberg::Result<Vec<RecordBatch>> {
        let mut taken = Vec::new();
        let mut left = rows;
        while let Some(batch) = self.next(left).await? {
            left -= batch.num_rows();
            taken.push(batch);
        }
        Ok(taken)
    }
}

/// How groups of files are written again.
#[derive(Clone)]
struct Compaction {
    reader: FileReader,
    output: Output,
    /// How the table is partitioned.
    spec: PartitionSpecRef,
    /// How it wants its rows to be sorted, if it does.
    order: Option<SortOrderRef>,
    max_partitions: usize,
    size: Size,
    ahead: Room,
    sorting: Arc<Semaphore>,
}

impl Compaction {
    /// Write the rows of these files again. No file is made for no rows.
    async fn write(self, group: Group, progress: Progress) -> iceberg::Result<Vec<DataFile>> {
        let schema = self.output.schema();
        let columns = schema.as_struct().fields().iter().map(|field| field.id);
        let mut rows = Rows {
            batches: self
                .reader
                .read_all(group.files.clone(), columns, &self.ahead)?,
            aligner: Aligner::new(schema.clone(), false, false).map_err(into_iceberg)?,
            rest: None,
            progress,
            read: 0,
        };
        let files = match &self.order {
            Some(order) if !group.is_sorted(order) => self.sort(&group, &mut rows, order).await?,
            order => self.copy(&group, &mut rows, order.as_ref()).await?,
        };

        // Nobody would miss rows that are lost here.
        let written: u64 = files.iter().map(|file| file.record_count()).sum();
        let whole = group.has_deletes() || group.rows() == rows.read;
        if !whole || written != rows.read {
            let first = group.files.first().map_or("", |file| file.data_file_path());
            let more = match group.files.len() {
                0 | 1 => String::new(),
                n => format!(" and {} more", n - 1),
            };
            return Err(iceberg::Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "the table says that there are {} rows in {first}{more}, and {} were read and \
                     {written} written",
                    group.rows(),
                    rows.read
                ),
            ));
        }
        Ok(files)
    }

    /// Whether the rows do not stay in one partition, but each goes to where it belongs now.
    fn goes_apart(&self, group: &Group) -> bool {
        group.partition.is_none() && !self.spec.is_unpartitioned()
    }

    async fn sink(&self, group: &Group, order: Option<&SortOrderRef>) -> iceberg::Result<Sink> {
        let order = order.map(|order| order.as_ref());
        let limit = self.max_partitions;
        if self.goes_apart(group) {
            // What each partition gets is not known, so its files end where they should.
            let output = self.output.clone().with_file_size(self.size.0);
            return output.partitions(&self.spec, order, limit).await;
        }
        let spec = group.partition.is_some().then_some(&self.spec);
        let values = group.partition.as_ref();
        self.output
            .same_partition(spec, values, order, &self.spec, limit)
            .await
    }

    /// Write the rows in the order in which they are, which is `order` if there is one.
    async fn copy(
        &self,
        group: &Group,
        rows: &mut Rows,
        order: Option<&SortOrderRef>,
    ) -> iceberg::Result<Vec<DataFile>> {
        let each = if self.goes_apart(group) {
            usize::MAX
        } else {
            group.rows_per_file(self.size)
        };
        let mut files = Vec::new();
        while let Some(first) = rows.next(each).await? {
            let mut sink = self.sink(group, order).await?;
            let (mut next, mut left) = (Some(first), each);
            while let Some(batch) = next {
                write(&mut sink, &batch, &rows.progress).await?;
                left -= batch.num_rows();
                next = rows.next(left).await?;
            }
            files.extend(sink.close().await?);
        }
        Ok(files)
    }

    /// Write the rows in `order`. Those of one file are sorted together, in memory.
    async fn sort(
        &self,
        group: &Group,
        rows: &mut Rows,
        order: &SortOrderRef,
    ) -> iceberg::Result<Vec<DataFile>> {
        let n = self.size.files(group.bytes());
        let mb = u32::try_from((group.bytes() / n) >> 20).unwrap_or(SORTING_MB);
        let apart = self.goes_apart(group);
        let (mut open, mut files) = (None, Vec::new());
        loop {
            let memory = self.sorting.acquire_many(mb.clamp(1, SORTING_MB)).await;
            let _memory = memory.map_err(|e| internal(e.to_string()))?;
            let batches = rows.take(group.rows_per_file(self.size)).await?;
            if batches.is_empty() {
                break;
            }
            let (places, sorted) = sorted_places(&batches, order).map_err(into_iceberg)?;
            let sink = match &mut open {
                Some(sink) => sink,
                None => {
                    // Files that go on with the next rows are not in the order, and say so.
                    let order = (sorted && (!apart || n == 1)).then_some(order);
                    open.insert(self.sink(group, order).await?)
                }
            };
            let all: Vec<&RecordBatch> = batches.iter().collect();
            for places in places.chunks(rows_at_once(&batches)) {
                let batch = interleave_record_batch(&all, places)?;
                write(sink, &batch, &rows.progress).await?;
            }
            if !apart && let Some(sink) = open.take() {
                files.extend(sink.close().await?);
            }
        }
        if let Some(sink) = open {
            files.extend(sink.close().await?);
        }
        Ok(files)
    }
}

async fn write(sink: &mut Sink, batch: &RecordBatch, progress: &Progress) -> iceberg::Result<()> {
    for piece in sink.pieces(batch).map_err(into_iceberg)? {
        sink.write(piece).await?;
        progress.made();
    }
    Ok(())
}

/// How many rows of these to put into a batch, so that it has a few MB and never more text than
/// one can hold.
fn rows_at_once(batches: &[RecordBatch]) -> usize {
    const BYTES: usize = 64 << 20;
    const ROWS: usize = 64 << 10;
    let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    (BYTES / (bytes / rows.max(1)).max(1)).clamp(1, ROWS)
}

fn into_iceberg(e: RError) -> iceberg::Error {
    e.into_iceberg()
}

/// Write the files of a table again that are too small or too large or have deleted rows, or say
/// which ones that would be.
///
/// `files` names those to write again, whatever their size. With `lenient`, one of them may be
/// gone. Without a `file_size` it is the table's. Nothing is committed, and no table returned, if
/// there is nothing to do.
#[extendr]
#[allow(clippy::too_many_arguments)]
fn rs_table_compact(
    tbl: ExternalPtr<RTable>,
    settings: &str,
    filter_json: Nullable<String>,
    files: Nullable<Vec<String>>,
    lenient: bool,
    file_size: Nullable<f64>,
    dry_run: bool,
) -> RResult<List> {
    let what = "could not compact the table";
    let settings: Settings = parse_json(settings, "settings")?;
    check_rewritable(&tbl, &settings, "compact")?;
    let now = match dry_run {
        true => None,
        false => Some(same_table(&tbl, what)?),
    };
    let (table, branch, metadata) = (&tbl.table, &settings.branch, tbl.metadata());
    let spec = metadata.default_partition_spec();
    let schema = metadata.current_schema();
    let size = match file_size {
        NotNull(bytes) => bytes as u64,
        Null => metadata
            .table_properties()
            .write_target_file_size_bytes()
            .map_err(|e| ctx("the table has an invalid write property", e))? as u64,
    };
    let size = Size(size.max(1));

    let scope = Scope {
        filter: filter(&tbl, filter_json)?,
        ..Scope::everything(branch)
    };
    let mut all = block_on(scope.files(table)).map_err(|e| ctx(what, e))?;
    let there = all.len();
    let named = files.into_option();
    if let Some(named) = &named {
        let unknown = keep_named(&mut all, named);
        if !lenient && !unknown.is_empty() {
            let idle = block_on(idle_deletes(table, branch, &HashSet::new()));
            check_unknown(unknown, &idle.map_err(|e| ctx(what, e))?)?;
        }
    }
    let label = |group: &Group| {
        let values = group.partition.as_ref()?;
        Some(spec.partition_to_path(values, schema.clone()))
    };
    let mut groups = groups(all, spec, size, named.is_some());
    groups.sort_by_cached_key(label);

    let count = |of: &dyn Fn(&Group) -> u64| -> Vec<f64> {
        groups.iter().map(|group| of(group) as f64).collect()
    };
    let new_files = groups.iter().map(|group| {
        // Those that rows go to from an earlier partitioning are not known before they are read.
        if group.partition.is_none() && !spec.is_unpartitioned() {
            return Rfloat::na();
        }
        Rfloat::from(size.files(group.bytes()) as f64)
    });
    let plan = list!(
        partition = groups
            .iter()
            .map(|g| Rstr::from(label(g)))
            .collect::<Vec<_>>(),
        data_files = count(&|group| group.files.len() as u64),
        delete_files = count(&Group::deletes),
        record_count = count(&Group::rows),
        file_size_in_bytes = count(&Group::bytes),
        new_files = new_files.collect::<Vec<_>>()
    );
    let paths: HashSet<String> = groups
        .iter()
        .flat_map(|group| &group.files)
        .map(|file| file.data_file_path().to_string())
        .collect();
    let idle = block_on(idle_deletes(table, branch, &paths)).map_err(|e| ctx(what, e))?;
    let idle: HashSet<&str> = idle.iter().map(|delete| delete.file_path()).collect();
    let (deletes, mut ptr, mut new) = (idle.len(), Robj::from(()), Vec::new());

    if let Some(now) = now
        && (!groups.is_empty() || deletes > 0)
    {
        let written = Written::new(table.file_io().clone());
        let scope = Scope {
            paths: Some(Arc::new(paths)),
            ..Scope::everything(branch)
        };
        let change = Rewrite::new(&tbl, &now, &settings, what, scope, &written)?;
        if change.files.len() != groups.iter().map(|group| group.files.len()).sum::<usize>() {
            return Err(RError::new(
                "the table has a file more than once, and `where` leaves one of them out.\n\
                 Without `where`, or with the file named in `files`, all of them are written again.",
            ));
        }
        let columns = with_row_ids(metadata, schema)?;
        let output = Output::new(table, columns, &settings, &written)?;
        let order = metadata.default_sort_order();
        let compaction = Compaction {
            reader: change.reader.clone(),
            output: output.with_file_size(*size.right().end()),
            spec: spec.clone(),
            order: Some(order.clone()).filter(|order| !order.is_unsorted()),
            max_partitions: settings.max_partitions,
            size,
            ahead: Room::usual(),
            sorting: Arc::new(Semaphore::new(SORTING_MB as usize)),
        };
        let files = run_all(groups, |group, progress| {
            compaction.clone().write(group, progress)
        });
        let files = files.map_err(|e| written.remove(ctx(what, e)))?;
        new = files.into_iter().flatten().collect();
        ptr = change.commit_same_rows(new.clone())?.into();
    }
    let new_bytes: u64 = new.iter().map(|file| file.file_size_in_bytes()).sum();
    Ok(list!(
        ptr = ptr,
        plan = plan,
        there = there as f64,
        deletes = deletes as f64,
        new_files = new.len() as f64,
        new_bytes = new_bytes as f64,
        file_size = size.0 as f64
    ))
}

/// Keep those of `files` that are `named`, by their own path or by that of a delete file that
/// applies to them. Returns the names that there is no such file for.
fn keep_named<'a>(files: &mut Vec<FileScanTask>, named: &'a [String]) -> Vec<&'a str> {
    let wanted: HashSet<&str> = named.iter().map(String::as_str).collect();
    let mut unknown = wanted.clone();
    files.retain(|file| {
        let deletes = file.deletes().iter().map(|delete| delete.file_path());
        let mut found = false;
        for path in deletes.chain([file.data_file_path()]) {
            unknown.remove(path);
            found |= wanted.contains(path);
        }
        found
    });
    let mut unknown: Vec<&str> = unknown.into_iter().collect();
    unknown.sort_unstable();
    unknown
}

/// Refuse names that no file of the table has. A delete file that applies to nothing needs no
/// data file to be written again for it to go.
fn check_unknown(mut unknown: Vec<&str>, idle: &[DataFile]) -> RResult<()> {
    unknown.retain(|path| !idle.iter().any(|file| file.file_path() == *path));
    let Some(first) = unknown.first() else {
        return Ok(());
    };
    let more = match unknown.len() - 1 {
        0 => String::new(),
        n => format!(" and {n} more"),
    };
    Err(RError::new(format!(
        "`files` names what is no file of the table as it was opened: {first}{more}.\n\
         icebergr_files() has the paths of its files, as `file_path`."
    )))
}

extendr_module! {
    mod compact;
    fn rs_table_compact;
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: u64 = 1 << 20;

    #[test]
    fn a_file_is_right_from_three_quarters_of_the_size_to_nine_fifths() {
        assert_eq!(Size(100 * MB).right(), 75 * MB..=180 * MB);
        assert_eq!(Size(1).right(), 0..=1);
    }

    #[test]
    fn new_files_have_the_right_size() {
        let size = Size(100 * MB);
        assert_eq!(size.files(0), 1);
        assert_eq!(size.files(MB), 1);
        for bytes in (75..3000).map(|mb| mb * MB) {
            let each = bytes / size.files(bytes);
            assert!(size.right().contains(&each), "{bytes} in files of {each}");
        }
    }
}
