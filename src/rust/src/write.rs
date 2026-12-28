//! Writing data files, and appending them.
//!
//! An append adds new data files and a new snapshot without rewriting anything that already
//! exists. What changes rows that are there is in `rewrite.rs`, which writes its files with
//! what is here.
//!
//! Incoming batches are realigned onto the table's own Arrow schema before being
//! written; see `align.rs`.
//!
//! The write streams: the incoming schema is checked against the table before
//! the first batch is read, each batch is aligned and handed to the writer as
//! it arrives, and nothing is buffered beyond what the Parquet writer itself
//! holds. Only a data frame, which is here all at once, is put in the order the
//! table asks for. A failure part way, in a later batch's cast or at the commit,
//! removes every data file the append had written, so a failed append leaves the
//! warehouse as it found it. The one exception is a commit whose outcome nobody
//! knows; see `commit.rs`.

use std::collections::{HashMap, HashSet};

use arrow::ffi_stream::RecordBatchStreamReader;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader, UInt64Array};
use arrow_schema::{ArrowError, DataType};
use extendr_api::prelude::*;
use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, DataFileFormat, NestedFieldRef, PartitionField, PartitionKey, PartitionSpec,
    PartitionSpecRef, Schema, SchemaRef, SortOrder, SortOrderRef, Struct, TableMetadata,
    TableProperties, Transform,
};
use iceberg::table::Table;
use iceberg::transaction::ApplyTransactionAction;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, LocationGenerator,
    ObjectStorageLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use serde::Deserialize;

use crate::align::Aligner;
use crate::arrow_bridge::import_reader;
use crate::commit::{Written, commit, same_table};
use crate::errors::{RError, RResult, ctx};
use crate::evolve::{join, with_new_columns};
use crate::maintain::{action, new_columns};
use crate::progress;
use crate::refs::writable_branch;
use crate::runtime::{block_on, check_interrupt};
use crate::sort::sort_batch;
use crate::storage::{Backend, backend_for};
use crate::stored::Stored;
use crate::table::RTable;

/// Whether iceberg-rust will be able to derive the *next* metadata file name from
/// this one.
///
/// Mirrors `MetadataLocation::parse_file_name` exactly, because being stricter
/// here would refuse an append that would in fact have succeeded: strip
/// `.metadata.json` and an optional `.gz` before it, split once on `-`, and
/// require an `i32` version and a parseable uuid.
fn metadata_name_is_committable(file_name: &str) -> bool {
    let Some(stripped) = file_name.strip_suffix(".metadata.json") else {
        return false;
    };
    let stripped = stripped.strip_suffix(".gz").unwrap_or(stripped);
    let Some((version, id)) = stripped.split_once('-') else {
        return false;
    };
    version.parse::<i32>().is_ok() && uuid::Uuid::parse_str(id).is_ok()
}

/// Why iceberg-rust could not commit a successor to the metadata at `location`,
/// or `None` if it can.
///
/// Mirrors `MetadataLocation::from_str`, which the commit runs on the current
/// location to name the next file: split on the last `/`, require the directory
/// to end in `/metadata`, then the file name rules above. Checking the name
/// alone missed the directory, so a table registered from a conforming file
/// that sat anywhere else read normally, wrote its Parquet, and only then failed
/// with "Metadata location not under \"/metadata\" subdirectory", leaving the
/// data files behind on every attempt. Only `/` counts as a separator here,
/// because only `/` counts there; R hands every Windows path over with forward
/// slashes for exactly this reason.
fn uncommittable_because(location: &str) -> Option<&'static str> {
    let Some((dir, file)) = location.rsplit_once('/') else {
        return Some("it is not a slash-separated location");
    };
    if !dir.ends_with("/metadata") {
        return Some("it is not in a directory named `metadata`");
    }
    if !metadata_name_is_committable(file) {
        return Some("its name is not <version>-<uuid>.metadata.json");
    }
    None
}

/// Rows handed to the Parquet writer per call. See the write loop.
const WRITE_SLICE_ROWS: usize = 64 * 1024;

/// The Parquet settings of the table's `write.*` properties, as every other engine writing the
/// table would use them, with the codec replaced when the caller named one.
fn parquet_writer(
    metadata: &TableMetadata,
    schema: SchemaRef,
    compression: Option<String>,
) -> RResult<ParquetWriterBuilder> {
    let mut properties = metadata.properties().clone();
    if let Some(codec) = compression {
        // The name `lz4` alone is an older format, which few readers know.
        let codec = if codec == "lz4" {
            "lz4_raw".into()
        } else {
            codec
        };
        properties.insert("write.parquet.compression-codec".to_string(), codec);
        properties.remove("write.parquet.compression-level");
    }
    ParquetWriterBuilder::from_table_properties(&TableProperties::new(&properties), schema)
        .map_err(|e| ctx("the table has an invalid write property", e))
}

/// The names of data files, as the table's properties have it.
#[derive(Clone)]
enum Layout {
    ByPartition(DefaultLocationGenerator),
    ObjectStorage(ObjectStorageLocationGenerator),
}

/// A location generator that remembers every location it hands out.
///
/// This is how a failed append finds the files it wrote: the writer reports its
/// data files only when it closes, which a failure part way never reaches.
#[derive(Clone)]
pub struct Recording {
    layout: Layout,
    written: Written,
}

impl Recording {
    fn new(metadata: &TableMetadata, written: Written) -> RResult<Self> {
        let object_storage = metadata
            .properties()
            .get("write.object-storage.enabled")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let layout = if object_storage {
            ObjectStorageLocationGenerator::new(metadata).map(Layout::ObjectStorage)
        } else {
            DefaultLocationGenerator::new(metadata).map(Layout::ByPartition)
        };
        let layout = layout.map_err(|e| ctx("could not determine where to write data files", e))?;
        Ok(Self { layout, written })
    }
}

impl LocationGenerator for Recording {
    fn generate_location(&self, partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        let mut location = match &self.layout {
            Layout::ByPartition(layout) => layout.generate_location(partition_key, file_name),
            Layout::ObjectStorage(layout) => layout.generate_location(partition_key, file_name),
        };
        if cfg!(windows)
            && let Some(key) = partition_key
            && matches!(backend_for(&location), Ok(Backend::Local))
        {
            location = for_windows(&location, &key.to_path(), file_name);
        }
        self.written.add(location.clone());
        location
    }
}

/// `location` with directories that Windows can make for the partition, where a name can
/// have no `*` and does not keep the dots at its end.
///
/// Iceberg encodes every other character that is not allowed in one. A manifest says where
/// each file is, so nothing reads a value back from the name of a directory.
fn for_windows(location: &str, partition: &str, file_name: &str) -> String {
    let Some(start) = location.strip_suffix(&format!("{partition}/{file_name}")) else {
        return location.to_string();
    };
    let names: Vec<String> = partition
        .split('/')
        .map(|name| {
            let kept = name.trim_end_matches('.');
            let dots = "%2E".repeat(name.len() - kept.len());
            format!("{kept}{dots}").replace('*', "%2A")
        })
        .collect();
    format!("{start}{}/{file_name}", names.join("/"))
}

/// Whether a catalog of this kind names the next metadata file itself.
///
/// The memory and Glue catalogs commit by running `TableCommit::apply`, which
/// parses the current metadata location to derive the next one, so for them a
/// location iceberg-rust cannot parse fails the commit after the data is
/// written. A REST catalog sends the commit to the server and takes back
/// whatever location the server chose, never parsing the current one, so its
/// tables are not held to the convention: a server that names its files
/// differently is entitled to.
fn derives_next_metadata_location(catalog_kind: &str) -> bool {
    matches!(catalog_kind, "memory" | "glue")
}

/// How R wants something to be written, whatever it is; see `write_settings()` in R/write.R.
#[derive(Deserialize)]
pub struct Settings {
    pub catalog_kind: String,
    pub compression: Option<String>,
    /// For the summary of the snapshot.
    pub properties: HashMap<String, String>,
    pub max_partitions: usize,
    pub lossy: bool,
    /// The data is a data frame, so all of it is here at once.
    pub from_r: bool,
    /// The branch to change, instead of the table's current state.
    pub branch: Option<String>,
}

/// Refuse a table that icebergr could read and not write, before anything is written.
pub fn check_writable(tbl: &RTable, settings: &Settings, what: &str) -> RResult<()> {
    let metadata = tbl.metadata();
    let table_name = tbl.table.identifier().name();

    // A table whose default file format another engine set to ORC or Avro
    // expects its files in that format; writing Parquet into it anyway would be
    // valid Iceberg and still not what the table asked for.
    let format = metadata
        .table_properties()
        .write_format_default()
        .map_err(|e| ctx("the table has an invalid write property", e))?;
    if !format.eq_ignore_ascii_case("parquet") {
        return Err(RError::new(format!(
            "cannot {what} {table_name:?}: its write.format.default is {format:?}, and \
             icebergr writes only Parquet.\n\
             A table can have files in several formats. To have new ones in Parquet:\n  \
             tbl <- icebergr_update_properties(tbl, set = c(write.format.default = \"parquet\"))"
        )));
    }

    // Before writing, and for the same reason. Iceberg names each metadata
    // file <table>/metadata/<version>-<uuid>.metadata.json and derives the next
    // one by parsing the current one -- during the *commit*, once the data files
    // are already on disk. So a table registered from a metadata file that does
    // not follow the convention reads perfectly well and then fails its first
    // append with an error that names neither the file nor the convention.
    if derives_next_metadata_location(&settings.catalog_kind)
        && let Some(location) = tbl.table.metadata_location()
        && let Some(why) = uncommittable_because(location)
    {
        // Split for the message only, on either separator, so that the file
        // name is quoted on its own whichever way the path is written.
        let (dir, file) = location.rsplit_once(['/', '\\']).unwrap_or(("", location));
        return Err(RError::new(format!(
            "cannot {what} {table_name:?}: its metadata file is {file:?} in {dir:?}, \
             and {why}.\n\
             Iceberg writes the next metadata file beside the current one and \
             derives its name from the current name, so a commit needs \
             <table>/metadata/<version>-<uuid>.metadata.json. Reading such a \
             table works. Re-register it from the file the writing engine \
             produced, in its own metadata directory, or open the warehouse with \
             a directory catalog, which names its own files."
        )));
    }

    match &settings.branch {
        Some(branch) => writable_branch(metadata, branch).map(|_| ()),
        None => Ok(()),
    }
}

type DataWriterBuilder =
    DataFileWriterBuilder<ParquetWriterBuilder, Recording, DefaultFileNameGenerator>;

/// How the data files of a table are written: where they go, and what its `write.*`
/// properties ask for.
#[derive(Clone)]
pub struct Output {
    schema: SchemaRef,
    stored: Stored,
    parquet: ParquetWriterBuilder,
    target_file_size: usize,
    file_io: FileIO,
    location: Recording,
    names: DefaultFileNameGenerator,
}

impl Output {
    /// `schema` is that of the rows, and `written` hears of every file.
    pub fn new(
        table: &Table,
        schema: SchemaRef,
        settings: &Settings,
        written: &Written,
    ) -> RResult<Self> {
        let metadata = table.metadata();
        let stored = Stored::new(&schema)?;
        let compression = settings.compression.clone();
        Ok(Self {
            parquet: parquet_writer(metadata, stored.schema().clone(), compression)?,
            schema,
            stored,
            target_file_size: metadata
                .table_properties()
                .write_target_file_size_bytes()
                .map_err(|e| ctx("the table has an invalid write property", e))?,
            file_io: table.file_io().clone(),
            location: Recording::new(metadata, written.clone())?,
            // A fresh uuid each time keeps file names from colliding, and it begins with the time.
            names: DefaultFileNameGenerator::new(
                format!("icebergr-{}", uuid::Uuid::now_v7()),
                None,
                DataFileFormat::Parquet,
            ),
        })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Begin a new file once one has more than so many bytes, whatever the table says.
    pub fn with_file_size(mut self, bytes: u64) -> Self {
        self.target_file_size = usize::try_from(bytes).unwrap_or(usize::MAX);
        self
    }

    /// A writer whose files say that they are in `order`: engines may take their word for it.
    fn builder(&self, order: Option<&SortOrder>) -> iceberg::Result<DataWriterBuilder> {
        let builder = DataFileWriterBuilder::new(RollingFileWriterBuilder::new(
            self.parquet.clone(),
            self.target_file_size,
            self.file_io.clone(),
            self.location.clone(),
            self.names.clone(),
        ));
        match order {
            Some(order) => builder.with_sort_order(order),
            None => Ok(builder),
        }
    }

    /// Files for rows that are all in one partition.
    pub async fn partition(
        &self,
        spec: &PartitionSpec,
        values: Struct,
        order: Option<&SortOrder>,
    ) -> iceberg::Result<Sink> {
        // A table that was partitioned once has a spec of its own, with no
        // fields left or, in format version 1, only `void` ones. Its files
        // must name that spec and give each such field a null, or the
        // commit is refused.
        let key = (spec.spec_id() != 0 || !spec.fields().is_empty())
            .then(|| PartitionKey::new(spec.clone(), self.schema.clone(), values));
        Ok(Sink {
            files: Files::One(self.builder(order)?.build(key).await?),
            stored: self.stored.clone(),
        })
    }

    /// Files for the rows of a file that is under `spec` with these `values`: they stay in their
    /// partition. If a column is gone that the partition was made of, they go to where the
    /// table would put them `now`, also if the partition is the one of the missing values: a
    /// manifest of that spec cannot be read by everybody once the schema lacks the column.
    pub async fn same_partition(
        &self,
        spec: Option<&PartitionSpecRef>,
        values: Option<&Struct>,
        order: Option<&SortOrder>,
        now: &PartitionSpecRef,
        limit: usize,
    ) -> iceberg::Result<Sink> {
        if let (Some(spec), Some(values)) = (spec, values) {
            // A `void` field takes nothing from its column.
            let known = |field: &PartitionField| {
                field.transform == Transform::Void
                    || self.schema.field_by_id(field.source_id).is_some()
            };
            if spec.fields().iter().all(known) {
                let values = spec.resolve(&self.schema, values.clone())?;
                return self.partition(spec, values, order).await;
            }
        }
        self.partitions(now, order, limit).await
    }

    /// Files for rows that `spec` divides into partitions, `limit` of them at most.
    pub async fn partitions(
        &self,
        spec: &PartitionSpecRef,
        order: Option<&SortOrder>,
        limit: usize,
    ) -> iceberg::Result<Sink> {
        if spec.is_unpartitioned() {
            let nulls = spec.fields().iter().map(|_| None).collect();
            return self.partition(spec, nulls, order).await;
        }
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
            self.schema.clone(),
            spec.clone(),
        )?;
        Ok(Sink {
            files: Files::Each {
                splitter,
                writer: FanoutWriter::new(self.builder(order)?),
                open: HashSet::new(),
                limit,
            },
            stored: self.stored.clone(),
        })
    }
}

/// The data files that rows go into.
pub struct Sink {
    files: Files,
    stored: Stored,
}

/// Those of one partition, or of each that turns up.
#[allow(clippy::large_enum_variant)]
enum Files {
    One(<DataWriterBuilder as IcebergWriterBuilder>::R),
    Each {
        splitter: RecordBatchPartitionSplitter,
        writer: FanoutWriter<DataWriterBuilder>,
        open: HashSet<String>,
        limit: usize,
    },
}

/// Rows to write at a time, and the partition they are in if there is one.
type Piece = (Option<PartitionKey>, RecordBatch);

impl Sink {
    /// The rows of `batch` as `write()` takes them, one piece after another.
    ///
    /// The time limit is for each piece. A slice is a view and not a copy, and Parquet row
    /// groups are sized by the writer rather than by the calls it receives, so the files come
    /// out the same.
    pub fn pieces(&mut self, batch: &RecordBatch) -> RResult<Vec<Piece>> {
        let Self { files, stored } = self;
        let part_of = |rows: RecordBatch| {
            let part = stored.part_of(rows);
            part.map_err(|e| ctx("could not write the data files", e))
        };
        let Files::Each {
            splitter,
            open,
            limit,
            ..
        } = files
        else {
            let batch = part_of(batch.clone())?;
            let starts = (0..batch.num_rows()).step_by(WRITE_SLICE_ROWS);
            return Ok(starts
                .map(|start| {
                    let rows = WRITE_SLICE_ROWS.min(batch.num_rows() - start);
                    (None, batch.slice(start, rows))
                })
                .collect());
        };
        let parts = splitter
            .split(batch)
            .map_err(|e| ctx("could not compute the table's partition values", e))?;
        for (key, _) in &parts {
            open.insert(key.to_path());
        }
        if open.len() > *limit {
            return Err(RError::new(format!(
                "these rows go into more than {limit} partitions, and each has a file of its own \
                 open while they are written. Write them in smaller pieces, or raise \
                 `max_partitions` if that many partitions is intended."
            )));
        }
        let parts = parts.into_iter();
        parts
            .map(|(k, rows)| Ok((Some(k), part_of(rows)?)))
            .collect()
    }

    pub async fn write(&mut self, (key, rows): Piece) -> iceberg::Result<()> {
        progress::rows_written(rows.num_rows());
        match (&mut self.files, key) {
            (Files::Each { writer, .. }, Some(key)) => writer.write(key, rows).await,
            (Files::One(writer), _) => writer.write(rows).await,
            (Files::Each { .. }, None) => Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "internal error: rows without a partition",
            )),
        }
    }

    pub async fn close(self) -> iceberg::Result<Vec<DataFile>> {
        match self.files {
            Files::One(mut writer) => writer.close().await,
            Files::Each { writer, .. } => writer.close().await,
        }
    }
}

/// The rows that R has sent, as the table holds them.
pub struct Incoming {
    reader: RecordBatchStreamReader,
    aligner: Aligner,
}

impl Incoming {
    /// The schema is checked here, before any batch is read.
    pub fn new(stream_addr: &str, schema: SchemaRef, settings: &Settings) -> RResult<Self> {
        let aligner = Aligner::new(schema, settings.lossy, settings.from_r)?;
        let reader = import_reader(stream_addr)?;
        aligner.check_columns(reader.schema().as_ref(), true)?;
        Ok(Self { reader, aligner })
    }

    /// Rows that need not have every column of `schema`.
    pub fn in_part(stream_addr: &str, schema: &Schema, settings: &Settings) -> RResult<Self> {
        let align = |schema: Schema| Aligner::new(schema.into(), settings.lossy, settings.from_r);
        let reader = import_reader(stream_addr)?;
        let columns = reader.schema();
        align(schema.clone())?.check_columns(&columns, false)?;
        let fields = schema.as_struct().fields().iter();
        let fields = fields.filter(|field| columns.index_of(&field.name).is_ok());
        let schema = Schema::builder().with_fields(fields.cloned()).build();
        let schema = schema.map_err(|e| ctx("could not read the columns of the data", e))?;
        Ok(Self {
            reader,
            aligner: align(schema)?,
        })
    }

    /// The batches, and whether each is all that came at once.
    pub fn batches(&mut self) -> impl Iterator<Item = RResult<(RecordBatch, bool)>> {
        let Self { reader, aligner } = self;
        let pieces = reader.flat_map(|batch| match batch {
            Ok(batch) => {
                let pieces = halve_large(batch, i32::MAX.into());
                let whole = pieces.len() == 1;
                pieces.into_iter().map(|b| Ok((b, whole))).collect()
            }
            Err(e) => vec![Err(e)],
        });
        pieces.filter_map(|piece| {
            let piece =
                piece.and_then(|(b, whole)| Ok((count_from_zero(b, i32::MAX.into())?, whole)));
            match piece {
                Ok((batch, _)) if batch.num_rows() == 0 => None,
                Ok((batch, whole)) => Some(aligner.align(&batch).map(|batch| (batch, whole))),
                Err(e) => Some(Err(ctx("could not read the data from R", e))),
            }
        })
    }
}

/// The columns that the rows from R bring to the table, which join it in the same commit, and
/// the schema of the rows with them.
pub struct Joining {
    pub new: Vec<NestedFieldRef>,
    pub schema: SchemaRef,
}

impl Joining {
    /// `addr` is that of an Arrow schema with the new columns, if there are any. Their field
    /// ids come from the table as it is `now`.
    pub fn new(tbl: &RTable, now: &Table, addr: Nullable<String>) -> RResult<Self> {
        let metadata = tbl.metadata();
        let schema = metadata.current_schema().clone();
        let new = match addr {
            NotNull(addr) => new_columns(&addr, "{}", metadata.format_version())?,
            Null => Vec::new(),
        };
        let schema = if new.is_empty() {
            schema
        } else {
            with_new_columns(&schema, &new, now.metadata())?.into()
        };
        Ok(Self { new, schema })
    }

    /// Add the columns to the table in `tx`.
    pub fn apply(
        &self,
        tx: iceberg::transaction::Transaction,
    ) -> iceberg::Result<iceberg::transaction::Transaction> {
        if self.new.is_empty() {
            return Ok(tx);
        }
        let (new, schema) = (self.new.clone(), self.schema.clone());
        action(move |table| join(table, &new, &schema)).apply(tx)
    }
}

/// Append the rows of a stream.
///
/// `new_columns_addr` is the schema of columns that the data has and the table did not when it
/// was opened. They join it in the same commit. The other columns are those of `tbl`, as in
/// any append: what another writer has added since is missing in these rows. Nothing is
/// committed, and nothing returned, if there are no rows.
#[extendr]
fn rs_table_append(
    tbl: ExternalPtr<RTable>,
    stream_addr: &str,
    new_columns_addr: Nullable<String>,
    settings: &str,
) -> RResult<Nullable<ExternalPtr<RTable>>> {
    let settings: Settings = crate::table::parse_json(settings, "settings of the append")?;
    check_writable(&tbl, &settings, "append to")?;
    let now = same_table(&tbl, "could not append")?;
    let joining = Joining::new(&tbl, &now, new_columns_addr)?;
    let mut rows = Incoming::new(stream_addr, joining.schema.clone(), &settings)?;
    let written = Written::new(tbl.table.file_io().clone());
    let output = Output::new(&tbl.table, joining.schema.clone(), &settings, &written)?;

    let data_files = match write_all(rows.batches(), &output, &tbl.table, &settings) {
        // Committing an empty snapshot would add a row to the table's history
        // that says nothing happened. Leave the table untouched instead; the R
        // side reports this.
        Ok(files) if files.is_empty() => return Ok(Null),
        Ok(files) => files,
        Err(e) => return Err(written.remove(e)),
    };

    commit(
        &tbl,
        "could not commit the append",
        Some(&written),
        |mut tx| {
            tx = joining.apply(tx)?;
            // Not a "fast" append, which never combines the manifests that many of them leave.
            let mut append = tx
                .overwrite()
                // No other file has these names.
                .with_check_duplicate(false)
                .add_data_files(data_files)
                .set_snapshot_properties(settings.properties);
            if let Some(branch) = settings.branch {
                append = append.to_branch(branch);
            }
            append.apply(tx)
        },
    )
    .map(NotNull)
}

/// Write batches as data files of `table`, each row into its partition. No rows make no file.
///
/// A data frame's rows are put in the table's sort order first. The files say that they are
/// in it only if all rows were sorted together.
///
/// Asks for an interrupt between the pieces it writes: each is quicker than the
/// time after which `block_on()` looks for one, so an append that took a minute
/// could not be stopped.
pub fn write_all(
    batches: impl Iterator<Item = RResult<(RecordBatch, bool)>>,
    output: &Output,
    table: &Table,
    settings: &Settings,
) -> RResult<Vec<DataFile>> {
    let write_err = |e| ctx("could not write the data files", e);
    let interrupted = || check_interrupt().map_err(|e| ctx("could not write", e));
    let metadata = table.metadata();
    let order: Option<&SortOrderRef> =
        Some(metadata.default_sort_order()).filter(|order| settings.from_r && !order.is_unsorted());
    let mut sink = None;

    for batch in batches {
        let (mut batch, whole) = batch?;
        let mut in_order = None;
        if let Some(order) = order
            && let Some(sorted) = sort_batch(&batch, order)?
        {
            batch = sorted;
            in_order = whole.then_some(order.as_ref());
        }
        // Built with the first rows, so that none open no file.
        let sink = match &mut sink {
            Some(sink) => sink,
            None => {
                let spec = metadata.default_partition_spec();
                let new = output.partitions(spec, in_order, settings.max_partitions);
                sink.insert(block_on(new).map_err(write_err)?)
            }
        };
        for piece in sink.pieces(&batch)? {
            interrupted()?;
            block_on(sink.write(piece)).map_err(write_err)?;
        }
    }

    let files = match sink {
        Some(sink) => block_on(sink.close()).map_err(write_err)?,
        None => Vec::new(),
    };
    // The last moment at which stopping means that nothing has happened.
    interrupted()?;
    Ok(files)
}

/// A batch cut in halves until no column has more in it than `most`.
///
/// A data frame is a single batch, however large it is, and a column with more than two
/// gigabytes of text needs offsets of 64 bits, where Iceberg's have 32.
fn halve_large(batch: RecordBatch, most: i64) -> Vec<RecordBatch> {
    let rows = batch.num_rows();
    if rows < 2 || long_offsets(batch.columns()).0 <= most {
        return vec![batch];
    }
    let half = rows / 2;
    let mut pieces = halve_large(batch.slice(0, half), most);
    pieces.extend(halve_large(batch.slice(half, rows - half), most));
    pieces
}

/// The batch with its offsets counted from zero again, if one of them is above `most`.
///
/// A piece keeps the offsets that the whole had, and arrow wants each to fit into 32 bits.
fn count_from_zero(batch: RecordBatch, most: i64) -> Result<RecordBatch, ArrowError> {
    if long_offsets(batch.columns()).1 <= most {
        return Ok(batch);
    }
    let rows = UInt64Array::from_iter_values(0..batch.num_rows() as u64);
    arrow::compute::take_record_batch(&batch, &rows)
}

/// How much the offsets of 64 bits span in the rows of these columns, and the last of
/// them: the largest of each, at any depth.
fn long_offsets(columns: &[ArrayRef]) -> (i64, i64) {
    let ends = |offsets: &[i64]| (offsets[0], offsets[offsets.len() - 1]);
    let one = |a: &ArrayRef| -> (i64, i64) {
        let (first, last, elements) = match a.data_type() {
            DataType::LargeUtf8 => {
                let (first, last) = ends(a.as_string::<i64>().value_offsets());
                (first, last, vec![])
            }
            DataType::LargeBinary => {
                let (first, last) = ends(a.as_binary::<i64>().value_offsets());
                (first, last, vec![])
            }
            DataType::LargeList(_) => {
                let list = a.as_list::<i64>();
                let (first, last) = ends(list.value_offsets());
                let elements = list.values().slice(first as usize, (last - first) as usize);
                (first, last, vec![elements])
            }
            DataType::List(_) => {
                let list = a.as_list::<i32>();
                let (first, last) = (list.value_offsets()[0], list.value_offsets()[list.len()]);
                let elements = list.values().slice(first as usize, (last - first) as usize);
                (0, 0, vec![elements])
            }
            DataType::Map(..) => {
                let map = a.as_map();
                let (first, last) = (map.value_offsets()[0], map.value_offsets()[map.len()]);
                let entries = map.entries().slice(first as usize, (last - first) as usize);
                (0, 0, entries.columns().to_vec())
            }
            DataType::Struct(_) => (0, 0, a.as_struct().columns().to_vec()),
            _ => (0, 0, vec![]),
        };
        let inside = long_offsets(&elements);
        (inside.0.max(last - first), inside.1.max(last))
    };
    columns
        .iter()
        .map(one)
        .fold((0, 0), |a, b| (a.0.max(b.0), a.1.max(b.1)))
}

extendr_module! {
    mod write;
    fn rs_table_append;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, LargeListArray, LargeStringArray, RecordBatch};
    use arrow_schema::{DataType, Field};

    use super::{
        count_from_zero, derives_next_metadata_location, for_windows, halve_large, long_offsets,
        metadata_name_is_committable, uncommittable_because,
    };

    #[test]
    fn windows_can_make_the_directory_of_every_partition() {
        let at = |partition: &str| {
            let location = format!("C:/w./data/{partition}/f.parquet");
            for_windows(&location, partition, "f.parquet")
        };
        assert_eq!(at("a=1.5/b=x+y"), "C:/w./data/a=1.5/b=x+y/f.parquet");
        assert_eq!(at("a=*"), "C:/w./data/a=%2A/f.parquet");
        assert_eq!(at("..=../b=c."), "C:/w./data/..=%2E%2E/b=c%2E/f.parquet");
        // Nothing but the partition is spelt in another way.
        let without = "C:/*/data/f.parquet";
        assert_eq!(for_windows(without, "a=*", "f.parquet"), without);
    }

    #[test]
    fn a_batch_with_more_text_than_a_column_can_count_is_cut() {
        let text: ArrayRef = Arc::new(LargeStringArray::from(vec![
            "aaaa", "bb", "", "c", "dddddd",
        ]));
        let words = Arc::new(Field::new("item", DataType::LargeUtf8, true));
        let lists: ArrayRef = Arc::new(LargeListArray::new(
            words,
            arrow::buffer::OffsetBuffer::new(vec![0i64, 2, 2, 3, 4, 5].into()),
            text.clone(),
            None,
        ));
        let row: ArrayRef = Arc::new(Int32Array::from_iter_values(0..5));
        for column in [text, lists] {
            let whole =
                RecordBatch::try_from_iter(vec![("row", row.clone()), ("x", column)]).unwrap();
            let sizes = |most| -> Vec<usize> {
                let mut pieces = halve_large(whole.clone(), most);
                for piece in &mut pieces {
                    *piece = count_from_zero(piece.clone(), most).unwrap();
                    let (span, last) = long_offsets(piece.columns());
                    assert!((span <= most && last <= most) || piece.num_rows() == 1);
                }
                let again = arrow::compute::concat_batches(&whole.schema(), &pieces);
                assert_eq!(again.unwrap(), whole);
                pieces.iter().map(|b| b.num_rows()).collect()
            };
            assert_eq!(sizes(13), [5]);
            assert_eq!(sizes(12), [2, 3]);
            // A single row cannot be cut, however much is in it.
            assert_eq!(sizes(5), [1, 1, 1, 1, 1]);
        }
    }

    const UUID: &str = "3f2504e0-4f89-41d3-9a0c-0305e82c3301";

    #[test]
    fn accepts_the_names_iceberg_writes() {
        assert!(metadata_name_is_committable(&format!(
            "00003-{UUID}.metadata.json"
        )));
        // Unpadded and large versions are still i32 parses.
        assert!(metadata_name_is_committable(&format!(
            "3-{UUID}.metadata.json"
        )));
        assert!(metadata_name_is_committable(&format!(
            "99999-{UUID}.metadata.json"
        )));
        // Gzipped metadata is a documented Iceberg option.
        assert!(metadata_name_is_committable(&format!(
            "00003-{UUID}.gz.metadata.json"
        )));
    }

    #[test]
    fn rejects_what_iceberg_cannot_derive_a_successor_from() {
        assert!(!metadata_name_is_committable(
            "00003-not-a-uuid.metadata.json"
        ));
        assert!(!metadata_name_is_committable(&format!(
            "v3-{UUID}.metadata.json"
        )));
        assert!(!metadata_name_is_committable(&format!(
            "{UUID}.metadata.json"
        )));
        assert!(!metadata_name_is_committable("metadata.json"));
        assert!(!metadata_name_is_committable(&format!("00003-{UUID}.json")));
        assert!(!metadata_name_is_committable(""));
    }

    #[test]
    fn a_location_has_to_be_in_a_metadata_directory() {
        // The case the name check alone let through: a conforming file that
        // sits anywhere else read normally and failed only at the commit, with
        // the data already written.
        let elsewhere = format!("/wh/db/events/exported/00003-{UUID}.metadata.json");
        assert!(
            uncommittable_because(&elsewhere)
                .is_some_and(|why| why.contains("directory named `metadata`"))
        );
        assert!(uncommittable_because(&format!("00003-{UUID}.metadata.json")).is_some());
        assert!(
            uncommittable_because("/wh/db/events/metadata/v3.metadata.json")
                .is_some_and(|why| why.contains("<version>-<uuid>"))
        );
        // What iceberg-rust writes, locally and in object storage.
        assert_eq!(
            uncommittable_because(&format!(
                "/wh/db/events/metadata/00003-{UUID}.metadata.json"
            )),
            None
        );
        assert_eq!(
            uncommittable_because(&format!(
                "s3://bucket/db/events/metadata/00003-{UUID}.gz.metadata.json"
            )),
            None
        );
    }

    #[test]
    fn a_windows_location_is_committable_only_with_forward_slashes() {
        // The shape R hands over: normalizePath() through as_iceberg_location().
        assert_eq!(
            uncommittable_because(&format!(
                "C:/Users/runneradmin/AppData/Local/Temp/db/events/metadata/99999-{UUID}.metadata.json"
            )),
            None
        );
        // A warehouse given with backslashes, joined to iceberg-rust's own
        // forward-slash suffix, still parses there, so it is not refused here.
        assert_eq!(
            uncommittable_because(&format!(
                "C:\\warehouse\\db\\events/metadata/00003-{UUID}.metadata.json"
            )),
            None
        );
        // Backslashes alone do not: iceberg-rust splits on `/` only, so this
        // would fail its commit, and refusing it first saves the data files.
        assert!(
            uncommittable_because(&format!(
                "C:\\warehouse\\db\\events\\metadata\\00003-{UUID}.metadata.json"
            ))
            .is_some()
        );
    }

    #[test]
    fn only_catalogs_that_name_their_own_metadata_are_checked() {
        assert!(derives_next_metadata_location("memory"));
        assert!(derives_next_metadata_location("glue"));
        // A REST server chooses the next location itself, and a directory
        // catalog names its own files.
        assert!(!derives_next_metadata_location("rest"));
        assert!(!derives_next_metadata_location("directory"));
    }
}

/// Partition transforms checked against values Iceberg's own specification
/// publishes, and against Java's floor semantics before the epoch.
///
/// A wrong partition value is silent corruption for every other engine, whose
/// pruning then skips the rows, so the transforms icebergr writes with are
/// pinned here rather than assumed.
#[cfg(test)]
mod transform_golden {
    use iceberg::spec::{Datum, Transform};
    use iceberg::transform::create_transform_function;

    fn apply(t: Transform, d: Datum) -> Datum {
        create_transform_function(&t)
            .unwrap()
            .transform_literal(&d)
            .unwrap()
            .unwrap()
    }

    /// The spec's Appendix B hash of each value, with the bucket computed as
    /// `(hash & Integer.MAX_VALUE) % n` for two bucket counts.
    #[test]
    fn bucket_matches_the_spec_appendix() {
        let cases: Vec<(Datum, i64)> = vec![
            (Datum::int(34), 2017239379),
            (Datum::long(34), 2017239379),
            (Datum::decimal_from_str("14.20").unwrap(), -500754589),
            (Datum::date_from_str("2017-11-16").unwrap(), -653330422),
            (Datum::time_from_str("22:31:08").unwrap(), -662762989),
            (
                Datum::timestamp_from_str("2017-11-16T22:31:08").unwrap(),
                -2047944441,
            ),
            (
                Datum::timestamp_from_str("2017-11-16T22:31:08.000001").unwrap(),
                -1207196810,
            ),
            (
                Datum::timestamptz_from_str("2017-11-16T14:31:08-08:00").unwrap(),
                -2047944441,
            ),
            (Datum::string("iceberg"), 1210000089),
            (
                Datum::uuid(uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap()),
                1488055340,
            ),
            (Datum::fixed(vec![0u8, 1, 2, 3]), -188683207),
            (Datum::binary(vec![0u8, 1, 2, 3]), -188683207),
        ];
        for (datum, hash) in cases {
            for n in [16u32, 1024] {
                let expected = ((hash & 0x7fff_ffff) % n as i64) as i32;
                let got = apply(Transform::Bucket(n), datum.clone());
                assert_eq!(got, Datum::int(expected), "bucket[{n}] of {datum}");
            }
        }
    }

    #[test]
    fn truncate_floors_and_counts_code_points() {
        assert_eq!(apply(Transform::Truncate(10), Datum::int(1)), Datum::int(0));
        assert_eq!(
            apply(Transform::Truncate(10), Datum::int(-1)),
            Datum::int(-10)
        );
        assert_eq!(
            apply(Transform::Truncate(10), Datum::long(-1)),
            Datum::long(-10)
        );
        // The literal path labels its decimal result decimal(38, 0) whatever the
        // input's scale; the unscaled value is what a manifest stores, under the
        // partition field's own type, so that is what is compared.
        assert_eq!(
            apply(
                Transform::Truncate(10),
                Datum::decimal_from_str("10.65").unwrap()
            )
            .literal(),
            Datum::decimal_from_str("10.60").unwrap().literal()
        );
        assert_eq!(
            apply(Transform::Truncate(3), Datum::string("iceberg")),
            Datum::string("ice")
        );
        // Code points, not bytes: a byte cut would split the euro sign.
        assert_eq!(
            apply(Transform::Truncate(2), Datum::string("\u{20ac}uro")),
            Datum::string("\u{20ac}u")
        );
    }

    /// Before the epoch, Java floors: the last microsecond of 1969 is in day,
    /// hour, month and year -1, not 0.
    #[test]
    fn time_transforms_floor_before_the_epoch() {
        let ts = Datum::timestamp_micros(-1);
        let date = Datum::date(-1);
        assert_eq!(apply(Transform::Year, date.clone()), Datum::int(-1));
        assert_eq!(apply(Transform::Month, date.clone()), Datum::int(-1));
        assert_eq!(apply(Transform::Day, date), Datum::date(-1));
        assert_eq!(apply(Transform::Year, ts.clone()), Datum::int(-1));
        assert_eq!(apply(Transform::Month, ts.clone()), Datum::int(-1));
        assert_eq!(apply(Transform::Hour, ts.clone()), Datum::int(-1));
        assert_eq!(apply(Transform::Day, ts), Datum::date(-1));
        // And after it, the ordinary values.
        assert_eq!(
            apply(
                Transform::Day,
                Datum::timestamp_from_str("2017-11-16T22:31:08").unwrap()
            ),
            Datum::date_from_str("2017-11-16").unwrap()
        );
        assert_eq!(
            apply(
                Transform::Hour,
                Datum::timestamp_from_str("1970-01-02T01:00:00").unwrap()
            ),
            Datum::int(25)
        );
    }

    /// The array path is the one a write uses, through iceberg-rust's
    /// partition value calculator, so it is pinned separately from the literal
    /// path above.
    #[test]
    fn the_array_path_agrees_before_and_after_the_epoch() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Date32Type, Int32Type};
        use arrow_array::{
            ArrayRef, Date32Array, Int32Array, StringArray, TimestampMicrosecondArray,
            TimestampNanosecondArray,
        };
        use std::sync::Arc;

        let run = |t: Transform, a: ArrayRef| {
            create_transform_function(&t).unwrap().transform(a).unwrap()
        };

        let micros: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
            -1i64,
            0,
            86_400_000_000 - 1,
            -86_400_000_001,
        ]));
        let days = run(Transform::Day, micros.clone());
        assert_eq!(
            days.as_primitive::<Date32Type>().values().to_vec(),
            vec![-1, 0, 0, -2]
        );
        let hours = run(Transform::Hour, micros.clone());
        assert_eq!(
            hours.as_primitive::<Int32Type>().values().to_vec(),
            vec![-1, 0, 23, -25]
        );
        let months = run(Transform::Month, micros.clone());
        assert_eq!(
            months.as_primitive::<Int32Type>().values().to_vec(),
            vec![-1, 0, 0, -1]
        );
        let years = run(Transform::Year, micros);
        assert_eq!(
            years.as_primitive::<Int32Type>().values().to_vec(),
            vec![-1, 0, 0, -1]
        );

        let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            -1i64,
            3_600_000_000_000,
        ]));
        let hours = run(Transform::Hour, nanos.clone());
        assert_eq!(
            hours.as_primitive::<Int32Type>().values().to_vec(),
            vec![-1, 1]
        );
        let days = run(Transform::Day, nanos);
        assert_eq!(
            days.as_primitive::<Date32Type>().values().to_vec(),
            vec![-1, 0]
        );

        let dates: ArrayRef = Arc::new(Date32Array::from(vec![-1, 0, 31]));
        let months = run(Transform::Month, dates);
        assert_eq!(
            months.as_primitive::<Int32Type>().values().to_vec(),
            vec![-1, 0, 1]
        );

        let ints: ArrayRef = Arc::new(Int32Array::from(vec![34, -1, 1]));
        let buckets = run(Transform::Bucket(16), ints.clone());
        assert_eq!(
            buckets.as_primitive::<Int32Type>().value(0),
            ((2017239379i64 & 0x7fff_ffff) % 16) as i32
        );
        let truncated = run(Transform::Truncate(10), ints);
        assert_eq!(
            truncated.as_primitive::<Int32Type>().values().to_vec(),
            vec![30, -10, 0]
        );

        let strings: ArrayRef = Arc::new(StringArray::from(vec!["iceberg", "\u{20ac}uro"]));
        let truncated = run(Transform::Truncate(2), strings);
        let truncated = truncated.as_string::<i32>();
        assert_eq!(truncated.value(0), "ic");
        assert_eq!(truncated.value(1), "\u{20ac}u");
    }
}
