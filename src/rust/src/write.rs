//! Appends.
//!
//! `fast_append` adds new data files and a new snapshot without rewriting
//! anything that already exists. Overwrites, row-level deletes and MERGE are
//! absent from iceberg-rust's transaction API, so they are absent here too.
//!
//! Incoming batches are realigned onto the table's own Arrow schema before being
//! written. A data frame exported from R carries no Iceberg field ids, and the
//! Parquet writer needs them, so matching by column name and casting where types
//! differ is what makes an ordinary data frame appendable.
//!
//! The write streams: the incoming schema is checked against the table before
//! the first batch is read, each batch is aligned and handed to the writer as
//! it arrives, and nothing is buffered beyond what the Parquet writer itself
//! holds. A failure part way, in a later batch's cast or at the commit, removes
//! every data file the append had written, so a failed append leaves the
//! warehouse as it found it.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_cast::CastOptions;
use arrow_schema::{DataType, Schema as ArrowSchema, SchemaRef};
use extendr_api::prelude::*;
use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::compression::CompressionCodec;
use iceberg::io::FileIO;
use iceberg::spec::{DataFile, DataFileFormat, PartitionKey, PrimitiveType, TableMetadata, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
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
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::arrow_bridge::import_reader;
use crate::convert::strings_to_uuid;
use crate::errors::{RResult, ctx};
use crate::runtime::block_on;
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

/// The codec an explicit `compression` argument names.
fn compression_from(name: &str) -> RResult<Compression> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "zstd" => Compression::ZSTD(ZstdLevel::default()),
        "snappy" => Compression::SNAPPY,
        "gzip" => Compression::GZIP(GzipLevel::default()),
        "lz4" => Compression::LZ4_RAW,
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        other => {
            return Err(extendr_api::Error::Other(format!(
                "unknown compression {other:?}; expected one of \"zstd\", \
                 \"snappy\", \"gzip\", \"lz4\", \"uncompressed\""
            )));
        }
    })
}

/// The codec a table's `write.parquet.compression-codec` (and level) names.
fn compression_of_table(codec: CompressionCodec) -> RResult<Compression> {
    let bad = |what: &str| extendr_api::Error::Other(format!("invalid {what} compression level"));
    Ok(match codec {
        CompressionCodec::None => Compression::UNCOMPRESSED,
        CompressionCodec::Snappy => Compression::SNAPPY,
        CompressionCodec::Lzo => Compression::LZO,
        CompressionCodec::Lz4 => Compression::LZ4,
        CompressionCodec::Lz4Raw => Compression::LZ4_RAW,
        CompressionCodec::Zstd(level) => {
            Compression::ZSTD(ZstdLevel::try_new(level as i32).map_err(|_| bad("zstd"))?)
        }
        CompressionCodec::Gzip(level) => {
            Compression::GZIP(GzipLevel::try_new(level as u32).map_err(|_| bad("gzip"))?)
        }
        CompressionCodec::Brotli(level) => {
            Compression::BROTLI(BrotliLevel::try_new(level as u32).map_err(|_| bad("brotli"))?)
        }
    })
}

/// Parquet writer settings: the table's `write.parquet.*` properties, as every
/// other engine writing the table would use them, with the codec overridden
/// when the caller named one.
fn writer_properties(
    metadata: &TableMetadata,
    compression: Option<&str>,
) -> RResult<WriterProperties> {
    let props = metadata.table_properties();
    let p = |e| ctx("the table has an invalid write property", e);
    let codec = match compression {
        Some(name) => compression_from(name)?,
        None => compression_of_table(props.parquet_compression_codec().map_err(p)?)?,
    };
    Ok(WriterProperties::builder()
        .set_compression(codec)
        .set_max_row_group_bytes(Some(props.parquet_row_group_size_bytes().map_err(p)?))
        .set_data_page_size_limit(props.parquet_page_size_bytes().map_err(p)?)
        .set_data_page_row_count_limit(props.parquet_page_row_limit().map_err(p)?)
        .set_dictionary_page_size_limit(props.parquet_dict_size_bytes().map_err(p)?)
        .build())
}

/// A location generator that remembers every location it hands out.
///
/// This is how a failed append finds the files it wrote: the writer reports its
/// data files only when it closes, which a failure part way never reaches.
#[derive(Clone)]
struct Recording<L: LocationGenerator> {
    inner: L,
    seen: Arc<Mutex<Vec<String>>>,
}

impl<L: LocationGenerator> LocationGenerator for Recording<L> {
    fn generate_location(&self, partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        let location = self.inner.generate_location(partition_key, file_name);
        if let Ok(mut seen) = self.seen.lock() {
            seen.push(location.clone());
        }
        location
    }
}

/// Remove what a failed append wrote, best effort, and say what could not be.
fn remove_written(file_io: &FileIO, paths: &[String]) -> Option<String> {
    let mut left = Vec::new();
    for path in paths {
        let gone = block_on(async {
            match file_io.exists(path).await {
                Ok(false) => Ok(()),
                _ => file_io.delete(path).await,
            }
        });
        if gone.is_err() {
            left.push(path.clone());
        }
    }
    (!left.is_empty()).then(|| {
        format!(
            "\nThese data files were written and could not be removed: {}",
            left.join(", ")
        )
    })
}

/// Check the incoming columns against the table before any batch is read.
///
/// Every check that depends only on the names is made here, so a typo or a
/// stale data frame is refused before a single file exists.
fn check_columns(incoming: &ArrowSchema, target: &SchemaRef) -> RResult<()> {
    // Columns are looked up by name, and a name lookup finds the first of two
    // columns that share one: `data.frame(a = 1, a = 2, check.names = FALSE)`
    // appended the first `a` and dropped the second without a word.
    let mut seen = HashSet::new();
    let mut repeated: Vec<&str> = incoming
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| !seen.insert(*n))
        .collect();
    if !repeated.is_empty() {
        repeated.sort_unstable();
        repeated.dedup();
        return Err(extendr_api::Error::Other(format!(
            "the data has more than one column named {}.\n\
             Each column of the table has to be supplied exactly once.",
            repeated
                .iter()
                .map(|n| format!("{n:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    // A column the table does not have is almost always a typo or a stale
    // data frame, and silently dropping it would lose data without a word.
    let mut unexpected: Vec<&str> = incoming
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| target.field_with_name(n).is_err())
        .collect();
    if !unexpected.is_empty() {
        unexpected.sort_unstable();
        let mut expected: Vec<&str> = target.fields().iter().map(|f| f.name().as_str()).collect();
        expected.sort_unstable();
        return Err(extendr_api::Error::Other(format!(
            "the data has {} column(s) that the table does not: {}.\n\
             Table columns are: {}.\n\
             To add them to the table first, use icebergr_update_schema(), or \
             icebergr_append(evolve = TRUE).",
            unexpected.len(),
            unexpected.join(", "),
            expected.join(", ")
        )));
    }

    // Every column has to be present, because guessing that an absent one
    // meant NA turns a mistyped name into a silent column of nulls.
    for field in target.fields() {
        if incoming.index_of(field.name()).is_err() {
            return Err(extendr_api::Error::Other(format!(
                "the data is missing column {:?}, which the table has.\n\
                 Every column of the table must appear in the data; supply it as \
                 NA if there is no value for it.",
                field.name()
            )));
        }
    }
    Ok(())
}

/// Reshape a batch from R onto the table's Arrow schema.
///
/// Columns are matched by name, not by position, so column order in the data
/// frame does not matter; `check_columns` has already made sure every name is
/// there exactly once. Types are cast when they differ, which is what lets an R
/// `Date` or `POSIXct` land in the right Iceberg type, and a character column
/// bound for a `uuid` column is parsed.
fn align_batch(
    batch: &RecordBatch,
    target: &SchemaRef,
    uuids: &HashSet<String>,
) -> RResult<RecordBatch> {
    let incoming = batch.schema();
    let mut columns = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let idx = incoming.index_of(field.name()).map_err(|_| {
            extendr_api::Error::Other(format!("the data is missing column {:?}", field.name()))
        })?;
        let column = batch.column(idx);

        let is_text = matches!(
            column.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        let column = if column.data_type() == field.data_type() {
            column.clone()
        } else if uuids.contains(field.name()) && is_text {
            strings_to_uuid(column, field.name()).map_err(extendr_api::Error::Other)?
        } else {
            // safe = false, deliberately. The default cast replaces a value it
            // cannot represent with a *null*: appending 3e9 to an `int` column,
            // or "abc" to any numeric one, would otherwise write NA over the
            // caller's data and commit it without a word. Refusing the append is
            // the only answer that does not silently lose data.
            arrow_cast::cast_with_options(
                column,
                field.data_type(),
                &CastOptions {
                    safe: false,
                    ..CastOptions::default()
                },
            )
            .map_err(|e| {
                extendr_api::Error::Other(format!(
                    "column {:?} is {} in the data but {} in the table, and the \
                     two cannot be reconciled: {e}",
                    field.name(),
                    column.data_type(),
                    field.data_type()
                ))
            })?
        };
        // A required column refuses NA with the row, rather than with Arrow's
        // "declared as non-nullable but contains null values".
        if !field.is_nullable() && column.null_count() > 0 {
            let row = (0..column.len()).find(|i| column.is_null(*i)).unwrap_or(0) + 1;
            return Err(extendr_api::Error::Other(format!(
                "column {:?} is required, and the data has NA in it (row {row} of a batch).",
                field.name()
            )));
        }
        columns.push(column);
    }

    RecordBatch::try_new(target.clone(), columns)
        .map_err(|e| ctx("the data does not fit the table schema", e))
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

/// The writer an append feeds: one data-file writer for an unpartitioned
/// table, or one per partition behind a fanout for a partitioned one.
///
/// Exactly one exists per append, so the size difference between the two
/// variants clippy warns about costs one allocation's worth of stack, once.
#[allow(clippy::large_enum_variant)]
enum Sink<B: IcebergWriterBuilder> {
    Plain(B::R),
    Partitioned {
        splitter: RecordBatchPartitionSplitter,
        writer: FanoutWriter<B>,
        open: HashSet<String>,
        limit: usize,
    },
}

#[extendr]
#[allow(clippy::too_many_arguments)]
fn rs_table_append(
    tbl: ExternalPtr<RTable>,
    stream_addr: &str,
    compression: Nullable<String>,
    property_keys: Vec<String>,
    property_values: Vec<String>,
    catalog_kind: &str,
    max_partitions: i32,
) -> RResult<ExternalPtr<RTable>> {
    if property_keys.len() != property_values.len() {
        return Err("internal error: snapshot property keys and values differ in length".into());
    }

    let table = &tbl.table;
    let metadata = table.metadata();
    let iceberg_schema = metadata.current_schema().clone();
    let table_name = table.identifier().name().to_string();

    // A table whose default file format another engine set to ORC or Avro
    // expects its files in that format; writing Parquet into it anyway would be
    // valid Iceberg and still not what the table asked for.
    let format = metadata
        .table_properties()
        .write_format_default()
        .map_err(|e| ctx("the table has an invalid write property", e))?;
    if !format.eq_ignore_ascii_case("parquet") {
        return Err(extendr_api::Error::Other(format!(
            "cannot append to {table_name:?}: its write.format.default is {format:?}, and \
             icebergr writes only Parquet."
        )));
    }

    // Before writing, and for the same reason. Iceberg names each metadata
    // file <table>/metadata/<version>-<uuid>.metadata.json and derives the next
    // one by parsing the current one -- during the *commit*, once the data files
    // are already on disk. So a table registered from a metadata file that does
    // not follow the convention reads perfectly well and then fails its first
    // append with an error that names neither the file nor the convention.
    if derives_next_metadata_location(catalog_kind)
        && let Some(location) = table.metadata_location()
        && let Some(why) = uncommittable_because(location)
    {
        // Split for the message only, on either separator, so that the file
        // name is quoted on its own whichever way the path is written.
        let (dir, file) = location.rsplit_once(['/', '\\']).unwrap_or(("", location));
        return Err(extendr_api::Error::Other(format!(
            "cannot append to {table_name:?}: its metadata file is {file:?} in {dir:?}, \
             and {why}.\n\
             Iceberg writes the next metadata file beside the current one and \
             derives its name from the current name, so a commit needs \
             <table>/metadata/<version>-<uuid>.metadata.json. Reading such a \
             table works. Re-register it from the file the writing engine \
             produced, in its own metadata directory, or open the warehouse with \
             a directory catalog, which names its own files."
        )));
    }

    // The Iceberg schema converted to Arrow carries the field-id metadata that
    // the Parquet writer needs.
    let target: SchemaRef = Arc::new(
        ArrowSchema::try_from(iceberg_schema.as_ref())
            .map_err(|e| ctx("could not convert the table schema to Arrow", e))?,
    );
    let uuids: HashSet<String> = iceberg_schema
        .as_struct()
        .fields()
        .iter()
        .filter(|f| matches!(*f.field_type, Type::Primitive(PrimitiveType::Uuid)))
        .map(|f| f.name.clone())
        .collect();

    let mut reader = import_reader(stream_addr)?;
    check_columns(reader.schema().as_ref(), &target)?;

    let writer_props = writer_properties(metadata, compression.into_option().as_deref())?;
    let target_file_size = metadata
        .table_properties()
        .write_target_file_size_bytes()
        .map_err(|e| ctx("the table has an invalid write property", e))?;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let object_storage = metadata
        .properties()
        .get("write.object-storage.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    // A fresh uuid per append keeps file names from colliding across appends.
    let file_name_generator = DefaultFileNameGenerator::new(
        "icebergr".to_string(),
        Some(uuid::Uuid::new_v4().to_string()),
        DataFileFormat::Parquet,
    );
    let parquet = ParquetWriterBuilder::new(writer_props, iceberg_schema.clone());
    let where_err = |e| ctx("could not determine where to write data files", e);

    let spec = metadata.default_partition_spec().clone();
    let max_partitions = max_partitions.max(1) as usize;

    // Generic over the location generator, so each branch below names its own
    // concrete type once.
    macro_rules! run {
        ($location:expr) => {{
            let location = Recording {
                inner: $location,
                seen: seen.clone(),
            };
            let rolling = RollingFileWriterBuilder::new(
                parquet,
                target_file_size,
                table.file_io().clone(),
                location,
                file_name_generator,
            );
            let builder = DataFileWriterBuilder::new(rolling);
            write_all(
                &mut reader,
                builder,
                &spec,
                &iceberg_schema,
                &target,
                &uuids,
                max_partitions,
            )
        }};
    }
    let written: RResult<Option<Vec<DataFile>>> = if object_storage {
        run!(ObjectStorageLocationGenerator::new(metadata).map_err(where_err)?)
    } else {
        run!(DefaultLocationGenerator::new(metadata).map_err(where_err)?)
    };

    let fail = |e: extendr_api::Error| -> extendr_api::Error {
        let paths = seen.lock().map(|v| v.clone()).unwrap_or_default();
        match remove_written(table.file_io(), &paths) {
            Some(left) => extendr_api::Error::Other(format!("{e}{left}")),
            None => e,
        }
    };

    let data_files = match written {
        Ok(Some(files)) => files,
        // Committing an empty snapshot would add a row to the table's history
        // that says nothing happened. Leave the table untouched instead; the R
        // side reports this.
        Ok(None) => {
            return Ok(ExternalPtr::new(RTable {
                catalog: tbl.catalog.clone(),
                table: table.clone(),
            }));
        }
        Err(e) => return Err(fail(e)),
    };

    let snapshot_properties: HashMap<String, String> =
        property_keys.into_iter().zip(property_values).collect();

    let committed = block_on(async {
        let tx = Transaction::new(table);
        let mut action = tx.fast_append().add_data_files(data_files);
        if !snapshot_properties.is_empty() {
            action = action.set_snapshot_properties(snapshot_properties);
        }
        let tx = action.apply(tx)?;
        tx.commit(tbl.catalog.as_ref()).await
    })
    .map_err(|e| ctx("could not commit the append", e));

    match committed {
        Ok(new_table) => Ok(ExternalPtr::new(RTable {
            catalog: tbl.catalog.clone(),
            table: new_table,
        })),
        Err(e) => Err(fail(e)),
    }
}

/// Read every batch, align it, route it to its partition and write it.
///
/// `Ok(None)` when the stream held no rows, in which case nothing was written.
fn write_all<B>(
    reader: &mut arrow::ffi_stream::ArrowArrayStreamReader,
    builder: B,
    spec: &iceberg::spec::PartitionSpecRef,
    schema: &iceberg::spec::SchemaRef,
    target: &SchemaRef,
    uuids: &HashSet<String>,
    max_partitions: usize,
) -> RResult<Option<Vec<DataFile>>>
where
    B: IcebergWriterBuilder,
{
    let write_err = |e| ctx("could not write the data files", e);
    let mut sink: Option<Sink<B>> = None;
    let mut builder = Some(builder);

    for batch in reader.by_ref() {
        let batch = batch.map_err(|e| ctx("could not read the data from R", e))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = align_batch(&batch, target, uuids)?;

        // Built on the first non-empty batch, so an empty append opens no file.
        if sink.is_none() {
            let b = builder.take().expect("builder is consumed once");
            sink = Some(if spec.is_unpartitioned() {
                Sink::Plain(block_on(b.build(None)).map_err(write_err)?)
            } else {
                let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
                    schema.clone(),
                    spec.clone(),
                )
                .map_err(|e| ctx("could not compute the table's partition values", e))?;
                Sink::Partitioned {
                    splitter,
                    writer: FanoutWriter::new(b),
                    open: HashSet::new(),
                    limit: max_partitions,
                }
            });
        }

        match sink.as_mut().expect("sink was just built") {
            // One block_on per slice of rows rather than one around the whole
            // write: the timeout in block_on bounds a single call, so wrapped
            // around everything it bounded the whole upload. A slice is a view,
            // not a copy, and Parquet row groups are sized by the writer rather
            // than by the calls it receives, so the files come out the same.
            Sink::Plain(writer) => {
                let mut offset = 0;
                while offset < batch.num_rows() {
                    let len = WRITE_SLICE_ROWS.min(batch.num_rows() - offset);
                    block_on(writer.write(batch.slice(offset, len))).map_err(write_err)?;
                    offset += len;
                }
            }
            Sink::Partitioned {
                splitter,
                writer,
                open,
                limit,
            } => {
                let parts = splitter
                    .split(&batch)
                    .map_err(|e| ctx("could not compute the table's partition values", e))?;
                for (key, part) in parts {
                    let path = key.to_path();
                    if !open.contains(&path) {
                        if open.len() >= *limit {
                            return Err(extendr_api::Error::Other(format!(
                                "this append would write to more than {limit} partitions at \
                                 once, each with its own open file. Append the data in \
                                 smaller pieces, or raise `max_partitions` if that many \
                                 partitions is intended."
                            )));
                        }
                        open.insert(path);
                    }
                    block_on(writer.write(key, part)).map_err(write_err)?;
                }
            }
        }
    }

    match sink {
        None => Ok(None),
        Some(Sink::Plain(mut writer)) => Ok(Some(block_on(writer.close()).map_err(write_err)?)),
        Some(Sink::Partitioned { writer, .. }) => {
            Ok(Some(block_on(writer.close()).map_err(write_err)?))
        }
    }
}

extendr_module! {
    mod write;
    fn rs_table_append;
}

#[cfg(test)]
mod tests {
    use super::{
        derives_next_metadata_location, metadata_name_is_committable, uncommittable_because,
    };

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
