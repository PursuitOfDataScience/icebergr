//! Reads, with pushdown.
//!
//! Pushing the filter and the column projection down into scan planning is the
//! entire performance case for Iceberg over reading raw Parquet: manifests carry
//! per-file statistics, so whole files and whole row groups are eliminated
//! before any bytes are read. Both are therefore applied to the `TableScan`
//! rather than to the result in R.
//!
//! `rs_scan_plan` exposes the planned file list so that pushdown can be
//! *verified* rather than assumed -- a filtered scan should plan fewer files and
//! fewer records, and that is a property worth testing directly.

use std::sync::Arc;

use arrow_array::RecordBatchIterator;
use arrow_schema::{Field, Schema as ArrowSchema, SchemaRef};
use extendr_api::prelude::*;
use futures::TryStreamExt;
use iceberg::arrow::{ArrowReaderOptions, schema_to_arrow_schema, type_to_arrow_type};
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_PARTITION, get_metadata_field, get_metadata_field_id, is_metadata_column_name,
};
use iceberg::scan::TableScan;
use iceberg::spec::Type;

use crate::arrow_bridge::{BlockingBatchReader, RReader, export_reader};
use crate::convert::ForR;
use crate::errors::{RError, RResult, ctx};
use crate::predicate::build_predicate;
use crate::runtime::block_on;
use crate::table::{RTable, ReadAt};

/// Plan a scan: which files, which columns, which rows.
///
/// How the files are then read is a separate matter; see `reader_options`.
fn configure(
    tbl: &RTable,
    select: &Option<Vec<String>>,
    filter_json: &Option<String>,
    at: &ReadAt,
    case_sensitive: bool,
    concurrency: Option<i32>,
) -> RResult<TableScan> {
    // Always case-sensitive upstream, whatever the caller asked for. Every name
    // that reaches the builder has already been resolved to the table's own
    // spelling: `select` by icebergr_scan() in R, and each predicate column by
    // `predicate::reference`, which prefers an exact match. Passing
    // `case_sensitive = false` on made iceberg-rust bind the predicate a second
    // time through its case-insensitive index, a map keyed on the lowercased
    // name in which one of `id` and `ID` simply overwrites the other, so on a
    // table holding both, `id > 1` was bound to the string column `ID` and the
    // scan failed with "Can't convert datum from int type to string type".
    let mut builder = tbl.table.scan().with_case_sensitive(true);

    // Projection pushdown: only the requested columns are read from Parquet.
    builder = match select {
        Some(cols) if !cols.is_empty() => builder.select(cols.clone()),
        _ => builder.select_all(),
    };

    builder = match at {
        ReadAt::Current => builder,
        ReadAt::Branch(name) => builder.use_ref(name.clone()),
        ReadAt::Snapshot(id) => builder.snapshot_id(*id),
    };

    // Predicate pushdown: used to prune manifests, files and row groups.
    if let Some(json) = filter_json {
        let schema = tbl.schema_at(at)?;
        builder = builder.with_filter(build_predicate(json, &schema, case_sensitive)?);
    }

    if let Some(n) = positive(concurrency) {
        builder = builder.with_concurrency_limit(n);
    }

    builder
        .build()
        .map_err(|e| ctx("could not plan the scan", e))
}

/// A setting R passes as a count, where absent means iceberg-rust's default.
fn positive(n: Option<i32>) -> Option<usize> {
    n.and_then(|n| usize::try_from(n).ok()).filter(|n| *n > 0)
}

/// How the planned files are read: batch size, pruning inside a file, and how
/// many files are open at once.
pub fn reader_options(
    batch_size: usize,
    row_group_filtering: bool,
    row_selection: bool,
    concurrency: Option<i32>,
) -> ArrowReaderOptions {
    let options = ArrowReaderOptions::builder()
        .with_row_group_filtering_enabled(row_group_filtering)
        .with_row_selection_enabled(row_selection)
        .with_batch_size(batch_size);
    // The builder records in its type which settings were given, so the two
    // cases cannot share a variable.
    match positive(concurrency) {
        Some(c) => options.with_data_file_concurrency_limit(c).build(),
        None => options.build(),
    }
}

/// How many rows a batch has when nobody says.
///
/// Up to about 8,192 rows, larger batches are read faster. The Parquet reader's own 1,024
/// remain for a table whose rows are large, where so many would take much memory, and for
/// one of which that is not known. A `limit` that is known to be met by the first rows
/// needs no larger batch than that.
pub fn usual_batch_size(tbl: &RTable, at: &ReadAt, limit: Option<usize>) -> usize {
    const ROWS: usize = 8192;
    const LARGE_ROW: f64 = 4096.0;
    let metadata = tbl.metadata();
    let snapshot = match at {
        ReadAt::Current => metadata.current_snapshot(),
        ReadAt::Branch(name) => metadata.snapshot_for_ref(name),
        ReadAt::Snapshot(id) => metadata.snapshot_by_id(*id),
    };
    let total = |of: &str| -> Option<f64> {
        let summary = &snapshot?.summary().additional_properties;
        summary.get(of)?.parse().ok()
    };
    let rows = match (total("total-files-size"), total("total-records")) {
        (Some(bytes), Some(rows)) if bytes < rows * LARGE_ROW => ROWS,
        _ => 1024,
    };
    limit.map_or(rows, |limit| limit.clamp(1, rows))
}

/// The schema to report when a scan yields no batches at all.
///
/// Derived from the schema the scan was planned with (see `RTable::schema_at`):
/// a read of a table whose columns have since changed must report the columns
/// it would have had, whether or not it happens to be empty.
fn fallback_schema(tbl: &RTable, select: &Option<Vec<String>>, at: &ReadAt) -> RResult<SchemaRef> {
    let iceberg_schema = tbl.schema_at(at)?;
    let full = schema_to_arrow_schema(iceberg_schema.as_ref())
        .map_err(|e| ctx("could not convert the Iceberg schema to Arrow", e))?;

    match select {
        Some(cols) if !cols.is_empty() => {
            let mut fields = Vec::with_capacity(cols.len());
            for c in cols {
                // A metadata column is not in the table schema; its type comes
                // from Iceberg's reserved fields, and `_partition`'s from every
                // partition spec the table has had, which is what a read that
                // finds rows reports.
                if is_metadata_column_name(c) && full.field_with_name(c).is_err() {
                    let data_type = if c == RESERVED_COL_NAME_PARTITION {
                        let ptype = tbl
                            .metadata()
                            .unified_partition_type(&iceberg_schema)
                            .map_err(|e| ctx("could not type the _partition column", e))?;
                        type_to_arrow_type(&Type::Struct(ptype))
                    } else {
                        let id = get_metadata_field_id(c)
                            .map_err(|e| ctx("unknown metadata column", e))?;
                        let field = get_metadata_field(id)
                            .map_err(|e| ctx("unknown metadata column", e))?;
                        type_to_arrow_type(&field.field_type)
                    }
                    .map_err(|e| ctx("could not type a metadata column", e))?;
                    fields.push(Arc::new(Field::new(c.clone(), data_type, true)));
                    continue;
                }
                // Matched the way the scan itself matches, so that an empty
                // result does not fail where a non-empty one would have
                // succeeded, nor succeed with a different column: exactly, since
                // iceberg-rust looks a projected name up case-sensitively and R
                // has already resolved it to the table's spelling. A
                // case-insensitive search here picked whichever of `id` and `ID`
                // came first, so an empty `select = "ID"` came back as `id`.
                let f = full
                    .fields()
                    .iter()
                    .find(|f| f.name() == c)
                    .ok_or_else(|| {
                        let mut names: Vec<&str> =
                            full.fields().iter().map(|f| f.name().as_str()).collect();
                        names.sort_unstable();
                        RError::new(format!(
                            "cannot select {c:?}: no such column.\nAvailable columns: {}",
                            names.join(", ")
                        ))
                    })?;
                fields.push(f.clone());
            }
            Ok(Arc::new(ArrowSchema::new(fields)))
        }
        _ => Ok(Arc::new(full)),
    }
}

/// Start a scan, whose rows are then read as `arrow_bridge.rs` offers to.
///
/// `for_r` converts the types nanoarrow cannot turn into R vectors (uuid,
/// fixed) as batches arrive; the raw stream handed to arrow or DuckDB keeps
/// Iceberg's own Arrow types.
#[extendr]
#[allow(clippy::too_many_arguments)]
fn rs_scan_start(
    tbl: ExternalPtr<RTable>,
    select: Nullable<Vec<String>>,
    filter_json: Nullable<String>,
    snapshot_id: Nullable<String>,
    branch: Nullable<String>,
    batch_size: Nullable<i32>,
    case_sensitive: bool,
    row_group_filtering: bool,
    row_selection: bool,
    concurrency: Nullable<i32>,
    limit: Nullable<f64>,
    for_r: bool,
) -> RResult<ExternalPtr<RReader>> {
    let select = select.into_option();
    let filter_json = filter_json.into_option();
    let at = tbl.read_at(snapshot_id.into_option(), branch.into_option())?;

    let concurrency = concurrency.into_option();
    let scan = configure(
        &tbl,
        &select,
        &filter_json,
        &at,
        case_sensitive,
        concurrency,
    )?;
    // A double, because R's integers stop at 2^31. R has checked that it is a count.
    let limit = limit.into_option().map(|n| n as usize);
    let batch_size = positive(batch_size.into_option()).unwrap_or_else(|| {
        let first = limit.filter(|_| filter_json.is_none());
        usual_batch_size(&tbl, &at, first)
    });
    let options = reader_options(batch_size, row_group_filtering, row_selection, concurrency);

    let stream =
        block_on(scan.to_arrow(options)).map_err(|e| ctx("could not start the scan", e))?;
    let fallback = fallback_schema(&tbl, &select, &at)?;
    let converter = ForR::new(tbl.schema_at(&at)?.as_ref(), for_r);
    let reader = BlockingBatchReader::new(stream, fallback, Some(converter), limit)?;
    Ok(ExternalPtr::new(RReader::new(reader)))
}

/// The columns that a scan returns, as a stream without a row in it, for R to convert
/// as it converts one that has rows: what class a column gets is for R to say.
#[extendr]
fn rs_scan_prototype(
    tbl: ExternalPtr<RTable>,
    select: Nullable<Vec<String>>,
    snapshot_id: Nullable<String>,
    branch: Nullable<String>,
    stream_addr: &str,
) -> RResult<()> {
    let at = tbl.read_at(snapshot_id.into_option(), branch.into_option())?;
    let schema = fallback_schema(&tbl, &select.into_option(), &at)?;
    let schema = ForR::new(tbl.schema_at(&at)?.as_ref(), true).convert_schema(&schema);
    export_reader(
        stream_addr,
        Box::new(RecordBatchIterator::new(std::iter::empty(), schema)),
    )
}

/// The planned file list for a scan, without reading any data.
///
/// This is what makes pushdown observable: compare `sum(record_count)` between a
/// filtered and an unfiltered plan. The delete files each task applies are
/// returned as a second, long table keyed by the task's row, because a
/// merge-on-read table's cost and correctness both turn on them.
#[extendr]
fn rs_scan_plan(
    tbl: ExternalPtr<RTable>,
    select: Nullable<Vec<String>>,
    filter_json: Nullable<String>,
    snapshot_id: Nullable<String>,
    branch: Nullable<String>,
    case_sensitive: bool,
) -> RResult<List> {
    let at = tbl.read_at(snapshot_id.into_option(), branch.into_option())?;
    let scan = configure(
        &tbl,
        &select.into_option(),
        &filter_json.into_option(),
        &at,
        case_sensitive,
        None,
    )?;
    let schema = tbl.schema_at(&at)?;

    // Drained into the output columns as it arrives, rather than collected into
    // a Vec<FileScanTask> first: a task carries its schema, its predicate and
    // its delete-file list, and holding every one of them alongside the columns
    // was the avoidable half of the peak.
    let mut paths: Vec<String> = Vec::new();
    let mut records: Vec<Rfloat> = Vec::new();
    let mut sizes: Vec<f64> = Vec::new();
    let mut starts: Vec<f64> = Vec::new();
    let mut lengths: Vec<f64> = Vec::new();
    let mut formats: Vec<String> = Vec::new();
    let mut spec_ids: Vec<Rint> = Vec::new();
    let mut partitions: Vec<Rstr> = Vec::new();
    let mut delete_counts: Vec<i32> = Vec::new();
    let mut del_row: Vec<i32> = Vec::new();
    let mut del_path: Vec<String> = Vec::new();
    let mut del_type: Vec<String> = Vec::new();
    let mut del_records: Vec<Rfloat> = Vec::new();

    block_on(async {
        let mut stream = scan.plan_files().await?;
        while let Some(task) = stream.try_next().await? {
            let row = paths.len() as i32 + 1;
            // Only populated when the whole file is being read; a split task
            // legitimately has no record count, and NA says so honestly rather
            // than pretending it is zero.
            records.push(match task.record_count() {
                Some(n) => Rfloat::from(n as f64),
                None => Rfloat::na(),
            });
            sizes.push(task.file_size_in_bytes() as f64);
            starts.push(task.start() as f64);
            lengths.push(task.length() as f64);
            formats.push(task.data_file_format().to_string().to_ascii_lowercase());
            match (task.partition_spec(), task.partition()) {
                (Some(spec), Some(values)) if !spec.is_unpartitioned() => {
                    spec_ids.push(Rint::from(spec.spec_id()));
                    partitions.push(Rstr::from(spec.partition_to_path(values, schema.clone())));
                }
                (Some(spec), _) => {
                    spec_ids.push(Rint::from(spec.spec_id()));
                    partitions.push(Rstr::na());
                }
                _ => {
                    spec_ids.push(Rint::na());
                    partitions.push(Rstr::na());
                }
            }
            delete_counts.push(task.deletes().len() as i32);
            for d in task.deletes() {
                del_row.push(row);
                del_path.push(d.file_path().to_string());
                del_type.push(
                    match d.file_type() {
                        iceberg::spec::DataContentType::Data => "data",
                        iceberg::spec::DataContentType::PositionDeletes => "position_deletes",
                        iceberg::spec::DataContentType::EqualityDeletes => "equality_deletes",
                    }
                    .to_string(),
                );
                del_records.push(match d.record_count() {
                    Some(n) => Rfloat::from(n as f64),
                    None => Rfloat::na(),
                });
            }
            paths.push(task.data_file_path().to_string());
        }
        Ok::<_, iceberg::Error>(())
    })
    .map_err(|e| ctx("could not plan the scan", e))?;

    Ok(list!(
        tasks = list!(
            data_file_path = paths,
            record_count = records,
            file_size_in_bytes = sizes,
            start = starts,
            length = lengths,
            file_format = formats,
            spec_id = spec_ids,
            partition = partitions,
            delete_file_count = delete_counts
        ),
        deletes = list!(
            row = del_row,
            file_path = del_path,
            content = del_type,
            record_count = del_records
        )
    ))
}

extendr_module! {
    mod scan;
    fn rs_scan_start;
    fn rs_scan_prototype;
    fn rs_scan_plan;
}
