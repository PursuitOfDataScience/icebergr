//! Metadata tables: the files and manifests behind a snapshot.
//!
//! These are what anyone needs to understand a table's layout: which files a
//! snapshot holds, how big they are, how they are partitioned, and the column
//! statistics a filter prunes on. They are read from the manifests directly,
//! without touching any data file.

use std::collections::{BTreeMap, HashMap};

use extendr_api::prelude::*;
use iceberg::spec::{
    DataContentType, DataFileFormat, Datum, ManifestContentType, ManifestStatus, PrimitiveLiteral,
};

use crate::errors::{RResult, ctx};
use crate::runtime::block_on;
use crate::table::RTable;

fn content_label(c: DataContentType) -> &'static str {
    match c {
        DataContentType::Data => "data",
        DataContentType::PositionDeletes => "position_deletes",
        DataContentType::EqualityDeletes => "equality_deletes",
    }
}

fn format_label(f: DataFileFormat) -> String {
    f.to_string().to_ascii_lowercase()
}

fn opt_f64(v: Option<u64>) -> Rfloat {
    match v {
        Some(n) => Rfloat::from(n as f64),
        None => Rfloat::na(),
    }
}

/// The smallest or the largest value of a column as text. iceberg-rust puts text in quotes, and
/// a string in R ends at a NUL.
fn bound(value: Option<&Datum>) -> Rstr {
    match value {
        None => Rstr::na(),
        Some(datum) => Rstr::from(match datum.literal() {
            PrimitiveLiteral::String(text) => text.replace('\0', "\\0"),
            _ => datum.to_string(),
        }),
    }
}

/// The snapshot to read: the one named, or the current one.
fn snapshot_of(
    tbl: &RTable,
    snapshot_id: Option<String>,
) -> RResult<Option<iceberg::spec::SnapshotRef>> {
    let metadata = tbl.metadata();
    match snapshot_id {
        Some(id) => {
            let id = tbl.resolve_snapshot(&id)?;
            Ok(metadata.snapshot_by_id(id).cloned())
        }
        None => Ok(metadata.current_snapshot().cloned()),
    }
}

/// Every live file of a snapshot, data and delete files alike, with its column
/// statistics flattened into a second, long table keyed by the file's row.
#[extendr]
fn rs_table_files(tbl: ExternalPtr<RTable>, snapshot_id: Nullable<String>) -> RResult<List> {
    tbl.check_unrestricted()?;
    let snapshot = snapshot_of(&tbl, snapshot_id.into_option())?;
    let metadata = tbl.metadata();
    let table = &tbl.table;

    // Statistics are keyed by field id; name them from the schema the snapshot
    // was written with, falling back to the current one.
    let schema = match &snapshot {
        Some(s) => s
            .schema(metadata)
            .unwrap_or_else(|_| metadata.current_schema().clone()),
        None => metadata.current_schema().clone(),
    };
    let column_name = |id: i32| -> String {
        schema
            .name_by_field_id(id)
            .map(str::to_string)
            .unwrap_or_else(|| format!("<field {id}>"))
    };

    let mut content = Vec::new();
    let mut paths = Vec::new();
    let mut formats = Vec::new();
    let mut spec_ids = Vec::new();
    let mut partitions = Vec::new();
    let mut records = Vec::new();
    let mut sizes = Vec::new();
    let mut sequence = Vec::new();
    let mut added_by = Vec::new();
    let mut sort_ids = Vec::new();

    let mut stat_row = Vec::new();
    let mut stat_column = Vec::new();
    let mut stat_size = Vec::new();
    let mut stat_values = Vec::new();
    let mut stat_nulls = Vec::new();
    let mut stat_nans = Vec::new();
    let mut stat_lower = Vec::new();
    let mut stat_upper = Vec::new();

    if let Some(snapshot) = snapshot {
        block_on(async {
            let list = table.manifest_list_reader(&snapshot).load().await?;
            for manifest_file in list.entries() {
                let manifest = table.manifest_reader().read(manifest_file).await?;
                let spec = metadata
                    .partition_spec_by_id(manifest_file.partition_spec_id)
                    .cloned();
                for entry in manifest.entries() {
                    if entry.status() == ManifestStatus::Deleted {
                        continue;
                    }
                    let file = entry.data_file();
                    let row = paths.len() as i32 + 1;
                    content.push(content_label(file.content_type()).to_string());
                    paths.push(file.file_path().to_string());
                    formats.push(format_label(file.file_format()));
                    spec_ids.push(manifest_file.partition_spec_id);
                    partitions.push(match &spec {
                        Some(spec) if !spec.is_unpartitioned() => {
                            Rstr::from(spec.partition_to_path(file.partition(), schema.clone()))
                        }
                        _ => Rstr::na(),
                    });
                    records.push(file.record_count() as f64);
                    sizes.push(file.file_size_in_bytes() as f64);
                    sequence.push(match entry.sequence_number() {
                        Some(n) => Rfloat::from(n as f64),
                        None => Rfloat::na(),
                    });
                    added_by.push(match entry.snapshot_id() {
                        Some(id) => Rstr::from(id.to_string()),
                        None => Rstr::na(),
                    });
                    sort_ids.push(match file.sort_order_id() {
                        Some(id) => Rint::from(id),
                        None => Rint::na(),
                    });

                    // One stats row per column that has any statistic at all.
                    let mut ids: Vec<i32> = file
                        .column_sizes()
                        .keys()
                        .chain(file.value_counts().keys())
                        .chain(file.null_value_counts().keys())
                        .chain(file.nan_value_counts().keys())
                        .chain(file.lower_bounds().keys())
                        .chain(file.upper_bounds().keys())
                        .copied()
                        .collect();
                    ids.sort_unstable();
                    ids.dedup();
                    let get = |m: &HashMap<i32, u64>, id: i32| opt_f64(m.get(&id).copied());
                    for id in ids {
                        stat_row.push(row);
                        stat_column.push(column_name(id));
                        stat_size.push(get(file.column_sizes(), id));
                        stat_values.push(get(file.value_counts(), id));
                        stat_nulls.push(get(file.null_value_counts(), id));
                        stat_nans.push(get(file.nan_value_counts(), id));
                        stat_lower.push(bound(file.lower_bounds().get(&id)));
                        stat_upper.push(bound(file.upper_bounds().get(&id)));
                    }
                }
            }
            Ok::<_, iceberg::Error>(())
        })
        .map_err(|e| ctx("could not read the table's manifests", e))?;
    }

    Ok(list!(
        files = list!(
            content = content,
            file_path = paths,
            file_format = formats,
            spec_id = spec_ids,
            partition = partitions,
            record_count = records,
            file_size_in_bytes = sizes,
            sequence_number = sequence,
            added_snapshot_id = added_by,
            sort_order_id = sort_ids
        ),
        stats = list!(
            row = stat_row,
            column = stat_column,
            column_size = stat_size,
            value_count = stat_values,
            null_count = stat_nulls,
            nan_count = stat_nans,
            lower_bound = stat_lower,
            upper_bound = stat_upper
        )
    ))
}

/// The manifests of a snapshot, from its manifest list.
#[extendr]
fn rs_table_manifests(tbl: ExternalPtr<RTable>, snapshot_id: Nullable<String>) -> RResult<List> {
    tbl.check_unrestricted()?;
    let snapshot = snapshot_of(&tbl, snapshot_id.into_option())?;
    let mut paths = Vec::new();
    let mut lengths = Vec::new();
    let mut spec_ids = Vec::new();
    let mut content = Vec::new();
    let mut sequence = Vec::new();
    let mut added_by = Vec::new();
    let mut added_files = Vec::new();
    let mut existing_files = Vec::new();
    let mut deleted_files = Vec::new();
    let mut added_rows = Vec::new();
    let mut existing_rows = Vec::new();
    let mut deleted_rows = Vec::new();

    if let Some(snapshot) = snapshot {
        let list = block_on(tbl.table.manifest_list_reader(&snapshot).load())
            .map_err(|e| ctx("could not read the manifest list", e))?;
        for m in list.entries() {
            paths.push(m.manifest_path.clone());
            lengths.push(m.manifest_length as f64);
            spec_ids.push(m.partition_spec_id);
            content.push(
                match m.content {
                    ManifestContentType::Data => "data",
                    ManifestContentType::Deletes => "deletes",
                }
                .to_string(),
            );
            sequence.push(m.sequence_number as f64);
            added_by.push(m.added_snapshot_id.to_string());
            added_files.push(opt_f64(m.added_files_count.map(u64::from)));
            existing_files.push(opt_f64(m.existing_files_count.map(u64::from)));
            deleted_files.push(opt_f64(m.deleted_files_count.map(u64::from)));
            added_rows.push(opt_f64(m.added_rows_count));
            existing_rows.push(opt_f64(m.existing_rows_count));
            deleted_rows.push(opt_f64(m.deleted_rows_count));
        }
    }

    Ok(list!(
        manifest_path = paths,
        manifest_length = lengths,
        spec_id = spec_ids,
        content = content,
        sequence_number = sequence,
        added_snapshot_id = added_by,
        added_files_count = added_files,
        existing_files_count = existing_files,
        deleted_files_count = deleted_files,
        added_rows_count = added_rows,
        existing_rows_count = existing_rows,
        deleted_rows_count = deleted_rows
    ))
}

/// How many data files each partition spec has in the current snapshot, from the manifest
/// list alone.
#[extendr]
fn rs_table_spec_files(tbl: ExternalPtr<RTable>) -> RResult<List> {
    let mut files: BTreeMap<i32, f64> = BTreeMap::new();
    if let Some(snapshot) = tbl.metadata().current_snapshot() {
        let list = block_on(tbl.table.manifest_list_reader(snapshot).load())
            .map_err(|e| ctx("could not read the manifest list", e))?;
        for m in list.entries() {
            if m.content == ManifestContentType::Data {
                let live = [m.added_files_count, m.existing_files_count];
                *files.entry(m.partition_spec_id).or_default() +=
                    live.iter().flatten().map(|n| f64::from(*n)).sum::<f64>();
            }
        }
    }
    files.retain(|_, n| *n > 0.0);
    let now = tbl.metadata().default_partition_spec_id();
    Ok(list!(
        spec_id = files.keys().copied().collect::<Vec<i32>>(),
        is_default = files.keys().map(|id| *id == now).collect::<Vec<bool>>(),
        data_files = files.values().copied().collect::<Vec<f64>>()
    ))
}

extendr_module! {
    mod meta;
    fn rs_table_files;
    fn rs_table_manifests;
    fn rs_table_spec_files;
}
