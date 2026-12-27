//! Whether a table is whole: every file that it names is there, and is what it says.
//!
//! A table is a tree of files in which each names the next ones and says how large they
//! are: metadata, manifest lists, manifests, data files. icebergr_check() walks it for
//! every snapshot and reports what does not fit. Where the catalog is a local directory,
//! it reads that directory too, because the newest metadata file in it is the table: a
//! damaged one, or two of one version, and nothing opens.
//!
//! It changes nothing. A failure that says nothing about a file, such as a refused
//! credential, is an error and not a finding.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use apache_avro::schema::Schema as AvroSchema;
use extendr_api::prelude::*;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use iceberg::spec::{
    DataContentType, DataFile, ManifestEntryRef, ManifestFile, ManifestStatus, PrimitiveType,
    TableMetadata,
};
use iceberg::table::Table;
use iceberg::{ErrorKind, NamespaceIdent, TableIdent};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

use crate::catalog::RCatalog;
use crate::directory::{metadata_version, with_slashes};
use crate::errors::{RError, RResult, ctx, describe, scrub};
use crate::runtime::block_on;
use crate::storage::{Backend, backend_for, is_gone};
use crate::table::RTable;

/// How many files are looked at together.
const AT_ONCE: usize = 32;

/// How many files are looked at in one call of `block_on()`, whose time limit is then for
/// these and not for a whole table.
const PER_STEP: usize = 1000;

/// The age at which a temporary file is one that nobody is still writing.
const ABANDONED: Duration = Duration::from_secs(3600);

/// Something about a table that is not as it should be.
struct Problem {
    problem: &'static str,
    /// What sort of file it is about.
    content: String,
    file: String,
    detail: String,
    /// Whether the table as it is now needs the file.
    current: bool,
    /// The snapshots that need it.
    snapshots: Vec<i64>,
}

impl Problem {
    fn new(problem: &'static str, content: &str, file: &str, detail: impl Into<String>) -> Self {
        Problem {
            problem,
            content: content.to_string(),
            file: file.to_string(),
            detail: detail.into(),
            current: false,
            snapshots: Vec::new(),
        }
    }
}

/// `n` with what there are of it, `1 row` or `2 rows`.
fn count(n: u64, one: &str) -> String {
    format!("{n} {one}{}", if n == 1 { "" } else { "s" })
}

/// The text of an error about a file's content, or the error if it is about anything else.
fn damage(e: iceberg::Error) -> iceberg::Result<String> {
    match e.kind() {
        ErrorKind::DataInvalid | ErrorKind::FeatureUnsupported => Ok(scrub(describe(&e))),
        _ => Err(e),
    }
}

/// `Some` with the problem's name and text if the file is not there, or not of the size that
/// the table says.
async fn look(
    io: &FileIO,
    path: &str,
    size: Option<u64>,
    lost: impl Fn() -> String,
) -> iceberg::Result<Option<(&'static str, String)>> {
    let is = match io.new_input(path)?.metadata().await {
        Ok(found) => found.size,
        Err(_) if is_gone(io, path).await? => return Ok(Some(("missing", lost()))),
        Err(e) => return Err(e),
    };
    Ok(match size {
        Some(said) if said != is => {
            let detail = format!("It has {}, and the table says {said}.", count(is, "byte"));
            Some(("wrong size", detail))
        }
        _ => None,
    })
}

/// `f` of each item, in the same order.
fn each<'a, T, R, F>(items: &'a [T], f: impl Fn(&'a T) -> F) -> RResult<Vec<R>>
where
    F: Future<Output = iceberg::Result<R>>,
{
    let mut out = Vec::with_capacity(items.len());
    for step in items.chunks(PER_STEP) {
        let done = futures::stream::iter(step).map(&f).buffered(AT_ONCE);
        let done: Vec<R> = block_on(done.try_collect())
            .map_err(|e| ctx("could not look at the table's files", e))?;
        out.extend(done);
    }
    Ok(out)
}

/// A file that the manifests list.
struct Listed {
    content: &'static str,
    size: u64,
    rows: u64,
    /// Indices of the manifests that list it.
    manifests: Vec<usize>,
    /// Its entry, if its bounds have to be compared with the file.
    bounds: Option<ManifestEntryRef>,
}

/// Look at every file that any snapshot of the table needs.
fn examine(table: &Table) -> RResult<Vec<Problem>> {
    let metadata = table.metadata();
    let io = table.file_io();
    let mut found = Vec::new();
    let mut snapshots: Vec<_> = metadata.snapshots().collect();
    snapshots.sort_by_key(|s| (s.sequence_number(), s.timestamp_ms(), s.snapshot_id()));

    // The snapshots' lists of manifests.
    let lists = each(&snapshots, |snapshot| async move {
        let path = snapshot.manifest_list();
        let lost = || "It lists the files of the snapshot.".to_string();
        if let Some(problem) = look(io, path, None, lost).await? {
            return Ok(Err(problem));
        }
        Ok(match table.manifest_list_reader(snapshot).load().await {
            Ok(list) => Ok(list),
            Err(e) => Err(("unreadable", damage(e)?)),
        })
    })?;
    let mut manifests: BTreeMap<String, (ManifestFile, Vec<i64>)> = BTreeMap::new();
    for (snapshot, list) in snapshots.iter().zip(lists) {
        let id = snapshot.snapshot_id();
        match list {
            Err((problem, detail)) => found.push(Problem {
                snapshots: vec![id],
                ..Problem::new(problem, "manifest list", snapshot.manifest_list(), detail)
            }),
            Ok(list) => {
                for manifest in list.entries() {
                    let of = manifests.entry(manifest.manifest_path.clone());
                    of.or_insert_with(|| (manifest.clone(), Vec::new()))
                        .1
                        .push(id);
                }
            }
        }
    }
    let manifests: Vec<(ManifestFile, Vec<i64>)> = manifests.into_values().collect();

    // The manifests.
    let read = each(&manifests, |(manifest, _)| async move {
        let path = manifest.manifest_path.as_str();
        let rows =
            manifest.added_rows_count.unwrap_or(0) + manifest.existing_rows_count.unwrap_or(0);
        let lost = || format!("It lists files with {}.", count(rows, "row"));
        let size = u64::try_from(manifest.manifest_length).ok();
        let mut problems = Vec::new();
        match look(io, path, size, lost).await? {
            Some(missing @ ("missing", _)) => return Ok((vec![missing], None)),
            wrong => problems.extend(wrong),
        }
        let content = match table.manifest_reader().read(manifest).await {
            Ok(content) => Some(content),
            Err(e) => {
                problems.push(("unreadable", damage(e)?));
                None
            }
        };
        let spec = metadata.partition_spec_by_id(manifest.partition_spec_id);
        if content.is_some()
            && spec.is_some_and(|s| s.fields().iter().any(|f| !is_field_name(&f.name)))
        {
            let bytes = io.new_input(path)?.read().await?;
            let names = partition_names(&bytes).map_err(iceberg::Error::from)?;
            let odd: Vec<String> = names
                .iter()
                .filter(|n| !is_field_name(n))
                .map(|n| format!("{n:?}"))
                .collect();
            if !odd.is_empty() {
                problems.push((
                    "invalid name",
                    format!(
                        "It names a partition field {}, which Avro does not allow. icebergr reads \
                         it, and engines that are built on iceberg-rust 0.11 do not.",
                        odd.join(", ")
                    ),
                ));
            }
        }
        Ok((problems, content))
    })?;
    let mut files: BTreeMap<String, Listed> = BTreeMap::new();
    for (i, ((manifest, ids), (problems, content))) in manifests.iter().zip(read).enumerate() {
        for (problem, detail) in problems {
            found.push(Problem {
                snapshots: ids.clone(),
                ..Problem::new(problem, "manifest", &manifest.manifest_path, detail)
            });
        }
        let Some(content) = content else { continue };
        for entry in content.entries() {
            if entry.status() == ManifestStatus::Deleted {
                continue;
            }
            let file = entry.data_file();
            let listed = files
                .entry(file.file_path().to_string())
                .or_insert_with(|| Listed {
                    content: match file.content_type() {
                        DataContentType::Data => "data",
                        DataContentType::PositionDeletes => "position_deletes",
                        DataContentType::EqualityDeletes => "equality_deletes",
                    },
                    size: file.file_size_in_bytes(),
                    rows: file.record_count(),
                    manifests: Vec::new(),
                    bounds: has_doubtful_bounds(file).then(|| entry.clone()),
                });
            listed.manifests.push(i);
        }
    }
    let files: Vec<(String, Listed)> = files.into_iter().collect();

    // The files themselves.
    let looked = each(&files, |(path, file)| async move {
        let lost = || match file.content {
            "data" => format!("It has {} of the table.", count(file.rows, "row")),
            _ => "It says which rows were deleted.".to_string(),
        };
        let problem = look(io, path, Some(file.size), lost).await?;
        match (&problem, &file.bounds) {
            (None, Some(entry)) => wrong_bounds(io, entry.data_file()).await,
            _ => Ok(problem),
        }
    })?;
    for ((path, file), problem) in files.iter().zip(looked) {
        let Some((problem, detail)) = problem else {
            continue;
        };
        let of: HashSet<i64> = file
            .manifests
            .iter()
            .flat_map(|i| manifests[*i].1.iter().copied())
            .collect();
        let ids = snapshots.iter().map(|s| s.snapshot_id());
        found.push(Problem {
            snapshots: ids.filter(|id| of.contains(id)).collect(),
            ..Problem::new(problem, file.content, path, detail)
        });
    }

    // Statistics that other engines have collected.
    let statistics = metadata.statistics_iter();
    let statistics = statistics.map(|s| {
        (
            "statistics",
            &s.statistics_path,
            s.file_size_in_bytes,
            s.snapshot_id,
        )
    });
    let by_partition = metadata.partition_statistics_iter();
    let by_partition = by_partition.map(|s| {
        (
            "partition statistics",
            &s.statistics_path,
            s.file_size_in_bytes,
            s.snapshot_id,
        )
    });
    let statistics: Vec<_> = statistics.chain(by_partition).collect();
    let looked = each(&statistics, |(_, path, size, _)| async move {
        let lost = || "Engines use it to plan a query, and can do without.".to_string();
        look(io, path, u64::try_from(*size).ok(), lost).await
    })?;
    for ((content, path, _, id), problem) in statistics.iter().zip(looked) {
        if let Some((problem, detail)) = problem {
            found.push(Problem {
                snapshots: vec![*id],
                ..Problem::new(problem, content, path, detail)
            });
        }
    }

    let current = metadata.current_snapshot_id();
    for problem in &mut found {
        problem.current = current.is_some_and(|id| problem.snapshots.contains(&id));
    }
    Ok(found)
}

/// Whether other engines would write `name` for the field of a record.
///
/// Avro allows only ASCII letters, digits and `_`, and Java, whose tables everybody reads,
/// takes the letters of any alphabet. icebergr 0.3.0 wrote names with dots and spaces too.
fn is_field_name(name: &str) -> bool {
    let starts = |c: char| c.is_alphabetic() || c == '_';
    name.starts_with(starts) && name.chars().all(|c| starts(c) || c.is_numeric())
}

/// The names that a manifest's own schema has for the partition fields.
fn partition_names(manifest: &[u8]) -> apache_avro::AvroResult<Vec<String>> {
    fn field<'a>(schema: &'a AvroSchema, name: &str) -> Option<&'a AvroSchema> {
        let AvroSchema::Record(record) = schema else {
            return None;
        };
        record
            .fields
            .iter()
            .find(|f| f.name == name)
            .map(|f| &f.schema)
    }
    let reader = apache_avro::Reader::new(manifest)?;
    let partition = field(reader.writer_schema(), "data_file").and_then(|f| field(f, "partition"));
    Ok(match partition {
        Some(AvroSchema::Record(record)) => record.fields.iter().map(|f| f.name.clone()).collect(),
        _ => Vec::new(),
    })
}

/// Whether the bounds of a file can be too narrow.
///
/// iceberg-rust 0.11 took them from the footer's statistics and passed over a row group whose
/// own were cut, which Parquet does with text of more than 64 bytes. So a file with long text
/// in one row group and only short text in another has the bounds of the short text, and a
/// filter skips the file though it holds the row. A manifest says where the row groups start,
/// so only a file that has several of them has to be opened.
fn has_doubtful_bounds(file: &DataFile) -> bool {
    file.split_offsets().is_some_and(|groups| groups.len() > 1)
        && file.key_metadata().is_none()
        && file.file_format() == iceberg::spec::DataFileFormat::Parquet
        && file
            .upper_bounds()
            .values()
            .any(|d| can_be_cut(d.data_type()))
}

fn can_be_cut(ty: &PrimitiveType) -> bool {
    matches!(
        ty,
        PrimitiveType::String | PrimitiveType::Binary | PrimitiveType::Fixed(_)
    )
}

/// The footer of a Parquet file.
pub async fn footer(
    io: &FileIO,
    path: &str,
    size: u64,
) -> iceberg::Result<Result<ParquetMetaData, ParquetError>> {
    let reader = io.new_input(path)?.reader().await?;
    let mut want = 64 << 10;
    loop {
        let tail = reader.read(size.saturating_sub(want)..size).await?;
        let mut parser = ParquetMetaDataReader::new();
        match parser.try_parse_sized(&tail, size) {
            Ok(()) => return Ok(parser.finish()),
            Err(ParquetError::NeedMoreData(needed)) if needed as u64 > want => want = needed as u64,
            Err(e) => return Ok(Err(e)),
        }
    }
}

/// The least that the largest value can be, if `max` is what Parquet made of it: cut, and
/// with its last character raised by one.
fn at_least<'a>(max: &'a [u8], ty: &PrimitiveType) -> &'a [u8] {
    if matches!(ty, PrimitiveType::String)
        && let Ok(text) = std::str::from_utf8(max)
    {
        let last = text.char_indices().next_back().map_or(0, |(at, _)| at);
        return &max[..last];
    }
    // Raising a byte of 255 makes it 0 and raises the one before it.
    let raised = max.iter().rposition(|b| *b != 0).unwrap_or(0);
    &max[..raised]
}

/// The columns whose bounds, as the table has them, leave out a value that the file holds.
async fn wrong_bounds(
    io: &FileIO,
    file: &DataFile,
) -> iceberg::Result<Option<(&'static str, String)>> {
    let footer = match footer(io, file.file_path(), file.file_size_in_bytes()).await? {
        Ok(footer) => footer,
        Err(e) => return Ok(Some(("unreadable", scrub(e)))),
    };
    let mut wrong: Vec<String> = Vec::new();
    for group in footer.row_groups() {
        for column in group.columns() {
            let descriptor = column.column_descr();
            let info = descriptor.self_type().get_basic_info();
            let Some(statistics) = column.statistics() else {
                continue;
            };
            // Without an id, nothing says which column of the table it is. The order that the
            // deprecated statistics are in is undefined for text.
            if !info.has_id() || statistics.is_min_max_deprecated() {
                continue;
            }
            let ends = (
                file.lower_bounds().get(&info.id()),
                file.upper_bounds().get(&info.id()),
            );
            let (Some(lower), Some(upper)) = ends else {
                continue;
            };
            let ty = upper.data_type();
            if !can_be_cut(ty) {
                continue;
            }
            let (lower, upper) = (lower.to_bytes()?, upper.to_bytes()?);
            // The smallest value starts with `min`, where that was cut.
            let below = statistics.min_bytes_opt().is_some_and(|min| {
                lower.as_slice() > min && (statistics.min_is_exact() || !lower.starts_with(min))
            });
            let above = statistics.max_bytes_opt().is_some_and(|max| {
                let max = if statistics.max_is_exact() {
                    max
                } else {
                    at_least(max, ty)
                };
                upper.as_slice() < max
            });
            let name = descriptor.path().string();
            if (below || above) && !wrong.contains(&name) {
                wrong.push(name);
            }
        }
    }
    if wrong.is_empty() {
        return Ok(None);
    }
    let columns: Vec<String> = wrong.iter().map(|name| format!("{name:?}")).collect();
    Ok(Some((
        "wrong bounds",
        format!(
            "It has values of {} outside the bounds that the table has for them, so a filter can \
             miss its rows.",
            columns.join(", ")
        ),
    )))
}

/// The newest metadata in a directory that reads, and where it is.
type Newest = Option<(String, TableMetadata)>;

/// What is wrong in the metadata directory of a table whose catalog is that directory.
fn examine_directory(dir: &Path, io: &FileIO) -> RResult<(Vec<Problem>, Newest)> {
    let unread = |e| ctx(&format!("could not list {}", with_slashes(dir)), e);
    let mut versions: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    let mut found = Vec::new();
    let path = |name: &str| with_slashes(&dir.join(name));
    for entry in std::fs::read_dir(dir).map_err(unread)? {
        let entry = entry.map_err(unread)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(version) = metadata_version(&name) {
            versions.entry(version).or_default().push(name);
        } else if name.starts_with(".icebergr-") && name.ends_with(".tmp") {
            let written = entry.metadata().and_then(|m| m.modified());
            let age = written.ok().and_then(|at| at.elapsed().ok());
            if age.is_some_and(|age| age > ABANDONED) {
                let detail = "A commit that never ended left it here. It can be deleted.";
                found.push(Problem::new(
                    "left behind",
                    "temporary",
                    &path(&name),
                    detail,
                ));
            }
        }
    }
    for names in versions.values_mut() {
        names.sort();
    }
    let others = |names: &[String], name: &str| {
        let others = names.iter().filter(|n| *n != name).cloned();
        others.collect::<Vec<_>>().join(", ")
    };

    // From the newest back to one that reads, which is what the table was before.
    let mut newest: Newest = None;
    let mut broken = Vec::new();
    for (version, names) in versions.iter().rev() {
        if let [name] = names.as_slice() {
            let location = path(name);
            match block_on(TableMetadata::read_from(io, &location)) {
                Ok(metadata) => {
                    newest = Some((location, metadata));
                    break;
                }
                Err(crate::runtime::Failed::Iceberg(e)) => {
                    let detail = scrub(describe(&e));
                    broken.push(Problem::new("unreadable", "metadata", &location, detail));
                }
                Err(stopped) => return Err(ctx("could not read the table's metadata", stopped)),
            }
        } else {
            for name in names {
                let detail = format!(
                    "{} is version {version} too: two writers made one each and did not see the \
                     other's, so each lacks what the other changed. The table does not open until \
                     one of them is moved away.",
                    others(names, name)
                );
                broken.push(Problem::new("forked", "metadata", &path(name), detail));
            }
        }
    }
    for problem in &mut broken {
        problem.current = true;
    }

    // Forks that the table went on from.
    let mut forked = Vec::new();
    if let Some((location, metadata)) = &newest {
        let base = |path: &str| path.rsplit(['/', '\\']).next().unwrap_or(path).to_string();
        let log = metadata
            .metadata_log()
            .iter()
            .map(|entry| base(&entry.metadata_file));
        let history: HashSet<String> = log.chain([base(location)]).collect();
        let own = metadata_version(&base(location)).unwrap_or(0);
        for (version, names) in versions.range(..own).filter(|(_, names)| names.len() > 1) {
            let Some(kept) = names.iter().find(|name| history.contains(*name)) else {
                // Too long ago for the table to remember which of them it went on from.
                continue;
            };
            for name in names.iter().filter(|name| *name != kept) {
                let detail = format!(
                    "{kept} is version {version} too, and the table went on from that one: what \
                     this file changed is not in the table."
                );
                forked.push(Problem::new("forked", "metadata", &path(name), detail));
            }
        }
    }

    // Other engines go by the version that this file names.
    let hint = path("version-hint.text");
    if let Ok(text) = std::fs::read_to_string(&hint)
        && let Some((newest, _)) = versions.last_key_value()
        && text.trim() != newest.to_string()
    {
        let detail = format!(
            "It names version {:?}, and the newest is {newest}. DuckDB is an engine that goes by \
             this file.",
            text.trim()
        );
        found.push(Problem::new("outdated", "version hint", &hint, detail));
    }

    broken.append(&mut forked);
    broken.append(&mut found);
    Ok((broken, newest))
}

fn report(problems: Vec<Problem>) -> List {
    let column = |of: fn(&Problem) -> String| problems.iter().map(of).collect::<Vec<_>>();
    let snapshots = problems.iter().map(|p| {
        let ids: Vec<String> = p.snapshots.iter().map(i64::to_string).collect();
        ids.into_robj()
    });
    list!(
        problem = column(|p| p.problem.to_string()),
        content = column(|p| p.content.clone()),
        file = column(|p| p.file.clone()),
        detail = column(|p| p.detail.replace('\0', "")),
        current = problems.iter().map(|p| p.current).collect::<Vec<bool>>(),
        snapshots = List::from_values(snapshots)
    )
}

/// What is wrong with an open table.
#[extendr]
fn rs_check_table(tbl: ExternalPtr<RTable>) -> RResult<List> {
    let mut found = Vec::new();
    if tbl.local
        && let Some(location) = tbl.table.metadata_location()
        && backend_for(location).is_ok_and(|backend| backend == Backend::Local)
        && let Some(dir) = crate::storage::local_path(location).parent()
    {
        found = examine_directory(dir, tbl.table.file_io())?.0;
    }
    found.extend(examine(&tbl.table)?);
    Ok(report(found))
}

/// What is wrong with a table of a directory catalog, whether it opens or not.
#[extendr]
fn rs_check_named(cat: ExternalPtr<RCatalog>, namespace: Vec<String>, name: &str) -> RResult<List> {
    let catalog = cat
        .directory
        .as_ref()
        .ok_or_else(|| RError::new("internal error: not a directory catalog"))?;
    let namespace = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    let ident = TableIdent::new(namespace, name.to_string());
    let dir = catalog
        .existing_metadata_dir(&ident)
        .map_err(|e| ctx("could not check the table", e))?;
    let (mut found, newest) = examine_directory(&dir, catalog.file_io())?;
    if let Some((location, metadata)) = newest {
        let table = catalog.build_table(&ident, metadata, location);
        found.extend(examine(
            &table.map_err(|e| ctx("could not check the table", e))?,
        )?);
    }
    Ok(report(found))
}

extendr_module! {
    mod check;
    fn rs_check_table;
    fn rs_check_named;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_maximum_is_taken_for_no_more_than_it_says() {
        let text = PrimitiveType::String;
        // "ab\u{e8}" was cut from something that starts with "ab\u{e7}".
        assert_eq!(at_least("ab\u{e8}".as_bytes(), &text), b"ab");
        assert_eq!(at_least("b".as_bytes(), &text), b"");
        assert_eq!(at_least(b"", &text), b"");
        let bytes = PrimitiveType::Binary;
        assert_eq!(at_least(&[1, 2, 3], &bytes), &[1, 2]);
        // From [1, 255, 255, ..].
        assert_eq!(at_least(&[2, 0, 0], &bytes), &[] as &[u8]);
        assert_eq!(at_least(&[], &bytes), &[] as &[u8]);
    }

    #[test]
    fn names_that_other_engines_write() {
        for name in ["a", "_1", "Petal_Width", "Petal_x2EWidth"] {
            assert!(is_field_name(name), "{name}");
        }
        for name in ["", "9col", "Petal.Width", "a b"] {
            assert!(!is_field_name(name), "{name}");
        }
    }
}
