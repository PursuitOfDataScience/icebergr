//! Deleting the files of a table that nothing needs any more.
//!
//! A snapshot names a list of manifests, and each of those files with data and deletes. Where
//! a snapshot has been expired, or a commit has failed, or a process has died, they stay behind.
//! Two functions delete them: an expiry those that only the expired snapshots had, and
//! `rs_remove_orphans()` what the table's directory has and no snapshot does.
//!
//! Nothing here can be undone. So a file goes only if every file that says what the table needs
//! was read, and none of them needs it, and a comparison of paths that leaves a doubt is an
//! error. The directory of a table is somebody's: only files that are named as those of
//! Iceberg's writers are looked at.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use extendr_api::prelude::*;
use iceberg::io::FileIO;
use iceberg::spec::{
    Manifest, ManifestEntryRef, ManifestFile, ManifestStatus, Snapshot, TableMetadata,
};
use iceberg::table::Table;

use crate::commit::same_table;
use crate::directory::{metadata_version, with_slashes};
use crate::errors::{Kind, RError, RResult, ctx, describe, scrub};
use crate::runtime::{Failed, Stopped, block_on, each, iceberg_runtime, threads};
use crate::storage::{Backend, backend_for, is_gone, local_path, one_spelling};
use crate::table::RTable;

/// How many lists of manifests, or manifests, are read before what they name is compared and
/// forgotten.
const MANIFESTS: usize = 64;

/// How often to begin again when the table moves on while what it needs is read.
const ATTEMPTS: usize = 10;

/// How many files are deleted before the table is looked at again.
const FILES: usize = 1000;

/// How the names end of the files that a table has. `version-hint.text` is not one of them.
const ENDINGS: [&str; 7] = [
    ".parquet",
    ".orc",
    ".avro",
    ".puffin",
    ".stats",
    ".metadata.json",
    ".metadata.json.gz",
];

/// What tells a file from all others, however its path is written.
#[derive(Default)]
struct Keys {
    /// Local directories, and where they are once every link in the way is followed.
    dirs: HashMap<PathBuf, PathBuf>,
}

impl Keys {
    fn of(&mut self, path: &str) -> String {
        if !is_local(path) {
            return one_spelling(path);
        }
        let path = local_path(path);
        let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
            return with_slashes(&path);
        };
        let real = self
            .dirs
            .entry(dir.to_path_buf())
            .or_insert_with(|| std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf()));
        with_slashes(&real.join(name))
    }
}

fn is_local(path: &str) -> bool {
    backend_for(path).is_ok_and(|backend| backend == Backend::Local)
}

/// `path` without what comes after its last `/`, and that.
fn folder(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(folder, _)| folder)
}

fn last(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, last)| last)
}

/// Which version of its table the metadata file at `path` is.
fn version(path: &str) -> Option<i64> {
    metadata_version(last(path))
}

/// The manifests that the lists of `snapshots` name, by their paths. A list that cannot be read
/// is an error, or goes to `lost` if there is one.
pub fn manifests_of(
    table: &Table,
    snapshots: &[Arc<Snapshot>],
    mut lost: Option<&mut Vec<String>>,
) -> Result<BTreeMap<String, ManifestFile>, Failed> {
    let mut manifests = BTreeMap::new();
    for step in snapshots.chunks(MANIFESTS) {
        let lists = each(step, |snapshot| async move {
            Ok(table.manifest_list_reader(snapshot).load().await)
        })?;
        for (snapshot, list) in step.iter().zip(lists) {
            match (list, &mut lost) {
                (Ok(list), _) => {
                    for manifest in list.entries() {
                        manifests.insert(manifest.manifest_path.clone(), manifest.clone());
                    }
                }
                (Err(_), Some(lost)) => lost.push(snapshot.manifest_list().to_string()),
                (Err(e), None) => return Err(e.into()),
            }
        }
    }
    Ok(manifests)
}

/// Give `each_file` the path and the size of every file with data or deletes that `manifests`
/// list. A manifest that cannot be read is an error, or goes to `lost` if there is one.
fn files_of<'a>(
    table: &Table,
    manifests: impl IntoIterator<Item = &'a ManifestFile>,
    mut lost: Option<&mut Vec<String>>,
    mut each_file: impl FnMut(&str, u64) -> RResult<()>,
) -> RResult<()> {
    let manifests: Vec<&ManifestFile> = manifests.into_iter().collect();
    for step in manifests.chunks(MANIFESTS) {
        let read = each(step, |manifest| async move {
            // The rest of what it says about each file is much more than this.
            let content = table.manifest_reader().read(manifest).await;
            Ok(content.map(|content| named(&content)))
        });
        for (manifest, files) in step.iter().zip(read.map_err(unreadable)?) {
            match (files, &mut lost) {
                (Ok(files), _) => {
                    for (path, size) in files {
                        each_file(&path, size)?;
                    }
                }
                (Err(_), Some(lost)) => lost.push(manifest.manifest_path.clone()),
                (Err(e), None) => return Err(unreadable(e)),
            }
        }
    }
    Ok(())
}

/// The files that a manifest says are part of the table, and how large they are.
fn named(manifest: &Manifest) -> Vec<(String, u64)> {
    // One that was deleted is a record of that, and needs nothing.
    let live = |entry: &&ManifestEntryRef| entry.status() != ManifestStatus::Deleted;
    let entries = manifest.entries().iter().filter(live);
    entries
        .map(|entry| {
            let file = entry.data_file();
            (file.file_path().to_string(), file.file_size_in_bytes())
        })
        .collect()
}

fn unreadable(e: impl Into<Failed>) -> RError {
    let what = "could not find out which files the table needs, so none was deleted";
    ctx(what, e.into())
}

/// Do `look` about the table, which is `now`.
///
/// While `look` reads what the table needs, another writer can expire snapshots and delete
/// their files. The table is another one by then, and `look` is asked again about that one.
fn about_the_latest<T>(
    tbl: &RTable,
    mut now: Table,
    what: &str,
    mut look: impl FnMut(&Table) -> RResult<T>,
) -> RResult<T> {
    for left in (0..ATTEMPTS).rev() {
        let e = match look(&now) {
            Ok(found) => return Ok(found),
            Err(e) => e,
        };
        if left == 0 || matches!(e.kind(), Kind::Interrupted | Kind::TimedOut) {
            return Err(e);
        }
        let newer = same_table(tbl, what)?;
        if newer.metadata_location() == now.metadata_location() {
            return Err(e);
        }
        now = newer;
    }
    unreachable!("the last attempt returns")
}

/// The files with statistics that the table's metadata names, and how large they are.
pub fn statistics(metadata: &TableMetadata) -> impl Iterator<Item = (&str, u64)> {
    let of_tables = metadata.statistics_iter();
    let of_tables = of_tables.map(|s| (s.statistics_path.as_str(), s.file_size_in_bytes));
    let of_partitions = metadata.partition_statistics_iter();
    let of_partitions = of_partitions.map(|s| (s.statistics_path.as_str(), s.file_size_in_bytes));
    of_tables
        .chain(of_partitions)
        .map(|(path, size)| (path, u64::try_from(size).unwrap_or(0)))
}

/// Delete `paths`. Returns for each why it is still there, or `None` if it is not.
fn delete(io: &FileIO, paths: &[String]) -> Result<Vec<Option<String>>, Failed> {
    each(paths, |path| async move { Ok(delete_one(io, path).await) })
}

async fn delete_one(io: &FileIO, path: &str) -> Option<String> {
    if let Err(e) = io.delete(path).await {
        // Another process that cleans up can have been first.
        if !is_gone(io, path).await.unwrap_or(false) {
            return Some(scrub(describe(&e)));
        }
    }
    if is_local(path) {
        // Hadoop keeps a checksum beside each file.
        let path = local_path(path);
        if let Some(name) = path.file_name() {
            let name = format!(".{}.crc", name.to_string_lossy());
            let _ = std::fs::remove_file(path.with_file_name(name));
        }
    }
    None
}

/// What became of the files that only expired snapshots needed.
#[derive(Default)]
pub struct Expired {
    snapshots: usize,
    files: usize,
    bytes: u64,
    /// Those that are still there, and why.
    left: Vec<(String, String)>,
    /// Lists and manifests of the expired snapshots that could not be read. What they name
    /// is left behind.
    lost: Vec<String>,
}

impl Expired {
    pub fn report(self) -> List {
        let (left, why): (Vec<String>, Vec<String>) = self.left.into_iter().unzip();
        list!(
            snapshots = self.snapshots as f64,
            files = self.files as f64,
            bytes = self.bytes as f64,
            left = left,
            why = why,
            lost = self.lost
        )
    }
}

/// Delete the files that only snapshots needed which `before` has and the table of `tbl` now
/// does not.
pub fn delete_expired(before: &Table, tbl: &RTable) -> RResult<Expired> {
    let done = "the snapshots are expired, and their files are still there";
    // As it is now: what another writer has added since needs its files too.
    let now = same_table(tbl, done)?;
    let found = about_the_latest(tbl, now, done, |now| find_expired(before, now, done));
    let (mut out, files) = found?;
    let (paths, sizes): (Vec<String>, Vec<u64>) = files.into_iter().unzip();
    let deleted = delete(before.file_io(), &paths).map_err(|e| {
        let e = match e {
            Failed::Stopped(Stopped::Interrupted) => {
                RError::new("Interrupted while files were deleted. The snapshots are expired.")
                    .with_kind(Kind::Interrupted)
            }
            e => ctx(
                "the snapshots are expired, and not all of their files are deleted",
                e,
            ),
        };
        e.with_line("icebergr_remove_orphans() finds the files that are left.")
    })?;
    for ((path, size), why) in paths.into_iter().zip(sizes).zip(deleted) {
        match why {
            None => {
                out.files += 1;
                out.bytes += size;
            }
            Some(why) => out.left.push((path, why)),
        }
    }
    Ok(out)
}

/// The files that only snapshots needed which `before` has and `now` does not, in the order in
/// which to delete them, and how large they are.
fn find_expired(before: &Table, now: &Table, done: &str) -> RResult<(Expired, Vec<(String, u64)>)> {
    let kept: Vec<Arc<Snapshot>> = now.metadata().snapshots().cloned().collect();
    let gone: Vec<Arc<Snapshot>> = before
        .metadata()
        .snapshots()
        .filter(|s| now.metadata().snapshot_by_id(s.snapshot_id()).is_none())
        .cloned()
        .collect();
    let mut out = Expired {
        snapshots: gone.len(),
        ..Expired::default()
    };
    if gone.is_empty() {
        return Ok((out, Vec::new()));
    }

    let mut keys = Keys::default();
    let mut manifests = manifests_of(before, &gone, Some(&mut out.lost)).map_err(unreadable)?;
    let needed = manifests_of(now, &kept, None).map_err(unreadable)?;
    let kept_manifests: HashSet<String> = needed.keys().map(|path| keys.of(path)).collect();
    manifests.retain(|path, _| !kept_manifests.contains(&keys.of(path)));

    let mut files: HashMap<String, (String, u64)> = HashMap::new();
    let lost = Some(&mut out.lost);
    files_of(before, manifests.values(), lost, |path, size| {
        files.insert(keys.of(path), (path.to_string(), size));
        Ok(())
    })?;
    if !files.is_empty() {
        files_of(now, needed.values(), None, |path, _| {
            files.remove(&keys.of(path));
            Ok(())
        })?;
    }
    let mut files: Vec<(String, u64)> = files.into_values().collect();
    files.sort();

    let kept_lists: HashSet<String> = kept.iter().map(|s| keys.of(s.manifest_list())).collect();
    let mut lists = Vec::new();
    for snapshot in &gone {
        if !kept_lists.contains(&keys.of(snapshot.manifest_list())) {
            lists.push(snapshot.manifest_list().to_string());
        }
    }
    let io = now.file_io();
    // The table does not say how large they are.
    let sizes = each(&lists, |path| async move {
        let found = io.new_input(path)?.metadata().await;
        Ok(found.map_or(0, |found| found.size))
    });
    let sizes = sizes.map_err(|e| ctx(done, e))?;

    let kept_statistics: HashSet<String> = statistics(now.metadata())
        .map(|(path, _)| keys.of(path))
        .collect();
    let statistics = statistics(before.metadata())
        .filter(|(path, _)| !kept_statistics.contains(&keys.of(path)))
        .map(|(path, size)| (path.to_string(), size));

    // The data first. If this ends early, what is left is named by nothing.
    let sized = |m: &ManifestFile| u64::try_from(m.manifest_length).unwrap_or(0);
    files.extend(statistics);
    files.extend(manifests.into_iter().map(|(path, m)| (path, sized(&m))));
    files.extend(lists.into_iter().zip(sizes));
    Ok((out, files))
}

/// A file in the directory of a table.
struct Found {
    path: String,
    size: u64,
    modified_ms: Option<i64>,
    /// Whether it is one to delete if nothing needs it.
    may_go: bool,
    needed: bool,
}

/// The files in the directory of a table, and which of them the table needs.
struct Directory {
    io: FileIO,
    /// The location, as `Keys` has it, with a `/` at its end.
    root: String,
    files: HashMap<String, Found>,
    keys: Keys,
    /// Files elsewhere that are called as one in here, which could be the same one.
    doubles: Vec<(String, String)>,
    /// Files that the table needs, that should be in here and were not listed.
    unseen: Vec<String>,
    /// The snapshots that the table had before the files were listed.
    listed: HashSet<i64>,
    /// The snapshots whose files are all known.
    known: HashSet<i64>,
    /// Metadata files that the table did not name.
    unnamed: Vec<String>,
    /// The metadata file of the table whose files are all known.
    read: Option<String>,
}

impl Directory {
    /// Say that the table needs the file at `path`.
    fn needs(&mut self, path: &str) {
        let key = self.keys.of(path);
        if let Some(found) = self.files.get_mut(&key) {
            found.needed = true;
            return;
        }
        if is_local(path) {
            // The file itself can be a link to one in here.
            if let Ok(real) = std::fs::canonicalize(local_path(path))
                && let Some(found) = self.files.get_mut(&with_slashes(&real))
            {
                found.needed = true;
                return;
            }
        } else if key.starts_with(&self.root) {
            self.unseen.push(path.to_string());
            return;
        }
        // The same directory can have two names that nothing here can tell are one.
        for (at, _) in key.match_indices('/') {
            let double = format!("{}{}", self.root, &key[at + 1..]);
            if self.files.contains_key(&double) {
                self.doubles.push((path.to_string(), double));
                return;
            }
        }
    }

    /// Say so of everything that `snapshots` of `table` need. What cannot be read is an error,
    /// or goes to `lost` if there is one.
    fn needs_snapshots(
        &mut self,
        table: &Table,
        mut snapshots: Vec<Arc<Snapshot>>,
        mut lost: Option<&mut Vec<String>>,
    ) -> RResult<()> {
        snapshots.retain(|s| !self.known.contains(&s.snapshot_id()));
        for snapshot in &snapshots {
            self.needs(snapshot.manifest_list());
        }
        let manifests = manifests_of(table, &snapshots, lost.as_deref_mut());
        let manifests = manifests.map_err(unreadable)?;
        for path in manifests.keys() {
            self.needs(path);
        }
        files_of(table, manifests.values(), lost, |path, _| {
            self.needs(path);
            Ok(())
        })?;
        self.known.extend(snapshots.iter().map(|s| s.snapshot_id()));
        Ok(())
    }

    /// Say so of everything that the table needs which is `now`.
    ///
    /// The files were listed before, and the table can have changed since.
    fn needs_table(&mut self, now: &Table) -> RResult<()> {
        let at = now.metadata_location();
        if at.is_some() && at == self.read.as_deref() {
            return Ok(());
        }
        let snapshots = now.metadata().snapshots().cloned();
        let (listed, new): (Vec<_>, Vec<_>) =
            snapshots.partition(|s| self.listed.contains(&s.snapshot_id()));
        self.needs_snapshots(now, listed, None)?;

        // The rest may have come after the listing.
        let unseen = self.unseen.len();
        self.needs_metadata(now);
        let mut rest = self.needs_snapshots(now, new, None);
        // What a newer version of the table would need too: that can be a commit that failed,
        // or one that this catalog does not know of.
        let current = version(at.unwrap_or_default());
        let newer = self.unnamed.iter().filter(|path| version(path) > current);
        for path in newer.cloned().collect::<Vec<_>>() {
            rest = rest.and_then(|()| self.needs_newer(now, &path));
        }
        self.unseen.truncate(unseen);
        rest?;
        self.read = at.map(str::to_string);
        Ok(())
    }

    /// Say so of everything that `table` would need if the metadata file at `path` were its
    /// current one.
    fn needs_newer(&mut self, table: &Table, path: &str) -> RResult<()> {
        let io = self.io.clone();
        let there = block_on(async {
            match io.new_input(path)?.read().await {
                Ok(_) => Ok(true),
                Err(_) if is_gone(&io, path).await? => Ok(false),
                Err(e) => Err(e),
            }
        });
        if !there.map_err(unreadable)? {
            return Ok(());
        }
        // One that is damaged is no state of any table.
        let Ok(newer) = block_on(TableMetadata::read_from(&io, path)) else {
            return Ok(());
        };
        let newer = at_metadata(table, newer, path).map_err(unreadable)?;
        self.needs_metadata(&newer);
        let snapshots: Vec<_> = newer.metadata().snapshots().cloned().collect();
        let known = self.known.clone();
        let mut lost = Vec::new();
        self.needs_snapshots(&newer, snapshots.clone(), Some(&mut lost))?;
        if lost.is_empty() {
            return Ok(());
        }
        // A commit that failed has cleaned up behind it, and what is gone names nothing any
        // more. Only a table that has these snapshots after all has to have it.
        self.known = known;
        let gone = each(&lost, |path| is_gone(&io, path)).map_err(unreadable)?;
        if gone.contains(&false) {
            self.needs_snapshots(&newer, snapshots, None)?;
        }
        Ok(())
    }

    /// Refuse a directory whose files have other names in the table than in the listing.
    fn check(&mut self) -> RResult<()> {
        let io = self.io.clone();
        // What the listing did not show, and is there all the same, is called something else
        // there.
        let unseen = std::mem::take(&mut self.unseen);
        let there = each(&unseen, |path| io.exists(path)).map_err(unreadable)?;
        if let Some((path, _)) = unseen.iter().zip(there).find(|(_, there)| *there) {
            return Err(refuse(
                format!("the storage has the file {path} and does not list it"),
                "Without a complete list nobody can tell which files are needed.",
            ));
        }
        for (elsewhere, here) in &self.doubles {
            let Some(found) = self.files.get(here) else {
                continue;
            };
            if !found.needed && found.may_go {
                return Err(refuse(
                    format!(
                        "the table needs {elsewhere}, and {} could be the same file",
                        found.path
                    ),
                    "The table's directory may have been copied or moved, or have two names. Its \
                     metadata has to name the files where they are.",
                ));
            }
        }
        Ok(())
    }

    /// Refuse a directory that has metadata of another table.
    fn check_unnamed(&mut self, table: &Table) -> RResult<()> {
        let unnamed = self.files.iter();
        let unnamed = unnamed.filter(|(key, file)| !file.needed && is_metadata(last(key)));
        let mut unnamed: Vec<(String, u64)> = unnamed
            .map(|(_, file)| (file.path.clone(), file.size))
            .collect();
        unnamed.sort();
        let id = table.metadata().uuid().to_string();
        let ids = each(&unnamed, |(path, size)| table_id(&self.io, path, *size));
        let ids = ids.map_err(unreadable)?;
        let mut others = unnamed.iter().zip(ids);
        let other = others.find(|(_, other)| other.as_ref().is_some_and(|other| *other != id));
        if let Some(((path, _), _)) = other {
            return Err(refuse(
                format!("another table has its files in the directory of this one: {path}"),
                "They would look as if nobody needed them. If that table was dropped, move or \
                 delete its metadata files, and look again.",
            ));
        }
        self.unnamed = unnamed.into_iter().map(|(path, _)| path).collect();
        Ok(())
    }

    /// Say so of the files that the metadata itself names.
    fn needs_metadata(&mut self, table: &Table) {
        for (path, _) in statistics(table.metadata()) {
            self.needs(path);
        }
        for log in table.metadata().metadata_log() {
            self.needs(&log.metadata_file);
        }
        if let Some(current) = table.metadata_location() {
            self.needs(current);
        }
    }
}

/// Why nothing in the directory of a table can be deleted.
fn refuse(why: String, advice: &str) -> RError {
    let what = "nobody can tell which files in the table's directory it needs";
    RError::new(format!("{what}: {why}")).with_line(advice)
}

/// Whether a file at `rest`, its path below the table's location, is one of a table, and not
/// one that is hidden or somebody else's.
fn is_of_a_table(rest: &str, partition_names: &[String]) -> bool {
    let hidden = |part: &str| {
        part.starts_with(['_', '.']) && !partition_names.iter().any(|name| part.starts_with(name))
    };
    let name = last(rest);
    // What icebergr was writing when its process died.
    if name.starts_with(".icebergr-") && name.ends_with(".tmp") {
        return !folder(rest).split('/').any(hidden);
    }
    ENDINGS.iter().any(|ending| name.ends_with(ending)) && !rest.split('/').any(hidden)
}

/// Whether a file of this name has the metadata of a table.
fn is_metadata(name: &str) -> bool {
    let name = name.strip_suffix(".gz").unwrap_or(name);
    name.ends_with(".metadata.json") && !name.starts_with('.')
}

/// Whether the storage has another name for this file, and would take one for the other: opendal
/// drops the empty parts of a path.
fn is_ambiguous(path: &str) -> bool {
    !is_local(path)
        && path
            .split_once("://")
            .is_some_and(|(_, rest)| rest.contains("//"))
}

/// The table's own id in the first bytes of a metadata file, if it is there.
fn id_in(start: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(start);
    let (_, rest) = text.split_once("\"table-uuid\"")?;
    let rest = rest.trim_start().strip_prefix(':')?.trim_start();
    let id = rest.strip_prefix('"')?.split_once('"')?.0;
    Some(id.to_ascii_lowercase())
}

/// The id of the table that the metadata file at `path` is of, or `None` if it does not say.
async fn table_id(io: &FileIO, path: &str, size: u64) -> iceberg::Result<Option<String>> {
    const START: u64 = 4096;
    let start = async {
        let reader = io.new_input(path)?.reader().await?;
        reader.read(0..size.min(START)).await
    };
    let start = match start.await {
        Ok(start) => start,
        Err(_) if is_gone(io, path).await? => return Ok(None),
        Err(e) => return Err(e),
    };
    if let Some(id) = id_in(&start) {
        return Ok(Some(id));
    }
    // It is compressed, or has its fields in an unusual order, or is no whole file.
    let metadata = TableMetadata::read_from(io, path).await.ok();
    let id = metadata.map(|metadata| metadata.uuid());
    Ok(id.filter(|id| !id.is_nil()).map(|id| id.to_string()))
}

/// When a local file came to be where it is: a file that was moved or copied there keeps the
/// time at which it was written.
fn came_ms(path: &Path) -> Option<i64> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(metadata.ctime() * 1000 + metadata.ctime_nsec() / 1_000_000)
    }
    #[cfg(not(unix))]
    {
        let came = metadata.created().ok()?;
        let came = came.duration_since(std::time::UNIX_EPOCH).ok()?;
        i64::try_from(came.as_millis()).ok()
    }
}

/// List the directory of the table, and refuse one that is not the table's alone.
fn look_at(table: &Table) -> RResult<Directory> {
    let metadata = table.metadata();
    let what = "could not list the table's files";
    let gc = metadata.table_properties().gc_enabled();
    if !gc.map_err(|e| ctx(what, e))? {
        return Err(RError::new(
            "The table has gc.enabled = false, which says that none of its files may be deleted",
        )
        .with_line("Other tables may need them."));
    }
    let location = metadata.location().trim_end_matches('/');
    let mut keys = Keys::default();
    // The key of a file in the location is this and the file's path from there.
    let root = keys.of(&format!("{location}/x"));
    let root = root[..root.len() - 1].to_string();
    let current = table.metadata_location().unwrap_or_default();
    let of_metadata = |keys: &mut Keys, file: &str| folder(&keys.of(file)).to_string();
    let mut own = HashSet::from([of_metadata(&mut keys, &format!("{location}/metadata/x"))]);
    if let Some(path) = metadata.properties().get("write.metadata.path") {
        own.insert(of_metadata(
            &mut keys,
            &format!("{}/x", path.trim_end_matches('/')),
        ));
    }
    let of_current = of_metadata(&mut keys, current);
    if !own.contains(&of_current) && !format!("{of_current}/").starts_with(&root) {
        return Err(refuse(
            format!(
                "the table's metadata is in {}, and the table says that it is in {location}",
                folder(current)
            ),
            "One of the two is a copy of the other, and may not know of all its files.",
        ));
    }
    own.insert(of_current);
    for log in metadata.metadata_log() {
        own.insert(of_metadata(&mut keys, &log.metadata_file));
    }

    // On another thread, so that the user can interrupt while a large directory is read.
    let io = table.file_io().clone();
    let from = location.to_string();
    let (on, _) = threads().map_err(|e| ctx(what, e))?;
    let listed = on.spawn(async move { io.list_prefix(&from).await });
    let listed = block_on(async {
        listed.await.map_err(|e| {
            iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                format!("internal error: {e}"),
            )
        })?
    });
    let listed = listed.map_err(|e| ctx(what, e))?;

    let names = metadata.partition_specs_iter();
    let names: HashSet<String> = names
        .flat_map(|spec| spec.fields().iter().map(|field| format!("{}=", field.name)))
        .collect();
    let names: Vec<String> = names.into_iter().collect();
    let mut files = HashMap::with_capacity(listed.len());
    for file in listed {
        let key = keys.of(&file.path);
        let Some(rest) = key.strip_prefix(&root) else {
            return Err(refuse(
                format!("{} is listed as a file in {location}", file.path),
                "The storage has another way to write the table's location.",
            ));
        };
        if is_metadata(last(rest)) && !own.contains(folder(&key)) {
            return Err(refuse(
                format!(
                    "another table is in the directory of this one: {}",
                    file.path
                ),
                "Its files would look as if nobody needed them.",
            ));
        }
        // A newer version of the table than this one is could be its next state.
        let newer = version(rest) > version(current);
        files.insert(
            key.clone(),
            Found {
                may_go: is_of_a_table(rest, &names) && !newer && !is_ambiguous(&file.path),
                path: file.path,
                size: file.size,
                modified_ms: file.last_modified_ms,
                needed: false,
            },
        );
    }
    let mut directory = Directory {
        io: table.file_io().clone(),
        root,
        files,
        keys,
        doubles: Vec::new(),
        unseen: Vec::new(),
        listed: metadata.snapshots().map(|s| s.snapshot_id()).collect(),
        known: HashSet::new(),
        unnamed: Vec::new(),
        read: None,
    };
    directory.needs_metadata(table);
    directory.check_unnamed(table)?;
    Ok(directory)
}

/// Find the files in the table's directory that no snapshot needs, and delete them if `delete`
/// says so.
///
/// `older_than_ms` is for those that a writer has not committed yet.
#[extendr]
fn rs_remove_orphans(
    tbl: ExternalPtr<RTable>,
    older_than_ms: f64,
    delete_them: bool,
) -> RResult<List> {
    let what = "could not look for files that nothing needs";
    let table = same_table(&tbl, what)?;
    let mut directory = look_at(&table)?;
    about_the_latest(&tbl, table, what, |now| directory.needs_table(now))?;
    directory.check()?;

    let older = older_than_ms as i64;
    let is_old = |file: &Found| {
        file.modified_ms.is_some_and(|at| at < older)
            && (!is_local(&file.path)
                || came_ms(&local_path(&file.path)).is_some_and(|at| at < older))
    };
    let mut young = (0, 0);
    let mut orphans: Vec<(String, u64, i64)> = Vec::new();
    for file in directory.files.values() {
        if file.needed || !file.may_go {
            continue;
        }
        if is_old(file) {
            orphans.push((file.path.clone(), file.size, file.modified_ms.unwrap_or(0)));
        } else {
            young = (young.0 + 1, young.1 + file.size);
        }
    }
    orphans.sort();

    let mut gone = vec![false; orphans.len()];
    let mut why: Vec<Option<String>> = vec![None; orphans.len()];
    for (step, start) in orphans.chunks(FILES).zip((0..).step_by(FILES)) {
        if !delete_them {
            break;
        }
        // Whatever was committed since needs its files, old as they may be.
        let what = "could not go on deleting files that nothing needs";
        let now = same_table(&tbl, what)?;
        about_the_latest(&tbl, now, what, |now| directory.needs_table(now))?;
        directory.check()?;
        let mut at = Vec::with_capacity(step.len());
        let mut paths = Vec::with_capacity(step.len());
        for (i, (path, _, _)) in step.iter().enumerate() {
            let key = directory.keys.of(path);
            if directory.files.get(&key).is_some_and(|file| !file.needed) {
                at.push(start + i);
                paths.push(path.clone());
            }
        }
        let deleted = delete(&directory.io, &paths);
        let deleted = deleted.map_err(|e| ctx("could not delete all of the files", e))?;
        for (i, problem) in at.into_iter().zip(deleted) {
            gone[i] = problem.is_none();
            why[i] = problem;
        }
    }

    let (mut paths, mut sizes, mut times) = (Vec::new(), Vec::new(), Vec::new());
    let (mut deleted, mut problems) = (Vec::new(), Vec::new());
    for ((path, size, at), (gone, why)) in orphans.into_iter().zip(gone.into_iter().zip(why)) {
        // One that was committed in the meantime is no orphan any more.
        if delete_them && !gone && why.is_none() {
            continue;
        }
        paths.push(path);
        sizes.push(size as f64);
        times.push(at as f64);
        deleted.push(gone);
        problems.push(why.unwrap_or_default());
    }
    Ok(list!(
        file_path = paths,
        file_size_in_bytes = sizes,
        last_modified_ms = times,
        deleted = deleted,
        why = problems,
        young = young.0 as f64,
        young_bytes = young.1 as f64
    ))
}

/// `table` as another of its metadata files says that it is.
fn at_metadata(table: &Table, metadata: TableMetadata, path: &str) -> iceberg::Result<Table> {
    Table::builder()
        .identifier(table.identifier().clone())
        .file_io(table.file_io().clone())
        .runtime(
            iceberg_runtime()
                .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string()))?,
        )
        .metadata(metadata)
        .metadata_location(path.to_string())
        .build()
}

extendr_module! {
    mod files;
    fn rs_remove_orphans;
}

#[cfg(test)]
mod tests {
    use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};

    use super::*;

    #[test]
    fn only_files_that_are_named_as_a_table_s_are_looked_at() {
        let names = ["_region=".to_string()];
        for (rest, is) in [
            ("data/a.parquet", true),
            ("data/region=x/00000-0-u-00001.parquet", true),
            ("data/_region=x/a.parquet", true),
            ("metadata/snap-1-0-u.avro", true),
            ("metadata/v1.metadata.json", true),
            ("metadata/00001-u.gz.metadata.json", true),
            ("metadata/v1.metadata.json.gz", true),
            ("metadata/.icebergr-u.tmp", true),
            ("metadata/version-hint.text", false),
            ("metadata/.v1.metadata.json.crc", false),
            ("data/_temporary/0/a.parquet", false),
            ("data/.hive-staging/a.parquet", false),
            ("data/_other=x/a.parquet", false),
            ("README.md", false),
            ("notes.csv", false),
            (".hidden/.icebergr-u.tmp", false),
        ] {
            assert_eq!(is_of_a_table(rest, &names), is, "{rest}");
        }
    }

    #[test]
    fn metadata_is_known_by_its_name() {
        for name in ["v1.metadata.json", "u.metadata.json", "v1.metadata.json.gz"] {
            assert!(is_metadata(name), "{name}");
        }
        for name in [
            ".v1.metadata.json.crc",
            "a.json",
            "a.parquet",
            ".x.metadata.json",
        ] {
            assert!(!is_metadata(name), "{name}");
        }
        // A file whose name comes first is the newer one only if it has a version.
        assert!(version("/t/metadata/v2.metadata.json") > version("/t/metadata/v1.metadata.json"));
        assert!(version("/t/metadata/v2.metadata.json") > version("/t/metadata/x.metadata.json"));
        assert!(version("/t/data/a.parquet") <= version("/t/metadata/v1.metadata.json"));
        assert!(is_ambiguous("s3://b/t//a.parquet"));
        assert!(!is_ambiguous("s3://b/t/a.parquet"));
        assert!(!is_ambiguous("/t//a.parquet"));
    }

    #[test]
    fn a_metadata_file_says_early_which_table_it_is_of() {
        let id = "3F2504E0-4f89-41d3-9a0c-0305e82c3301";
        let text = format!(r#"{{"format-version" : 2, "table-uuid" : "{id}", "location""#);
        assert_eq!(id_in(text.as_bytes()), Some(id.to_ascii_lowercase()));
        assert_eq!(id_in(br#"{"format-version":1,"location":"/w/t""#), None);
        assert_eq!(id_in(br#"{"table-uuid":"3f25"#), None);
        assert_eq!(id_in(&[0x1f, 0x8b, 0xff]), None);
    }

    #[test]
    fn a_file_that_another_process_deletes_at_the_same_time_is_gone() {
        let dir = std::env::temp_dir().join(format!("icebergr-twice-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory)).build();
        let path = |name: &str| with_slashes(&dir.join(name));
        let paths: Vec<String> = (0..400).map(|i| path(&format!("{i}.avro"))).collect();
        let start = std::sync::Barrier::new(2);
        let clean = |paths: &[String]| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                let mut left = Vec::new();
                for path in paths {
                    left.extend(delete_one(&io, path).await);
                }
                left
            })
        };
        for _ in 0..10 {
            for path in &paths {
                std::fs::write(path, "").unwrap();
            }
            let both = || {
                start.wait();
                clean(&paths)
            };
            let (one, other) = std::thread::scope(|threads| {
                let other = threads.spawn(both);
                (both(), other.join().unwrap())
            });
            assert_eq!((one, other), (vec![], vec![]));
        }
        // What cannot be deleted is still there.
        std::fs::create_dir(dir.join("d")).unwrap();
        assert_eq!(clean(&[path("d")]).len(), 1);
        std::fs::remove_dir(dir.join("d")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_local_file_is_known_by_every_path_to_it() {
        let dir = std::env::temp_dir().join(format!("icebergr-keys-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("t")).unwrap();
        let _ = std::os::unix::fs::symlink(dir.join("t"), dir.join("link"));
        let of = |path: &str| Keys::default().of(&format!("{}/{path}", dir.display()));
        assert_eq!(of("t/a.parquet"), of("link/a.parquet"));
        assert_eq!(of("t/a.parquet"), of("t/../t/a.parquet"));
        assert_ne!(of("t/a.parquet"), of("t/b.parquet"));
        // A directory that is not there is what it is called.
        assert_eq!(Keys::default().of("file:/no/such/a"), "/no/such/a");
        std::fs::remove_file(dir.join("link")).unwrap();
        std::fs::remove_dir(dir.join("t")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
