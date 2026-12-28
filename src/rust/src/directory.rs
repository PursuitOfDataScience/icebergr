//! A catalog that is nothing but a directory tree.
//!
//! iceberg-rust has no Hadoop or filesystem catalog, and its `memory` catalog
//! keeps the table registry in process memory, so a local table had to be found
//! and re-registered by hand in every session, and two processes appending to
//! it each wrote their own "next" metadata file and silently lost one append.
//! This catalog keeps no registry at all: the warehouse directory *is* the
//! catalog.
//!
//! The layout is the one Spark's `HadoopCatalog` writes, so the same tables
//! open there and in DuckDB's `iceberg_scan()`:
//!
//! ```text
//! <warehouse>/<ns1>/<ns2>/<table>/metadata/v<N>.metadata.json
//! <warehouse>/<ns1>/<ns2>/<table>/metadata/version-hint.text   (N)
//! <warehouse>/<ns1>/<ns2>/<table>/data/...
//! ```
//!
//! A namespace is a directory, and a table is a directory with a `metadata`
//! child that holds a metadata file. `<N>-<uuid>.metadata.json` files, which the
//! `memory` and REST catalogs write, are read too, so a table the `memory`
//! catalog created opens here without being registered.
//!
//! **The commit is an exclusive create.** The new metadata is written in full to
//! a temporary file beside its destination and then hard-linked to
//! `v<N+1>.metadata.json`, which fails if that name already exists. Of two
//! writers racing to version N+1, exactly one wins; the other gets a retryable
//! conflict, and iceberg-rust's transaction reloads the table and re-applies its
//! changes on top of the winner's. `link()` is atomic on local disks, NFS and
//! GPFS, and fails rather than replaces on Windows too. Before it, the new
//! metadata and manifests are read back, so that what is published can be opened.
//! `version-hint.text` is moved forward after each commit for other engines'
//! benefit and never trusted here: the current version is always the highest one
//! on disk.
//!
//! Local filesystems only. Object storage needs conditional writes to do the
//! same safely, which is a different design.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CommitErrorKind, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime,
    TableCommit, TableCreation, TableIdent, UpdateTableResult,
};

/// The file that names the current version, for engines that read it.
const VERSION_HINT: &str = "version-hint.text";

/// What losing a race for a version is reported as: the commit was not applied,
/// and iceberg-rust may reload the table and try again.
const CONFLICT: ErrorKind = ErrorKind::Commit(CommitErrorKind::Conflict);

/// A directory-tree catalog over a local warehouse.
#[derive(Debug)]
pub struct DirectoryCatalog {
    /// Slash-separated and without a trailing slash, as it is recorded in each
    /// table's metadata.
    warehouse: String,
    file_io: FileIO,
    runtime: Runtime,
}

fn io_err(what: &str, path: &Path, e: std::io::Error) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!("{what} {}: {e}", with_slashes(path)),
    )
}

/// Whether a name can be a namespace level or a table name here.
///
/// Every level becomes a directory, so a separator, `.` or `..` would address
/// somewhere other than the table it names.
fn check_level(level: &str) -> Result<()> {
    let bad = level.is_empty()
        || level == "."
        || level == ".."
        || level.contains(['/', '\\'])
        || level.starts_with('.');
    if bad {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "{level:?} cannot name a namespace or table in a directory catalog: each \
                 level is a directory, so it must be non-empty, must not start with \
                 \".\", and must not contain a slash."
            ),
        ));
    }
    // Windows would make the directory without them, and so give a table another name.
    if cfg!(windows) && level.ends_with(['.', ' ']) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "{level:?} cannot name a namespace or table in a directory catalog on Windows, \
                 where no directory's name ends in a dot or a space."
            ),
        ));
    }
    if level.len() > MAX_NAME {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "a name of {} bytes is too long for a namespace or table in a directory catalog: \
                 each is a directory, whose name can have {MAX_NAME}",
                level.len()
            ),
        ));
    }
    Ok(())
}

/// The most bytes a file system lets a name have.
const MAX_NAME: usize = 255;

/// The version a metadata file name carries, if it is one.
///
/// Spark's Hadoop layout writes `v<N>.metadata.json`; the memory and REST
/// catalogs write `<N>-<uuid>.metadata.json`. Either may be gzipped, which Iceberg
/// spells `.gz.metadata.json`.
pub fn metadata_version(file_name: &str) -> Option<i64> {
    let stem = file_name.strip_suffix(".metadata.json")?;
    let stem = stem.strip_suffix(".gz").unwrap_or(stem);
    if let Some(n) = stem.strip_prefix('v') {
        return n.parse::<i64>().ok().filter(|v| *v >= 0);
    }
    let (n, id) = stem.split_once('-')?;
    if uuid::Uuid::parse_str(id).is_err() {
        return None;
    }
    n.parse::<i64>().ok().filter(|v| *v >= 0)
}

/// The highest-versioned metadata file in `dir`, as `(version, path)`.
///
/// `Ok(None)` when the directory holds none. Two files carrying the same highest
/// version are a fork, which is what two `memory` catalogs in different
/// processes produce when they both append, and picking either one silently
/// discards the other's commit, so that is refused, naming both.
pub fn current_metadata(dir: &Path) -> Result<Option<(i64, PathBuf)>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_err("could not list", dir, e)),
    };
    let mut best: Option<(i64, Vec<PathBuf>)> = None;
    for entry in entries {
        let entry = entry.map_err(|e| io_err("could not list", dir, e))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(version) = metadata_version(name) else {
            continue;
        };
        match &mut best {
            Some((v, paths)) if *v == version => paths.push(entry.path()),
            Some((v, _)) if *v > version => {}
            _ => best = Some((version, vec![entry.path()])),
        }
    }
    match best {
        None => Ok(None),
        Some((version, mut paths)) if paths.len() == 1 => Ok(Some((version, paths.remove(0)))),
        Some((version, mut paths)) => {
            paths.sort();
            let names: Vec<String> = paths
                .iter()
                .map(|p| {
                    p.file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "the table in {} has {} different metadata files for version {version}: \
                     {}.\nThat is a fork: two writers each committed version {version} \
                     without seeing the other, so each file is missing the other's \
                     changes. Decide which one to keep, move the other out of the \
                     metadata directory, and re-run the lost write.",
                    with_slashes(dir),
                    names.len(),
                    names.join(", ")
                ),
            ))
        }
    }
}

/// Create `path` holding `bytes`, failing if it already exists.
///
/// The bytes are written in full and synced under a temporary name first, so a
/// reader can never see a partial file under the real one, and the real name is
/// then claimed with a hard link, which refuses an existing target atomically.
/// A filesystem without hard links falls back to an exclusive create of the
/// real name, which is still exclusive but briefly visible while it is written.
fn create_exclusive(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = dir.join(format!(".icebergr-{}.tmp", uuid::Uuid::new_v4()));
    write_new(&tmp, bytes)?;
    let linked = match fs::hard_link(&tmp, path) {
        // The answer to a link can be lost on NFS, whose client then asks again
        // and hears that the name exists. It does, and it is this file.
        Err(_) if same_file(&tmp, path) => Ok(()),
        linked => linked,
    };
    let _ = fs::remove_file(&tmp);
    match linked {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => write_new(path, bytes),
        linked => linked,
    }
}

/// Write and sync the new file `path`, and leave nothing there if that fails. Half
/// a metadata file, on a full disk, would be a table that nothing can open.
fn write_new(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    let done = f.write_all(bytes).and_then(|()| f.sync_all());
    if done.is_err() {
        drop(f);
        let _ = fs::remove_file(path);
    }
    done
}

/// Whether two names are of one file.
fn same_file(a: &Path, b: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let id = |path| fs::metadata(path).map(|m| (m.dev(), m.ino())).ok();
        id(a).is_some() && id(a) == id(b)
    }
    #[cfg(not(unix))]
    {
        // No NFS client in question, and std offers no stable way to ask.
        let _ = (a, b);
        false
    }
}

/// Replace `path` with `bytes`, atomically where the platform allows.
fn replace_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = dir.join(format!(".icebergr-{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&tmp, bytes)?;
    let renamed = fs::rename(&tmp, path);
    if renamed.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    renamed
}

/// Name `version` in the hint that other engines read, unless a later one is there.
///
/// Best effort, and never read back here. Two writers can finish in one order and
/// get here in the other, so whoever is last looks once more.
fn note_version(dir: &Path, version: i64) {
    let hint = dir.join(VERSION_HINT);
    let noted = fs::read_to_string(&hint).ok();
    let noted = noted.and_then(|text| text.trim().parse::<i64>().ok());
    if noted.is_some_and(|noted| noted >= version) {
        return;
    }
    let _ = replace_file(&hint, version.to_string().as_bytes());
    if let Ok(Some((newest, _))) = current_metadata(dir)
        && newest > version
    {
        let _ = replace_file(&hint, newest.to_string().as_bytes());
    }
}

/// How old a metadata file has to be before a commit deletes it.
///
/// Whoever listed the directory a moment ago is about to open the newest version, or to make the
/// next one, and an NFS client can answer from a listing that is a minute old. If the version
/// after that one were gone already, the exclusive create would not stop them, and their commit
/// would be made to a table that has moved on.
const GRACE: Duration = Duration::from_secs(10 * 60);

/// Delete the metadata files from before the ones in the log of `metadata`, which has just been
/// committed, if the table asks for that with `write.metadata.delete-after-commit.enabled`.
///
/// iceberg-rust's `delete_removed_metadata_files()`, for the other catalogs, deletes the file
/// that this commit took off the log. That one may be too young here, so this looks for all that
/// are older. Best effort: the commit has been made.
fn delete_old_versions(dir: &Path, metadata: &TableMetadata) {
    let wanted = metadata
        .table_properties()
        .metadata_delete_after_commit_enabled();
    if !wanted.unwrap_or(false) {
        return;
    }
    let version = |path: &Path| metadata_version(path.file_name()?.to_str()?);
    let log = metadata.metadata_log().iter();
    let Some(oldest) = log
        .filter_map(|entry| version(Path::new(&entry.metadata_file)))
        .min()
    else {
        return;
    };
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        let written = entry.metadata().and_then(|m| m.modified());
        let age = written.ok().and_then(|at| at.elapsed().ok());
        if version(&path).is_some_and(|version| version < oldest) && age > Some(GRACE) {
            let _ = fs::remove_file(&path);
            // Spark's checksum of it.
            let name = entry.file_name().to_string_lossy().into_owned();
            let _ = fs::remove_file(dir.join(format!(".{name}.crc")));
        }
    }
}

fn to_json(metadata: &TableMetadata) -> Result<Vec<u8>> {
    serde_json::to_vec(metadata).map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            format!("could not serialise metadata: {e}"),
        )
    })
}

/// Serialise metadata as the table's `write.metadata.compression-codec` asks.
fn encode_metadata(metadata: &TableMetadata) -> Result<(Vec<u8>, bool)> {
    let json = to_json(metadata)?;
    let gzip = matches!(
        metadata.table_properties().metadata_compression_codec()?,
        iceberg::compression::CompressionCodec::Gzip(_)
    );
    if gzip {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(&json)
            .and_then(|_| encoder.finish())
            .map(|bytes| (bytes, true))
            .map_err(|e| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("could not gzip metadata: {e}"),
                )
            })
    } else {
        Ok((json, false))
    }
}

impl DirectoryCatalog {
    pub fn new(warehouse: &str, file_io: FileIO, runtime: Runtime) -> Result<Self> {
        let warehouse = warehouse
            .strip_prefix("file://")
            .unwrap_or(warehouse)
            .trim_end_matches('/')
            .to_string();
        if warehouse.contains("://") {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "a directory catalog needs a local warehouse directory, not {warehouse:?}. \
                     Its commits rely on an atomic exclusive create, which object storage \
                     does not offer in the same form."
                ),
            ));
        }
        if !Path::new(&warehouse).is_dir() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("the warehouse directory {warehouse:?} does not exist"),
            ));
        }
        Ok(Self {
            warehouse,
            file_io,
            runtime,
        })
    }

    fn namespace_dir(&self, ns: &NamespaceIdent) -> Result<PathBuf> {
        let mut path = PathBuf::from(&self.warehouse);
        for level in ns.iter() {
            check_level(level)?;
            path.push(level);
        }
        Ok(path)
    }

    /// The table's directory, as a slash-separated location string.
    fn table_location(&self, ident: &TableIdent) -> Result<String> {
        for level in ident.namespace().iter() {
            check_level(level)?;
        }
        check_level(ident.name())?;
        let mut parts = vec![self.warehouse.clone()];
        parts.extend(ident.namespace().iter().cloned());
        parts.push(ident.name().to_string());
        Ok(parts.join("/"))
    }

    fn metadata_dir(&self, ident: &TableIdent) -> Result<PathBuf> {
        Ok(PathBuf::from(self.table_location(ident)?).join("metadata"))
    }

    /// Whether `dir` is a table: it has a metadata directory holding at least one
    /// metadata file.
    fn is_table_dir(dir: &Path) -> bool {
        let meta = dir.join("metadata");
        let Ok(entries) = fs::read_dir(&meta) else {
            return false;
        };
        entries.flatten().any(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| metadata_version(n).is_some())
        })
    }

    /// Whether `entry` of a table's directory is all there is of a table before its first
    /// metadata file: a metadata directory with nothing in it but files under a temporary
    /// name. Its writer is at it now, or was stopped then.
    fn is_table_begun(entry: &fs::DirEntry) -> bool {
        entry.file_name() == "metadata"
            && fs::read_dir(entry.path()).is_ok_and(|mut entries| {
                entries.all(|e| e.is_ok_and(|e| e.file_name().to_string_lossy().starts_with('.')))
            })
    }

    /// Subdirectories of `dir` that are not hidden, sorted by name.
    fn child_dirs(dir: &Path) -> Result<Vec<(String, PathBuf)>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(dir).map_err(|e| io_err("could not list", dir, e))? {
            let entry = entry.map_err(|e| io_err("could not list", dir, e))?;
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            if entry.path().is_dir() {
                out.push((name, entry.path()));
            }
        }
        out.sort();
        Ok(out)
    }

    fn require_namespace(&self, ns: &NamespaceIdent) -> Result<PathBuf> {
        let dir = self.namespace_dir(ns)?;
        if !dir.is_dir() || Self::is_table_dir(&dir) {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("no namespace {} in {}", ns.join("."), self.warehouse),
            ));
        }
        Ok(dir)
    }

    fn table_not_found(&self, ident: &TableIdent) -> Error {
        Error::new(
            ErrorKind::TableNotFound,
            format!(
                "no table {}.{} in {}",
                ident.namespace().join("."),
                ident.name(),
                self.warehouse
            ),
        )
    }

    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// The files that are in the directory of a table, or of what was one.
    pub fn files_of(&self, ident: &TableIdent) -> Result<Vec<PathBuf>> {
        let mut files = files_below(Path::new(&self.table_location(ident)?));
        files.sort();
        Ok(files)
    }

    /// The metadata directory of a table that is there, whether or not it opens.
    pub fn existing_metadata_dir(&self, ident: &TableIdent) -> Result<PathBuf> {
        if !Self::is_table_dir(Path::new(&self.table_location(ident)?)) {
            return Err(self.table_not_found(ident));
        }
        self.metadata_dir(ident)
    }

    pub fn build_table(
        &self,
        ident: &TableIdent,
        metadata: TableMetadata,
        location: String,
    ) -> Result<Table> {
        Table::builder()
            .identifier(ident.clone())
            .metadata(metadata)
            .metadata_location(location)
            .file_io(self.file_io.clone())
            .runtime(self.runtime.clone())
            .build()
    }

    /// The table's current version and its metadata file location.
    fn current(&self, ident: &TableIdent) -> Result<(i64, String)> {
        let dir = self.metadata_dir(ident)?;
        match current_metadata(&dir)? {
            Some((version, path)) => Ok((version, with_slashes(&path))),
            None => Err(self.table_not_found(ident)),
        }
    }

    /// Write `metadata` as version `version` of the table, or report a conflict
    /// if another writer claimed that version first.
    fn write_version(
        &self,
        ident: &TableIdent,
        version: i64,
        metadata: &TableMetadata,
    ) -> Result<String> {
        let dir = self.metadata_dir(ident)?;
        fs::create_dir_all(&dir).map_err(|e| io_err("could not create", &dir, e))?;
        let (bytes, gzip) = encode_metadata(metadata)?;
        let name = if gzip {
            format!("v{version}.gz.metadata.json")
        } else {
            format!("v{version}.metadata.json")
        };
        let path = dir.join(&name);
        // A memory or REST catalog's file of the same version is a claim on it
        // too, even under a different name.
        if let Some((existing, _)) = current_metadata(&dir)?
            && existing >= version
        {
            return Err(Error::new(
                CONFLICT,
                format!("another writer committed version {existing} of this table first"),
            )
            .with_retryable(true));
        }
        match create_exclusive(&path, &bytes) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(Error::new(
                    CONFLICT,
                    format!("another writer committed version {version} of this table first"),
                )
                .with_retryable(true));
            }
            Err(e) => return Err(io_err("could not write", &path, e)),
        }
        note_version(&dir, version);
        delete_old_versions(&dir, metadata);
        Ok(with_slashes(&path))
    }

    /// Read `metadata`, and the manifests that its new snapshots added, the way the
    /// next reader will. `known` are the snapshots that were there before.
    ///
    /// A table is its newest metadata file, so publishing one that does not read
    /// takes the table away from everybody, and undoing it is manual work. No bug
    /// here or in iceberg-rust gets past this with a table in hand.
    async fn check_readable(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
        known: &HashSet<i64>,
    ) -> Result<()> {
        let refuse = |e: &(dyn std::error::Error + 'static)| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "the change was not made, because the table could not be read after it: {}",
                    crate::errors::describe(e)
                ),
            )
        };
        let json = to_json(metadata)?;
        serde_json::from_slice::<TableMetadata>(&json).map_err(|e| refuse(&e))?;
        let location = self.table_location(ident)?;
        let table = self.build_table(ident, metadata.clone(), location)?;
        for snapshot in metadata.snapshots() {
            if known.contains(&snapshot.snapshot_id()) {
                continue;
            }
            let manifests = table.manifest_list_reader(snapshot).load().await;
            for manifest in manifests.map_err(|e| refuse(&e))?.entries() {
                if manifest.added_snapshot_id == snapshot.snapshot_id() {
                    let read = table.manifest_reader().read(manifest).await;
                    read.map_err(|e| refuse(&e))?;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Catalog for DirectoryCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        let (dir, prefix) = match parent {
            Some(ns) => (self.require_namespace(ns)?, ns.clone().inner()),
            None => (PathBuf::from(&self.warehouse), Vec::new()),
        };
        let mut out = Vec::new();
        for (name, path) in Self::child_dirs(&dir)? {
            if Self::is_table_dir(&path) {
                continue;
            }
            let mut levels = prefix.clone();
            levels.push(name);
            out.push(NamespaceIdent::from_vec(levels)?);
        }
        Ok(out)
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        if !properties.is_empty() {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "a directory catalog stores no namespace properties: a namespace is just \
                 a directory",
            ));
        }
        let dir = self.namespace_dir(namespace)?;
        let already = || {
            Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("namespace {} already exists", namespace.join(".")),
            )
        };
        if dir.exists() {
            return Err(already());
        }
        if let Some(parent) = namespace.parent() {
            self.require_namespace(&parent)?;
        }
        fs::create_dir(&dir).map_err(|e| match e.kind() {
            // Another process has made it since.
            std::io::ErrorKind::AlreadyExists => already(),
            _ => io_err("could not create", &dir, e),
        })?;
        self.get_namespace(namespace).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let dir = self.require_namespace(namespace)?;
        let location = with_slashes(&dir);
        Ok(Namespace::with_properties(
            namespace.clone(),
            HashMap::from([("location".to_string(), location)]),
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        let dir = self.namespace_dir(namespace)?;
        Ok(dir.is_dir() && !Self::is_table_dir(&dir))
    }

    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "a directory catalog stores no namespace properties: a namespace is just a \
             directory",
        ))
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        let dir = self.require_namespace(namespace)?;
        let children: Vec<String> = fs::read_dir(&dir)
            .map_err(|e| io_err("could not list", &dir, e))?
            .flatten()
            .filter_map(|e| e.file_name().to_str().map(str::to_string))
            .collect();
        if !children.is_empty() {
            let mut children = children;
            children.sort();
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!(
                    "namespace {} is not empty; it holds: {}",
                    namespace.join("."),
                    children.join(", ")
                ),
            ));
        }
        fs::remove_dir(&dir).map_err(|e| io_err("could not remove", &dir, e))
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let dir = self.require_namespace(namespace)?;
        let mut out = Vec::new();
        for (name, path) in Self::child_dirs(&dir)? {
            if Self::is_table_dir(&path) {
                out.push(TableIdent::new(namespace.clone(), name));
            }
        }
        Ok(out)
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.require_namespace(namespace)?;
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        let location = self.table_location(&ident)?;
        if let Some(asked) = &creation.location {
            let asked = asked.trim_end_matches('/');
            if crate::storage::local_path(asked) != Path::new(&location) {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!(
                        "a directory catalog keeps each table at the path its name gives, \
                         {location:?}, so it cannot be created at {asked:?}. Leave \
                         `location` unset."
                    ),
                ));
            }
        }
        let table_dir = Path::new(&location);
        let already = || {
            Error::new(
                ErrorKind::TableAlreadyExists,
                format!(
                    "table {}.{} already exists",
                    namespace.join("."),
                    ident.name()
                ),
            )
        };
        let inside = match fs::read_dir(table_dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            entries => entries
                .and_then(|mut entries| {
                    entries
                        .find(|entry| !entry.as_ref().is_ok_and(Self::is_table_begun))
                        .transpose()
                })
                .map_err(|e| io_err("could not list", table_dir, e))?,
        };
        // Asked after that, for another process may be making this table too, and what the
        // directory holds is that table's then.
        if Self::is_table_dir(table_dir) {
            return Err(already());
        }
        if let Some(entry) = inside {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!(
                    "its directory {location:?} is there already and holds {:?}. Move or delete \
                     what is in it, or give the table another name",
                    entry.file_name()
                ),
            ));
        }
        let creation = TableCreation {
            location: Some(location),
            ..creation
        };
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let metadata_location =
            self.write_version(&ident, 1, &metadata)
                .map_err(|e| match e.kind() {
                    CONFLICT => already(),
                    _ => e,
                })?;
        self.build_table(&ident, metadata, metadata_location)
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let (_, location) = self.current(table)?;
        let metadata = TableMetadata::read_from(&self.file_io, &location).await?;
        self.build_table(table, metadata, location)
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        // Make sure it is a table before saying anything about it.
        self.current(table)?;
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "a directory catalog has no registry to remove a table from: the table is \
             its directory. Use purge = TRUE to delete its data and metadata.",
        ))
    }

    /// Everything of Iceberg's in the table's directory goes, not only the files that the
    /// current metadata names, which is what `drop_table_data()` deletes. An expired snapshot
    /// or a commit that failed leaves files that nothing names, and a table cannot be created
    /// where there are any.
    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        let loaded = self.load_table(table).await?;
        iceberg::drop_table_data(&loaded).await?;
        let table_dir = PathBuf::from(self.table_location(table)?);
        remove_files(&table_dir.join("metadata"), &METADATA_FILES);
        if loaded.metadata().table_properties().gc_enabled()? {
            remove_files(&table_dir.join("data"), &DATA_FILES);
        }
        remove_empty_dirs(&table_dir);
        Ok(())
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        let dir = PathBuf::from(self.table_location(table)?);
        Ok(Self::is_table_dir(&dir))
    }

    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "a table in a directory catalog cannot be renamed: its metadata and \
             manifests record its files by absolute path, so moving the directory \
             would leave every one of them pointing at the old location",
        ))
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        _metadata_location: String,
    ) -> Result<Table> {
        if self.table_exists(table).await? {
            return self.load_table(table).await;
        }
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "a directory catalog needs no registration: every table under the warehouse \
             is found by its path. Open it with icebergr_table() instead.",
        ))
    }

    async fn unregister_table(&self, _table: &TableIdent) -> Result<Table> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "a directory catalog has no registry to remove a table from: the table is \
             its directory",
        ))
    }

    async fn update_table(&self, mut commit: TableCommit) -> Result<UpdateTableResult> {
        let ident = commit.identifier().clone();
        let (version, location) = self.current(&ident)?;
        let current = TableMetadata::read_from(&self.file_io, &location).await?;

        for requirement in commit.take_requirements() {
            requirement.check(Some(&current))?;
        }
        let known = current.snapshots().map(|s| s.snapshot_id()).collect();
        let mut builder = current.into_builder(Some(location));
        for update in commit.take_updates() {
            builder = update.apply(builder)?;
        }
        let metadata = builder.build()?.metadata;
        self.check_readable(&ident, &metadata, &known).await?;

        let new_location = self.write_version(&ident, version + 1, &metadata)?;
        Ok(UpdateTableResult::builder()
            .metadata_location(new_location)
            .metadata(metadata)
            .build())
    }
}

/// How the names end of the files that Iceberg writes: metadata, manifests and their lists,
/// statistics, and what icebergr had not finished.
const METADATA_FILES: [&str; 9] = [
    ".metadata.json",
    ".metadata.json.gz",
    VERSION_HINT,
    ".avro",
    ".stats",
    ".puffin",
    ".parquet",
    ".orc",
    ".tmp",
];
/// Data, and the deletes and deletion vectors of it.
const DATA_FILES: [&str; 4] = [".parquet", ".orc", ".avro", ".puffin"];

/// A path as Iceberg and R write it, with `/` between its parts on Windows too. Elsewhere a
/// name may have a `\` in it.
pub fn with_slashes(path: &Path) -> String {
    let path = path.to_string_lossy();
    if cfg!(windows) {
        path.replace('\\', "/")
    } else {
        path.into_owned()
    }
}

/// Every file below `dir`, but not of another table that is in there. A link is a file: what it
/// leads to is somewhere else.
fn files_below(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            files.push(path);
        } else if !DirectoryCatalog::is_table_dir(&path) {
            files.extend(files_below(&path));
        }
    }
    files
}

/// Remove the files below `dir` whose names end in one of `endings`, and the checksums that
/// Hadoop keeps of them, as `.<name>.crc`.
fn remove_files(dir: &Path, endings: &[&str]) {
    for file in files_below(dir) {
        let name = file.file_name().unwrap_or_default().to_string_lossy();
        let of = name.strip_suffix(".crc").unwrap_or(&name);
        if endings.iter().any(|ending| of.ends_with(ending)) {
            let _ = fs::remove_file(&file);
        }
    }
}

/// Remove `dir` and any directories below it that are empty, deepest first.
/// Anything that is not an empty directory is left alone.
fn remove_empty_dirs(dir: &Path) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                remove_empty_dirs(&entry.path());
            }
        }
    }
    let _ = fs::remove_dir(dir);
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "3f2504e0-4f89-41d3-9a0c-0305e82c3301";

    #[test]
    fn reads_both_naming_conventions() {
        assert_eq!(metadata_version("v1.metadata.json"), Some(1));
        assert_eq!(metadata_version("v12.gz.metadata.json"), Some(12));
        assert_eq!(
            metadata_version(&format!("00003-{UUID}.metadata.json")),
            Some(3)
        );
        assert_eq!(
            metadata_version(&format!("00003-{UUID}.gz.metadata.json")),
            Some(3)
        );
        assert_eq!(metadata_version("version-hint.text"), None);
        assert_eq!(metadata_version("v.metadata.json"), None);
        assert_eq!(metadata_version("00003-nope.metadata.json"), None);
        assert_eq!(metadata_version("snap-1.avro"), None);
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("icebergr-dir-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_highest_version_wins_whatever_the_name() {
        let dir = scratch("highest");
        fs::write(dir.join("v1.metadata.json"), "{}").unwrap();
        fs::write(dir.join(format!("00002-{UUID}.metadata.json")), "{}").unwrap();
        fs::write(dir.join("v3.metadata.json"), "{}").unwrap();
        fs::write(dir.join(VERSION_HINT), "1").unwrap();
        let (v, path) = current_metadata(&dir).unwrap().unwrap();
        assert_eq!(v, 3);
        assert!(path.ends_with("v3.metadata.json"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_fork_is_refused_naming_both_files() {
        let dir = scratch("fork");
        fs::write(dir.join(format!("00002-{UUID}.metadata.json")), "{}").unwrap();
        fs::write(
            dir.join("00002-9b2c3d4e-0000-4000-8000-000000000000.metadata.json"),
            "{}",
        )
        .unwrap();
        let err = current_metadata(&dir).unwrap_err().to_string();
        assert!(err.contains("fork"), "{err}");
        assert!(err.contains(UUID), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_exclusive_create_refuses_an_existing_file() {
        let dir = scratch("excl");
        let path = dir.join("v2.metadata.json");
        create_exclusive(&path, b"first").unwrap();
        let err = create_exclusive(&path, b"second").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"first");
        // No temporary file is left behind either way.
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_link_is_the_same_file_and_a_copy_is_not() {
        let dir = scratch("same");
        let (a, b, c) = (dir.join("a"), dir.join("b"), dir.join("c"));
        fs::write(&a, "x").unwrap();
        fs::hard_link(&a, &b).unwrap();
        fs::write(&c, "x").unwrap();
        assert_eq!(same_file(&a, &b), cfg!(unix));
        assert!(!same_file(&a, &c));
        assert!(!same_file(&a, &dir.join("absent")));
        assert!(!same_file(&dir.join("absent"), &dir.join("absent")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_hint_only_moves_forward() {
        let dir = scratch("hint");
        let hint = || fs::read_to_string(dir.join(VERSION_HINT)).unwrap();
        note_version(&dir, 3);
        assert_eq!(hint(), "3");
        note_version(&dir, 2);
        assert_eq!(hint(), "3");
        // Another writer committed version 5 and has written its hint already,
        // which this one read just before and now replaces.
        fs::write(dir.join("v5.metadata.json"), "{}").unwrap();
        note_version(&dir, 4);
        assert_eq!(hint(), "5");
        fs::write(dir.join(VERSION_HINT), "not a number").unwrap();
        note_version(&dir, 6);
        assert_eq!(hint(), "6");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn levels_that_would_escape_the_warehouse_are_refused() {
        assert!(check_level("events").is_ok());
        for bad in ["", ".", "..", "a/b", "a\\b", ".hidden"] {
            assert!(check_level(bad).is_err(), "{bad:?}");
        }
    }
}
