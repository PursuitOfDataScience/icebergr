//! Storage that follows each file's location.
//!
//! iceberg-rust builds one `Storage` per table from a `StorageFactory`, and a
//! factory is told the catalog's properties but never a location. So a factory
//! has to be chosen before anything is known about where a table lives, and a
//! REST catalog whose warehouse is a *name* (Polaris, Lakekeeper, Unity, S3
//! Tables) gave icebergr nothing to choose by. It chose nothing, and since
//! iceberg-catalog-rest requires a factory for every table it loads, opening any
//! table failed with "StorageFactory must be provided", even one on a local
//! path that needed no object storage at all.
//!
//! `FollowLocationStorage` answers the question per file instead: each path is
//! routed by its scheme to the backend that can serve it, built on first use. A
//! scheme whose backend is not compiled in fails at the first file that needs
//! it, with a message naming the location and the build that has it, rather
//! than when the catalog is opened.
//!
//! Every request to object storage goes through here, so this is also where large
//! files are cut into pieces that a slow connection can carry, and where a server's
//! choice of an address is checked before the user's credential goes there.

use std::borrow::Cow;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{
    FileIO, FileMetadata, FileRead, FileWrite, InputFile, ListEntry, LocalFsStorage, OutputFile,
    Storage, StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

use crate::directory::with_slashes;

/// How many files are deleted at the same time.
const DELETES: usize = 32;

/// The storage backends a location can need.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Backend {
    Local,
    S3,
    Gcs,
    Azure,
}

impl Backend {
    /// What a user would call this backend, for messages.
    fn label(self) -> &'static str {
        match self {
            Backend::Local => "the local filesystem",
            Backend::S3 => "S3 object storage",
            Backend::Gcs => "Google Cloud Storage",
            Backend::Azure => "Azure Data Lake Storage",
        }
    }

    /// The Cargo feature that compiles this backend in.
    fn feature(self) -> &'static str {
        match self {
            Backend::Local => "",
            Backend::S3 => "s3",
            Backend::Gcs => "gcs",
            Backend::Azure => "azure",
        }
    }
}

/// The scheme of `path`, lowercased, or `None` for a bare path.
///
/// A Windows drive letter (`C:/wh`) is a path, not a one-letter scheme.
fn scheme_of(path: &str) -> Option<String> {
    let (scheme, _) = path.split_once("://")?;
    let valid = scheme.len() > 1
        && scheme.as_bytes()[0].is_ascii_alphabetic()
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
    valid.then(|| scheme.to_ascii_lowercase())
}

/// Which backend serves `path`, or an error naming the scheme nobody serves.
pub fn backend_for(path: &str) -> Result<Backend> {
    match scheme_of(path).as_deref() {
        // `file:/path` has no `//`, so it arrives here as a bare path, which is
        // what LocalFsStorage reads it as too.
        None | Some("file") => Ok(Backend::Local),
        Some("s3" | "s3a" | "s3n") => Ok(Backend::S3),
        Some("gs" | "gcs") => Ok(Backend::Gcs),
        Some("abfs" | "abfss" | "wasb" | "wasbs") => Ok(Backend::Azure),
        Some(other) => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "icebergr cannot read or write {path:?}: no storage backend handles \
                 the {other:?} scheme. Supported schemes are file, s3, s3a, gs, \
                 abfss and wasbs."
            ),
        )),
    }
}

/// Where a location on the local filesystem is, as `LocalFsStorage` reads it.
pub fn local_path(location: &str) -> PathBuf {
    let path = location
        .strip_prefix("file://")
        .or_else(|| location.strip_prefix("file:"));
    let path = match path {
        Some(path) if !path.starts_with('/') => format!("/{path}"),
        path => path.unwrap_or(location).to_string(),
    };
    match path.as_bytes() {
        // file:///C:/dir
        [b'/', drive, b':', ..] if cfg!(windows) && drive.is_ascii_alphabetic() => {
            PathBuf::from(&path[1..])
        }
        _ => PathBuf::from(path),
    }
}

/// The one spelling that stands for every way to write a location. It is for comparing, and
/// not for opening the file.
///
/// Hadoop's programs write `s3a://` where others have `s3://`, and Azure answers at two names
/// for each account. A repeated `/` is dropped, as opendal does when it asks for the file.
pub fn one_spelling(path: &str) -> String {
    let Some((_, rest)) = path.split_once("://") else {
        return with_slashes(&local_path(path));
    };
    let parts = rest.split('/').filter(|part| !part.is_empty());
    let rest = parts.collect::<Vec<_>>().join("/");
    match backend_for(path) {
        Ok(Backend::Local) => with_slashes(&local_path(path)),
        Ok(Backend::S3) => format!("s3://{rest}"),
        Ok(Backend::Gcs) => format!("gs://{rest}"),
        Ok(Backend::Azure) => {
            let (host, key) = rest.split_once('/').unwrap_or((&rest, ""));
            format!("abfss://{}/{key}", host.replacen(".blob.", ".dfs.", 1))
        }
        Err(_) => path.to_string(),
    }
}

/// Whether there is no file at `path`.
///
/// A file that is out of reach is an error. `LocalFsStorage` says of one in a directory that
/// may not be entered that it does not exist.
pub async fn is_gone(io: &FileIO, path: &str) -> Result<bool> {
    if backend_for(path)? != Backend::Local {
        return Ok(!io.exists(path).await?);
    }
    match std::fs::metadata(local_path(path)) {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(Error::new(ErrorKind::Unexpected, format!("{path}: {e}"))),
    }
}

/// `path` with the scheme that uses TLS.
///
/// The storage backend takes `abfs` and `wasb` to mean plain http, which would carry
/// the account's credential in the clear. Java reaches all four over https, so tables
/// it wrote can have either scheme.
fn over_tls(path: &str) -> Cow<'_, str> {
    match scheme_of(path) {
        Some(scheme) if scheme == "abfs" || scheme == "wasb" => {
            Cow::Owned(format!("{scheme}s{}", &path[scheme.len()..]))
        }
        _ => Cow::Borrowed(path),
    }
}

/// The error for a location whose backend this build does not have.
fn not_compiled(backend: Backend, path: &str) -> Error {
    let feature = backend.feature();
    Error::new(
        ErrorKind::FeatureUnsupported,
        format!(
            "{path:?} is in {}, which this build of icebergr cannot reach: it was \
             compiled without the optional \"{feature}\" feature.\n\
             The r-universe binaries include it: install.packages(\"icebergr\", \
             repos = c(\"https://pursuitofdatascience.r-universe.dev\", \
             \"https://cloud.r-project.org\")). Or build from source with \
             ICEBERGR_CARGO_FEATURES={feature}.",
            backend.label()
        ),
    )
}

#[cfg(feature = "s3")]
fn build_s3(config: &StorageConfig) -> Result<Arc<dyn Storage>> {
    iceberg_storage_opendal::OpenDalStorageFactory::S3 {
        customized_credential_load: None,
    }
    .build(config)
}

#[cfg(feature = "gcs")]
fn build_gcs(config: &StorageConfig) -> Result<Arc<dyn Storage>> {
    iceberg_storage_opendal::OpenDalStorageFactory::Gcs.build(config)
}

#[cfg(feature = "azure")]
fn build_azure(config: &StorageConfig) -> Result<Arc<dyn Storage>> {
    iceberg_storage_opendal::OpenDalStorageFactory::Azdls.build(config)
}

/// How much of a file is sent in one request.
///
/// A row group used to be one request, and a request has a time limit, so an append
/// of 32 MB failed on a connection that sends 2 MB per second. In pieces of this size
/// each has the limit to itself. S3 takes at most 10,000 of them, and none but the
/// last smaller than 5 MiB.
const PIECE: usize = 8 << 20;

/// The time limit for one request, in milliseconds. The default is 10 seconds, in
/// which a piece needs a connection that sends 800 kB per second.
const REQUEST_TIMEOUT_MS: &str = "30000";

/// `props` with icebergr's choices where the user made none.
fn with_defaults(mut props: HashMap<String, String>) -> HashMap<String, String> {
    for (key, value) in [
        // S3's writer collects its own pieces, of 32 MiB unless told otherwise.
        ("s3.multipart.part-size-bytes", PIECE.to_string()),
        ("opendal.io-timeout-ms", REQUEST_TIMEOUT_MS.to_string()),
    ] {
        props.entry(key.to_string()).or_insert(value);
    }
    props
}

/// A writer that hands on at most `PIECE` bytes at a time.
struct InPieces(Box<dyn FileWrite>);

#[async_trait]
impl FileWrite for InPieces {
    async fn write(&mut self, mut bs: Bytes) -> Result<()> {
        while bs.len() > PIECE {
            self.0.write(bs.split_to(PIECE)).await?;
        }
        self.0.write(bs).await
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        self.0.close().await
    }
}

/// Build the storage for `backend`, or explain why this build cannot.
///
/// `path` is only for the message.
// Under some feature combinations `config` is used by no arm.
#[allow(unused_variables)]
fn build_backend(backend: Backend, config: &StorageConfig, path: &str) -> Result<Arc<dyn Storage>> {
    #[cfg(feature = "opendal-storage")]
    if backend != Backend::Local {
        // The backends below share one HTTP transport, which has to be there first.
        crate::http::check().map_err(|e| {
            Error::new(
                ErrorKind::Unexpected,
                "could not set up the HTTP client for object storage",
            )
            .with_source(e)
        })?;
    }
    match backend {
        Backend::Local => Ok(Arc::new(LocalFsStorage::new())),
        #[cfg(feature = "s3")]
        Backend::S3 => build_s3(config),
        #[cfg(feature = "gcs")]
        Backend::Gcs => build_gcs(config),
        #[cfg(feature = "azure")]
        Backend::Azure => build_azure(config),
        #[allow(unreachable_patterns)]
        other => Err(not_compiled(other, path)),
    }
}

/// Whether this build can reach `backend` at all.
pub fn compiled_in(backend: Backend) -> bool {
    match backend {
        Backend::Local => true,
        Backend::S3 => cfg!(feature = "s3"),
        Backend::Gcs => cfg!(feature = "gcs"),
        Backend::Azure => cfg!(feature = "azure"),
    }
}

/// A `Storage` that routes every path to the backend its scheme names.
///
/// Each backend is built once, on the first path that needs it, from the
/// properties the table's `FileIO` was configured with. A failed build is
/// remembered as its message, so a missing feature is reported on every call
/// that needs it rather than only on the first.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FollowLocationStorage {
    props: HashMap<String, String>,
    /// The backend for every path, whatever its scheme.
    only: Option<Backend>,
    #[serde(skip)]
    local: OnceLock<std::result::Result<Arc<dyn Storage>, String>>,
    #[serde(skip)]
    s3: OnceLock<std::result::Result<Arc<dyn Storage>, String>>,
    #[serde(skip)]
    gcs: OnceLock<std::result::Result<Arc<dyn Storage>, String>>,
    #[serde(skip)]
    azure: OnceLock<std::result::Result<Arc<dyn Storage>, String>>,
}

impl FollowLocationStorage {
    pub fn new(props: HashMap<String, String>, only: Option<Backend>) -> Self {
        Self {
            props: with_defaults(props),
            only,
            ..Default::default()
        }
    }

    fn slot(&self, backend: Backend) -> &OnceLock<std::result::Result<Arc<dyn Storage>, String>> {
        match backend {
            Backend::Local => &self.local,
            Backend::S3 => &self.s3,
            Backend::Gcs => &self.gcs,
            Backend::Azure => &self.azure,
        }
    }

    fn backend(&self, path: &str) -> Result<Backend> {
        self.only.map_or_else(|| backend_for(path), Ok)
    }

    /// The storage that serves `path`, and what to call the path there.
    fn route<'a>(&self, path: &'a str) -> Result<(Arc<dyn Storage>, Cow<'a, str>)> {
        let backend = self.backend(path)?;
        let config = || StorageConfig::from_props(self.props.clone());
        let built = self
            .slot(backend)
            .get_or_init(|| build_backend(backend, &config(), path).map_err(|e| e.to_string()));
        let storage = match built {
            Ok(storage) => storage.clone(),
            // Rebuilt for this path, so the message names the file actually
            // being asked for rather than the first one that failed.
            Err(_) => build_backend(backend, &config(), path)?,
        };
        Ok((storage, over_tls(path)))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for FollowLocationStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (storage, path) = self.route(path)?;
        storage.exists(&path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (storage, path) = self.route(path)?;
        storage.metadata(&path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (storage, path) = self.route(path)?;
        storage.read(&path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (storage, path) = self.route(path)?;
        storage.reader(&path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        if bs.len() > PIECE && self.backend(path)? != Backend::Local {
            let mut writer = self.writer(path).await?;
            writer.write(bs).await?;
            writer.close().await?;
            return Ok(());
        }
        let (storage, path) = self.route(path)?;
        storage.write(&path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let backend = self.backend(path)?;
        let (storage, path) = self.route(path)?;
        let writer = storage.writer(&path).await?;
        Ok(match backend {
            Backend::Local => writer,
            _ => Box::new(InPieces(writer)),
        })
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (storage, path) = self.route(path)?;
        storage.delete(&path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (storage, path) = self.route(path)?;
        storage.delete_prefix(&path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        // Each through the backend that it needs: a purge hands over every file that a table
        // has, and those can be in different places.
        paths
            .map(Ok)
            .try_for_each_concurrent(DELETES, |path| async move { self.delete(&path).await })
            .await
    }

    async fn list_prefix(&self, path: &str) -> Result<Vec<ListEntry>> {
        let (storage, routed) = self.route(path)?;
        let mut files = storage.list_prefix(&routed).await?;
        if let Cow::Owned(routed) = &routed {
            // Each starts as the caller has it.
            for file in &mut files {
                if let Some(rest) = file.path.strip_prefix(routed.as_str()) {
                    file.path = format!("{path}{rest}");
                }
            }
        }
        Ok(files)
    }

    // The files a backend makes write and read past the methods above. So these are
    // made here, once the backend is known to be there.

    fn new_input(&self, path: &str) -> Result<InputFile> {
        match self.route(path)? {
            (storage, Cow::Borrowed(path)) => storage.new_input(path),
            _ => Ok(InputFile::new(Arc::new(self.clone()), path.to_string())),
        }
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.route(path)?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// The factory for `FollowLocationStorage`: what `storage = "auto"` means, and
/// `storage = "s3"` with `only`.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct FollowLocationFactory {
    only: Option<Backend>,
    /// The user's own credentials for object storage, unless they may travel
    /// unencrypted.
    #[serde(skip)]
    guarded: Vec<(String, String)>,
}

impl FollowLocationFactory {
    pub fn new(only: Option<Backend>, guarded: Vec<(String, String)>) -> Self {
        Self { only, guarded }
    }
}

impl std::fmt::Debug for FollowLocationFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FollowLocationFactory")
            .field("only", &self.only)
            .finish_non_exhaustive()
    }
}

#[typetag::serde]
impl StorageFactory for FollowLocationFactory {
    /// `config` has the user's properties and those that the catalog's server answered
    /// with, for the catalog and for the table.
    ///
    /// A server may choose the address of the storage. With credentials of its own
    /// that is its business. The user's do not go anywhere in the clear.
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        for (key, value) in &self.guarded {
            // `s3.`, `gcs.` or `adls.`
            let service = &key[..key.find('.').map_or(0, |dot| dot + 1)];
            if config.get(key) != Some(value) {
                continue;
            }
            for (name, address) in config.props() {
                if name.starts_with(service)
                    && let Some(origin) = crate::http::cleartext_origin(address)
                {
                    return Err(Error::new(
                        ErrorKind::PreconditionFailed,
                        format!(
                            "the catalog keeps this table at {origin} ({name}), where {key} \
                             would travel over an unencrypted connection. Ask whoever runs the \
                             catalog for an https:// address, or allow it with \
                             ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true"
                        ),
                    ));
                }
            }
        }
        Ok(Arc::new(FollowLocationStorage::new(
            config.props().clone(),
            self.only,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemes_are_routed_case_insensitively() {
        assert_eq!(backend_for("/data/wh/t").unwrap(), Backend::Local);
        assert_eq!(backend_for("file:///data/wh/t").unwrap(), Backend::Local);
        assert_eq!(backend_for("FILE:///data/wh/t").unwrap(), Backend::Local);
        assert_eq!(backend_for("C:/data/wh/t").unwrap(), Backend::Local);
        assert_eq!(backend_for("s3://bucket/t").unwrap(), Backend::S3);
        assert_eq!(backend_for("S3A://bucket/t").unwrap(), Backend::S3);
        assert_eq!(backend_for("gs://bucket/t").unwrap(), Backend::Gcs);
        assert_eq!(
            backend_for("abfss://c@acct.dfs.core.windows.net/t").unwrap(),
            Backend::Azure
        );
        let err = backend_for("hdfs://nn/t").unwrap_err().to_string();
        assert!(err.contains("\"hdfs\""), "{err}");
    }

    #[test]
    fn a_drive_letter_is_not_a_scheme() {
        assert_eq!(scheme_of("C://odd"), None);
        assert_eq!(scheme_of("s3://b"), Some("s3".to_string()));
    }

    #[test]
    fn a_compiled_out_backend_names_the_location_and_the_feature() {
        if compiled_in(Backend::Gcs) {
            return;
        }
        let storage = FollowLocationStorage::new(HashMap::new(), None);
        let err = storage
            .new_input("gs://bucket/t/data/f.parquet")
            .unwrap_err()
            .to_string();
        assert!(err.contains("gs://bucket/t/data/f.parquet"), "{err}");
        assert!(err.contains("ICEBERGR_CARGO_FEATURES=gcs"), "{err}");
        // Every call says so, not only the first.
        let again = storage
            .new_input("gs://bucket/t/data/g.parquet")
            .unwrap_err()
            .to_string();
        assert!(again.contains("g.parquet"), "{again}");
    }

    #[test]
    fn azure_is_only_reached_over_tls() {
        for (path, tls) in [
            (
                "abfs://c@a.dfs.core.windows.net/t",
                "abfss://c@a.dfs.core.windows.net/t",
            ),
            (
                "WASB://c@a.blob.core.windows.net/t",
                "wasbs://c@a.blob.core.windows.net/t",
            ),
            (
                "abfss://c@a.dfs.core.windows.net/t",
                "abfss://c@a.dfs.core.windows.net/t",
            ),
            ("s3://abfs/wasb://t", "s3://abfs/wasb://t"),
            ("/data/abfs", "/data/abfs"),
        ] {
            assert_eq!(over_tls(path), tls);
        }
    }

    #[test]
    fn a_large_write_is_handed_on_in_pieces() {
        use std::sync::Mutex;

        struct Sizes(Arc<Mutex<Vec<usize>>>);
        #[async_trait]
        impl FileWrite for Sizes {
            async fn write(&mut self, bs: Bytes) -> Result<()> {
                self.0.lock().unwrap().push(bs.len());
                Ok(())
            }
            async fn close(&mut self) -> Result<FileMetadata> {
                let size = self.0.lock().unwrap().iter().sum::<usize>() as u64;
                Ok(FileMetadata { size })
            }
        }
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let mut writer = InPieces(Box::new(Sizes(sizes.clone())));
        futures::executor::block_on(async {
            for len in [0, 10, PIECE, 2 * PIECE + 1] {
                writer.write(Bytes::from(vec![0; len])).await.unwrap();
            }
            let size = writer.close().await.unwrap().size;
            assert_eq!(size, 3 * PIECE as u64 + 11);
        });
        assert_eq!(*sizes.lock().unwrap(), [0, 10, PIECE, PIECE, PIECE, 1]);
    }

    #[test]
    fn a_servers_choice_of_storage_never_takes_the_users_credential_in_the_clear() {
        let mine = ("s3.session-token".to_string(), "mine".to_string());
        let factory = FollowLocationFactory::new(None, vec![mine.clone()]);
        let build = |props: &[(&str, &str)]| {
            let props = props.iter().map(|(k, v)| (k.to_string(), v.to_string()));
            let built = factory.build(&StorageConfig::from_props(props.collect()));
            built.map(drop).map_err(|e| e.to_string())
        };
        let plain = ("s3.endpoint", "http://minio.internal:9000");
        let err = build(&[("s3.session-token", "mine"), plain]).unwrap_err();
        assert!(
            err.contains("http://minio.internal:9000 (s3.endpoint)"),
            "{err}"
        );
        assert!(!err.contains("mine"), "{err}");
        // The server's own credential, another service's address, and safe addresses.
        for props in [
            vec![("s3.session-token", "theirs"), plain],
            vec![
                ("s3.session-token", "mine"),
                ("gcs.service.host", "http://gcs.internal"),
            ],
            vec![
                ("s3.session-token", "mine"),
                ("s3.endpoint", "https://minio.internal"),
            ],
            vec![
                ("s3.session-token", "mine"),
                ("s3.endpoint", "http://127.0.0.1:9000"),
            ],
            vec![("s3.session-token", "mine")],
        ] {
            assert_eq!(build(&props), Ok(()), "{props:?}");
        }
        assert!(!format!("{factory:?}").contains(&mine.1));
    }

    #[test]
    fn a_local_location_is_a_path_however_it_is_spelt() {
        for location in ["/w/t", "file:/w/t", "file:///w/t", "file://w/t"] {
            assert_eq!(local_path(location), PathBuf::from("/w/t"), "{location}");
        }
        let drive = if cfg!(windows) { "C:/w" } else { "/C:/w" };
        for location in ["file:/C:/w", "file:///C:/w"] {
            assert_eq!(local_path(location), PathBuf::from(drive), "{location}");
        }
    }

    #[test]
    fn a_file_has_one_spelling_however_it_is_written() {
        for (path, other) in [
            ("/wh/a b.parquet", "file:///wh/a b.parquet"),
            ("/wh/a.parquet", "file:/wh/a.parquet"),
            ("s3://b/a.parquet", "s3a://b/a.parquet"),
            ("s3://b/t/a.parquet", "S3://b/t//a.parquet"),
            ("gs://b/a.parquet", "gcs://b/a.parquet"),
            (
                "abfss://c@a.dfs.core.windows.net/t/x.blob.parquet",
                "wasb://c@a.blob.core.windows.net/t/x.blob.parquet",
            ),
        ] {
            assert_eq!(one_spelling(path), one_spelling(other));
        }
        assert_ne!(
            one_spelling("s3://b/a.parquet"),
            one_spelling("gs://b/a.parquet")
        );
        assert_ne!(one_spelling("/wh/a.parquet"), one_spelling("/wh/A.parquet"));
        if !cfg!(windows) {
            assert_ne!(one_spelling(r"/wh/a\b"), one_spelling("/wh/a/b"));
        }
    }

    #[test]
    fn local_paths_work_through_the_router() {
        let dir = std::env::temp_dir().join(format!("icebergr-route-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("x.txt");
        let path = path.to_str().unwrap();
        let storage = FollowLocationStorage::new(HashMap::new(), None);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            storage
                .write(path, Bytes::from_static(b"hi"))
                .await
                .unwrap();
            assert!(storage.exists(path).await.unwrap());
            assert_eq!(storage.read(path).await.unwrap(), Bytes::from_static(b"hi"));
            storage.delete(path).await.unwrap();
            assert!(!storage.exists(path).await.unwrap());
        });
        let _ = std::fs::remove_dir(&dir);
    }
}
