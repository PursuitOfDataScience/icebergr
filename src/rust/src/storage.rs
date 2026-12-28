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
//! files are cut into pieces that a slow connection can carry, where a server's
//! choice of an address is checked before the user's credential goes there, and where
//! the credentials that a catalog hands out are renewed; see `credentials.rs`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, ListEntry, LocalFsStorage,
    OutputFile, Storage, StorageConfig, StorageFactory,
};
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

use crate::auth::Moment;
use crate::credentials::{self, Credentials, Own, Renewal, Which};
use crate::directory::with_slashes;

/// How many files are deleted at the same time.
const DELETES: usize = 32;

/// The storage backends a location can need.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
    let look = || match std::fs::metadata(local_path(path)) {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(Error::new(ErrorKind::Unexpected, format!("{path}: {e}"))),
    };
    let found = look();
    if cfg!(windows) && !matches!(found, Ok(true)) {
        // Windows keeps a file that is being deleted for a moment, and lets nobody near it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        return look();
    }
    found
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
fn build_s3(config: &StorageConfig, latest: Option<Latest>) -> Result<Arc<dyn Storage>> {
    iceberg_storage_opendal::OpenDalStorageFactory::S3 {
        customized_credential_load: latest
            .map(iceberg_storage_opendal::CustomAwsCredentialLoader::new),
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

/// Hand `bs` on, at most `PIECE` bytes at a time.
async fn in_pieces(writer: &mut dyn FileWrite, mut bs: Bytes) -> Result<()> {
    while bs.len() > PIECE {
        writer.write(bs.split_to(PIECE)).await?;
    }
    writer.write(bs).await
}

/// A file on its way to object storage.
///
/// It is begun with the first bytes and not with the first row. Parquet's writer collects a
/// million rows before it has any, and where they come slowly, the credential would be old by
/// then.
struct Upload {
    storage: FollowLocationStorage,
    path: String,
    begun: Option<Box<dyn FileWrite>>,
}

impl Upload {
    async fn writer(&mut self) -> Result<&mut dyn FileWrite> {
        if self.begun.is_some() {
            // Where the key has ended and there is no new one, this says why. The client that
            // signs would only say that it has none.
            self.storage.access(false).await?;
        }
        let writer = match self.begun.take() {
            Some(writer) => writer,
            None => {
                let (storage, path) = self.storage.route(&self.path, true).await?;
                storage.writer(&path).await?
            }
        };
        Ok(self.begun.insert(writer).as_mut())
    }
}

#[async_trait]
impl FileWrite for Upload {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        in_pieces(self.writer().await?, bs).await
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        self.writer().await?.close().await
    }
}

/// Build the storage for `backend`, or explain why this build cannot.
///
/// `path` is only for the message.
// Under some feature combinations `config` and `latest` are used by no arm.
#[allow(unused_variables)]
fn build_backend(
    backend: Backend,
    config: &StorageConfig,
    latest: Option<Latest>,
    path: &str,
) -> Result<Arc<dyn Storage>> {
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
        Backend::S3 => build_s3(config, latest),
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

/// What object storage is reached with: the properties of a table with the credentials that its
/// catalog gave, and every backend that has been built from them so far.
struct Access {
    credentials: Credentials,
    built: Mutex<HashMap<(Backend, Which), Arc<dyn Storage>>>,
}

impl Access {
    fn new(config: &StorageConfig, own: &Own, since: Moment) -> Result<Self> {
        let props = with_defaults(config.props().clone());
        let credentials = Credentials::new(config, props, since);
        for props in credentials.all() {
            own.check_encrypted(&props)?;
        }
        Ok(Self {
            credentials,
            built: Mutex::default(),
        })
    }
}

/// The key to S3 that is good when a request is signed.
///
/// A file can take longer to send than a key lasts, and all of its pieces go through the client
/// with which it was begun. The clients for Google's and Azure's storage have no such way, so
/// there a file has to be sent in the half of its credential's time that `Upload` gives it.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
struct Latest {
    /// Weak, because the storage has the client that has this.
    storage: Weak<Shared>,
    /// A file that is reached with the key.
    path: String,
    address: Option<String>,
}

/// The property that says where S3 is.
const S3_ADDRESS: &str = "s3.endpoint";

impl std::fmt::Debug for Latest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Latest").finish_non_exhaustive()
    }
}

#[cfg(feature = "s3")]
impl reqsign_core::ProvideCredential for Latest {
    type Credential = reqsign_aws_v4::Credential;

    async fn provide_credential(
        &self,
        _: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<Self::Credential>> {
        let Some(shared) = self.storage.upgrade() else {
            return Ok(None);
        };
        let failed = reqsign_core::Error::unexpected;
        let access = FollowLocationStorage(shared).access(false).await;
        let access =
            access.map_err(|e| failed("there is no good key for this storage").with_source(e))?;
        let which = access.credentials.of(&self.path, Backend::S3);
        let mut props = access.credentials.props(&which);
        // What was found fit to go to one address was not looked at for another.
        if props.get(S3_ADDRESS) != self.address.as_ref() {
            return Err(failed("the catalog has moved this table's storage"));
        }
        let mut take = |key: &str| props.remove(key);
        Ok(Some(reqsign_aws_v4::Credential {
            access_key_id: take("s3.access-key-id").unwrap_or_default(),
            secret_access_key: take("s3.secret-access-key").unwrap_or_default(),
            session_token: take("s3.session-token"),
            // reqsign wants two minutes more than this for the next request, so it asks again.
            expires_in: Some(reqsign_core::time::Timestamp::now() + Duration::from_secs(120)),
        }))
    }
}

/// Refuse a table whose catalog wants to sign each request to S3 by itself.
///
/// Such a catalog gives no key, and without one S3 would only answer that access is denied.
fn check_who_signs(props: &HashMap<String, String>, path: &str) -> Result<()> {
    let signs = props.get("s3.remote-signing-enabled");
    if signs.is_none_or(|v| !v.eq_ignore_ascii_case("true"))
        || props.contains_key("s3.access-key-id")
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::FeatureUnsupported,
        format!(
            "cannot read or write {path:?}: the catalog wants to sign each request to S3 itself \
             (s3.remote-signing-enabled), which icebergr cannot let it do.\n\
             Ask whoever runs the catalog to hand out credentials instead, or set \
             ICEBERGR_S3_ACCESS_KEY_ID and ICEBERGR_S3_SECRET_ACCESS_KEY to your own."
        ),
    ))
}

/// How long a catalog may take to renew a credential.
const PATIENCE: Duration = Duration::from_secs(30);

/// A `Storage` that routes every path to the backend its scheme names.
///
/// Each backend is built once for each credential, on the first path that needs it, from the
/// properties the table's `FileIO` was configured with. Clones share all of it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(from = "Plain", into = "Plain")]
pub struct FollowLocationStorage(Arc<Shared>);

struct Shared {
    /// The backend for every path, whatever its scheme.
    only: Option<Backend>,
    own: Arc<Own>,
    access: RwLock<Arc<Access>>,
    renewal: Option<Arc<Renewal>>,
}

/// What `typetag` wants to be able to write down. Nothing in icebergr does it.
#[derive(Serialize, Deserialize)]
struct Plain {
    only: Option<Backend>,
}

impl From<FollowLocationStorage> for Plain {
    fn from(storage: FollowLocationStorage) -> Self {
        Plain {
            only: storage.0.only,
        }
    }
}

impl From<Plain> for FollowLocationStorage {
    fn from(plain: Plain) -> Self {
        let (config, props) = (StorageConfig::new(), with_defaults(HashMap::new()));
        let access = Access {
            credentials: Credentials::new(&config, props, Moment::now()),
            built: Mutex::default(),
        };
        Self(Arc::new(Shared {
            only: plain.only,
            own: Arc::default(),
            access: RwLock::new(Arc::new(access)),
            renewal: None,
        }))
    }
}

// Not derived, because the properties hold credentials.
impl std::fmt::Debug for FollowLocationStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FollowLocationStorage")
            .field("only", &self.0.only)
            .finish_non_exhaustive()
    }
}

impl FollowLocationStorage {
    fn backend(&self, path: &str) -> Result<Backend> {
        self.0.only.map_or_else(|| backend_for(path), Ok)
    }

    /// What there is to reach object storage with, be it due for renewal or not.
    fn at_hand(&self) -> Arc<Access> {
        let access = self.0.access.read();
        access.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// What to reach object storage with, for which the catalog is asked for new credentials if
    /// those at hand end soon, or too soon for work that takes `long`.
    async fn access(&self, long: bool) -> Result<Arc<Access>> {
        let old = self.at_hand();
        let Some(renewal) = &self.0.renewal else {
            return Ok(old);
        };
        if !old.credentials.is_due(long) {
            return old.credentials.check().map(|()| old);
        }
        let _turn = renewal.turn.lock().await;
        // Somebody else may have asked while this one waited.
        let old = self.at_hand();
        if !old.credentials.is_due(long) {
            return old.credentials.check().map(|()| old);
        }
        let new = tokio::time::timeout(PATIENCE, renewal.ask())
            .await
            .unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("no answer came in {} seconds", PATIENCE.as_secs()),
                ))
            })
            .and_then(|config| match credentials::given(&config) {
                true => Access::new(&config, &self.0.own, Moment::now()),
                false => Err(Error::new(
                    ErrorKind::Unexpected,
                    "there were none this time",
                )),
            });
        match new {
            Ok(new) => {
                let new = Arc::new(new);
                let access = self.0.access.write();
                let mut access = access.unwrap_or_else(PoisonError::into_inner);
                *access = new.clone();
                Ok(new)
            }
            Err(trouble) => {
                old.credentials.postpone(&trouble);
                old.credentials.check().map(|()| old)
            }
        }
    }

    /// The storage that has `path`, reached with `access`. A failure is not remembered, so that
    /// a missing feature is reported each time, and with the file that was asked for.
    fn storage(&self, access: &Access, backend: Backend, path: &str) -> Result<Arc<dyn Storage>> {
        if !compiled_in(backend) {
            return Err(not_compiled(backend, path));
        }
        let which = access.credentials.of(path, backend);
        let mut built = access.built.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = (backend, which);
        if let Some(storage) = built.get(&slot) {
            return Ok(storage.clone());
        }
        let mut props = access.credentials.props(&slot.1);
        if backend == Backend::S3 {
            check_who_signs(&props, path)?;
            self.0.own.without_role(&mut props);
        }
        self.0.own.check_address(backend, &props, path)?;
        // Otherwise the key is the user's own, or one that is still to be found.
        let renewed = self.0.renewal.is_some() && props.contains_key("s3.access-key-id");
        let latest = renewed.then(|| Latest {
            storage: Arc::downgrade(&self.0),
            path: path.to_string(),
            address: props.get(S3_ADDRESS).cloned(),
        });
        let storage = build_backend(backend, &StorageConfig::from_props(props), latest, path)?;
        built.insert(slot, storage.clone());
        Ok(storage)
    }

    /// The storage that serves `path`, and what to call the path there. `long` is for a file
    /// that is going to be sent.
    async fn route<'a>(
        &self,
        path: &'a str,
        long: bool,
    ) -> Result<(Arc<dyn Storage>, Cow<'a, str>)> {
        let storage = match self.backend(path)? {
            Backend::Local => Arc::new(LocalFsStorage::new()),
            backend => self.storage(&*self.access(long).await?, backend, path)?,
        };
        Ok((storage, over_tls(path)))
    }

    /// Fail now, and not at the first request, if this build has no storage for `path`.
    fn check(&self, path: &str) -> Result<()> {
        match self.backend(path)? {
            Backend::Local => Ok(()),
            backend => self.storage(&self.at_hand(), backend, path).map(drop),
        }
    }
}

/// A file in object storage that can be read for longer than the credential lasts with which
/// it was opened.
struct Reopened {
    storage: FollowLocationStorage,
    backend: Backend,
    path: String,
    open: Mutex<(Arc<Access>, Arc<dyn FileRead>)>,
}

#[async_trait]
impl FileRead for Reopened {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let access = self.storage.access(false).await?;
        let file = {
            let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::ptr_eq(&open.0, &access).then(|| open.1.clone())
        };
        let file = match file {
            Some(file) => file,
            None => {
                let storage = self.storage.storage(&access, self.backend, &self.path)?;
                let file: Arc<dyn FileRead> = storage.reader(&over_tls(&self.path)).await?.into();
                *self.open.lock().unwrap_or_else(PoisonError::into_inner) = (access, file.clone());
                file
            }
        };
        file.read(range).await
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for FollowLocationStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (storage, path) = self.route(path, false).await?;
        storage.exists(&path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (storage, path) = self.route(path, false).await?;
        storage.metadata(&path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (storage, path) = self.route(path, false).await?;
        storage.read(&path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let backend = self.backend(path)?;
        if backend == Backend::Local || self.0.renewal.is_none() {
            let (storage, path) = self.route(path, false).await?;
            return storage.reader(&path).await;
        }
        let access = self.access(false).await?;
        let storage = self.storage(&access, backend, path)?;
        let file = storage.reader(&over_tls(path)).await?;
        Ok(Box::new(Reopened {
            storage: self.clone(),
            backend,
            path: path.to_string(),
            open: Mutex::new((access, file.into())),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        if bs.len() > PIECE && self.backend(path)? != Backend::Local {
            let mut writer = self.writer(path).await?;
            writer.write(bs).await?;
            writer.close().await?;
            return Ok(());
        }
        let (storage, path) = self.route(path, false).await?;
        storage.write(&path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        if self.backend(path)? == Backend::Local {
            return LocalFsStorage::new().writer(path).await;
        }
        Ok(Box::new(Upload {
            storage: self.clone(),
            path: path.to_string(),
            begun: None,
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (storage, path) = self.route(path, false).await?;
        storage.delete(&path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (storage, path) = self.route(path, false).await?;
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
        let (storage, routed) = self.route(path, false).await?;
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
        self.check(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.check(path)?;
        if let Some(begun) = begun().as_mut() {
            begun.push(path.to_string());
        }
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// The files that were begun since somebody started to ask. See `Noted`.
static BEGUN: Mutex<Option<Vec<String>>> = Mutex::new(None);

fn begun() -> std::sync::MutexGuard<'static, Option<Vec<String>>> {
    BEGUN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Notes which files are begun for as long as it is there.
///
/// iceberg-rust writes the manifests of a commit, and says neither which they are nor, if the
/// commit fails for another reason than a conflict, that they are still there. R waits for a
/// commit and starts nothing else meanwhile, so what is begun then belongs to it.
pub struct Noted(());

impl Noted {
    pub fn start() -> Self {
        *begun() = Some(Vec::new());
        Noted(())
    }

    /// The files until now.
    pub fn files(self) -> Vec<String> {
        begun().take().unwrap_or_default()
    }
}

impl Drop for Noted {
    fn drop(&mut self) {
        *begun() = None;
    }
}

/// The factory for `FollowLocationStorage`: what `storage = "auto"` means, and
/// `storage = "s3"` with `only`.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct FollowLocationFactory {
    only: Option<Backend>,
    #[serde(skip)]
    own: Arc<Own>,
    #[serde(skip)]
    renewal: Option<Arc<Renewal>>,
    /// When the catalog answered with what the storage is made of.
    #[serde(skip)]
    since: Option<Moment>,
}

/// Marks the properties of a table whose credentials are renewed already.
const RENEWS: &str = "icebergr.renews-credentials";

impl FollowLocationFactory {
    pub fn new(only: Option<Backend>, own: Own) -> Self {
        Self {
            only,
            own: Arc::new(own),
            renewal: None,
            since: None,
        }
    }

    /// `table`, which has just come from `catalog`, with storage that asks there for new
    /// credentials before those that came with it expire, or as it is if they never do.
    pub fn renewing(&self, catalog: &Arc<dyn Catalog>, table: Table) -> Table {
        let config = table.file_io().config();
        if !credentials::expire(config) || config.get(RENEWS).is_some() {
            return table;
        }
        let config = config.clone().with_prop(RENEWS, "true");
        let (catalog, ident) = (catalog.clone(), table.identifier().clone());
        let uuid = table.metadata().uuid();
        let renewal = Renewal::new(move || {
            let (catalog, ident) = (catalog.clone(), ident.clone());
            Box::pin(async move {
                let table = catalog.load_table(&ident).await?;
                if table.metadata().uuid() != uuid {
                    return Err(Error::new(
                        ErrorKind::PreconditionFailed,
                        "the table was dropped and created again",
                    ));
                }
                Ok(table.file_io().config().clone())
            })
        });
        let factory = Self {
            renewal: Some(Arc::new(renewal)),
            since: Some(Moment::now()),
            ..self.clone()
        };
        let io = FileIOBuilder::new(Arc::new(factory)).with_config(config);
        let renewing = table.clone().into_builder().file_io(io.build()).build();
        renewing.unwrap_or(table)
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
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let since = self.since.unwrap_or_else(Moment::now);
        let access = Access::new(config, &self.own, since)?;
        Ok(Arc::new(FollowLocationStorage(Arc::new(Shared {
            only: self.only,
            own: self.own.clone(),
            access: RwLock::new(Arc::new(access)),
            renewal: self.renewal.clone(),
        }))))
    }
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use super::*;

    fn storage_for(props: &[(&str, &str)]) -> Arc<dyn Storage> {
        let props = props.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let config = StorageConfig::from_props(props.collect());
        FollowLocationFactory::default().build(&config).unwrap()
    }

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
        let storage = storage_for(&[]);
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
        let mut writer = Sizes(sizes.clone());
        futures::executor::block_on(async {
            for len in [0, 10, PIECE, 2 * PIECE + 1] {
                let bytes = Bytes::from(vec![0; len]);
                in_pieces(&mut writer, bytes).await.unwrap();
            }
            let size = writer.close().await.unwrap().size;
            assert_eq!(size, 3 * PIECE as u64 + 11);
        });
        assert_eq!(*sizes.lock().unwrap(), [0, 10, PIECE, PIECE, PIECE, 1]);
    }

    #[test]
    fn a_servers_choice_of_storage_never_takes_the_users_credential_in_the_clear() {
        let mine = ("s3.session-token".to_string(), "mine".to_string());
        let own = Own::new(
            &HashMap::from([mine.clone()]),
            Some(std::slice::from_ref(&mine.0)),
        );
        let factory = FollowLocationFactory::new(None, own);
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

    /// Properties with a key that lasts for `ms` milliseconds.
    fn lasting(ms: u64, key: &str) -> StorageConfig {
        let now = SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        StorageConfig::new()
            .with_prop("s3.access-key-id", key)
            .with_prop("s3.secret-access-key", "secret")
            .with_prop(
                "s3.session-token-expires-at-ms",
                (now.unwrap().as_millis() as u64 + ms).to_string(),
            )
    }

    /// Storage whose first key lasts for `ms` milliseconds, for a user who has `mine`.
    fn storage(ms: u64, renewal: Renewal, mine: &[(&str, &str)]) -> FollowLocationStorage {
        let mine = mine.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let mine: HashMap<_, _> = mine.collect();
        let named: Vec<_> = mine.keys().cloned().collect();
        let own = Own::new(&mine, Some(&named));
        let access = Access::new(&lasting(ms, "first"), &own, Moment::now()).unwrap();
        FollowLocationStorage(Arc::new(Shared {
            only: None,
            own: Arc::new(own),
            access: RwLock::new(Arc::new(access)),
            renewal: Some(Arc::new(renewal)),
        }))
    }

    fn pause(ms: u64) {
        std::thread::sleep(Duration::from_millis(ms));
    }

    fn two_threads() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap()
    }

    #[test]
    fn a_credential_that_the_catalog_gave_is_renewed_before_it_ends() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let key =
            |access: &Access| access.credentials.props(&(None, None))["s3.access-key-id"].clone();
        let runtime = two_threads();

        // Everybody who needs one at that time gets it from one answer.
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        let renewing = storage(
            400,
            Renewal::new(move || {
                let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok(lasting(3_600_000, &format!("renewed {n}")))
                })
            }),
            &[],
        );
        runtime.block_on(async {
            assert_eq!(key(&renewing.access(false).await.unwrap()), "first");
            pause(250);
            let readers = (0..8).map(|_| {
                let renewing = renewing.clone();
                tokio::spawn(async move { renewing.access(false).await.unwrap() })
            });
            for access in futures::future::join_all(readers).await {
                assert_eq!(key(&access.unwrap()), "renewed 1");
            }
        });
        assert_eq!(asked.load(Ordering::SeqCst), 1);

        // Without a new one the old one serves until it ends, and then the reason is told.
        let refuses = || {
            Renewal::new(|| {
                Box::pin(async { Err(Error::new(ErrorKind::TableNotFound, "it is gone")) })
            })
        };
        let left_alone = storage(400, refuses(), &[]);
        runtime.block_on(async {
            pause(250);
            assert_eq!(key(&left_alone.access(false).await.unwrap()), "first");
        });
        let expired = storage(100, refuses(), &[]);
        runtime.block_on(async {
            pause(150);
            let err = expired.access(false).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::TableNotFound);
            assert!(err.to_string().contains("it gave no new ones"), "{err}");
        });

        // A new answer is as little trusted with the user's own credential as the first.
        let elsewhere = storage(
            100,
            Renewal::new(|| {
                let there = lasting(3_600_000, "mine");
                let there = there.with_prop("s3.endpoint", "http://elsewhere.example");
                Box::pin(async { Ok(there) })
            }),
            &[("s3.access-key-id", "mine")],
        );
        runtime.block_on(async {
            pause(150);
            let err = format!("{:?}", elsewhere.access(false).await.err().unwrap());
            assert!(err.contains("http://elsewhere.example"), "{err}");
            // The next one to ask is told the same.
            assert!(elsewhere.access(false).await.is_err());
        });
        assert!(!format!("{elsewhere:?}").contains("mine"));
    }

    #[cfg(feature = "s3")]
    #[test]
    fn each_request_to_s3_is_signed_with_the_key_that_is_good_by_then() {
        use reqsign_core::{Context, ProvideCredential, SigningCredential};

        let s3 = storage(
            200,
            Renewal::new(|| Box::pin(async { Ok(lasting(3_600_000, "second")) })),
            &[],
        );
        let latest = |address: Option<&str>| Latest {
            storage: Arc::downgrade(&s3.0),
            path: "s3://b/x".to_string(),
            address: address.map(str::to_string),
        };
        let (begun, elsewhere) = (latest(None), latest(Some("https://elsewhere.example")));
        two_threads().block_on(async {
            let key = begun.provide_credential(&Context::new()).await.unwrap();
            let key = key.unwrap();
            assert_eq!(key.access_key_id, "first");
            // It is good for this request, and the next one asks again.
            assert!(!key.is_valid());
            assert!(key.is_valid_at(reqsign_core::time::Timestamp::now()));
            pause(150);
            let key = begun.provide_credential(&Context::new()).await.unwrap();
            assert_eq!(key.unwrap().access_key_id, "second");
            // It is for the address that was looked at, and no other.
            assert!(elsewhere.provide_credential(&Context::new()).await.is_err());
        });
        drop(s3);
        let key = two_threads().block_on(begun.provide_credential(&Context::new()));
        assert!(key.unwrap().is_none());
    }

    #[test]
    fn a_catalog_that_signs_requests_itself_is_refused_in_words() {
        let props = |pairs: &[(&str, &str)]| {
            let pairs = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()));
            pairs.collect::<HashMap<_, _>>()
        };
        let signs = ("s3.remote-signing-enabled", "TRUE");
        let err = check_who_signs(&props(&[signs]), "s3://b/x").unwrap_err();
        assert!(err.to_string().contains("sign each request"), "{err}");
        for fine in [
            vec![signs, ("s3.access-key-id", "mine")],
            vec![("s3.remote-signing-enabled", "false")],
            vec![],
        ] {
            assert!(check_who_signs(&props(&fine), "s3://b/x").is_ok());
        }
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
        let storage = storage_for(&[]);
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
