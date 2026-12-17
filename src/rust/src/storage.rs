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

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

/// The storage backends a location can need.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Build the storage for `backend`, or explain why this build cannot.
///
/// `path` is only for the message.
// Under some feature combinations `config` is used by no arm.
#[allow(unused_variables)]
fn build_backend(backend: Backend, config: &StorageConfig, path: &str) -> Result<Arc<dyn Storage>> {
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
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FollowLocationStorage {
    props: HashMap<String, String>,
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
    pub fn new(props: HashMap<String, String>) -> Self {
        Self {
            props,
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

    /// The storage that serves `path`.
    fn route(&self, path: &str) -> Result<Arc<dyn Storage>> {
        let backend = backend_for(path)?;
        let built = self.slot(backend).get_or_init(|| {
            let config = StorageConfig::from_props(self.props.clone());
            build_backend(backend, &config, path).map_err(|e| e.to_string())
        });
        match built {
            Ok(storage) => Ok(storage.clone()),
            // Rebuilt for this path, so the message names the file actually
            // being asked for rather than the first one that failed.
            Err(_) => build_backend(
                backend,
                &StorageConfig::from_props(self.props.clone()),
                path,
            ),
        }
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for FollowLocationStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.route(path)?.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.route(path)?.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.route(path)?.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.route(path)?.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.route(path)?.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.route(path)?.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.route(path)?.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.route(path)?.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        // Deleted one at a time through whichever backend each path needs: a
        // purge hands over every file a table ever referenced, and those can in
        // principle span schemes.
        use futures::StreamExt;
        let mut paths = paths;
        while let Some(path) = paths.next().await {
            self.route(&path)?.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.route(path)?.new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.route(path)?.new_output(path)
    }
}

/// The factory for `FollowLocationStorage`: what `storage = "auto"` means.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FollowLocationFactory;

#[typetag::serde]
impl StorageFactory for FollowLocationFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(FollowLocationStorage::new(config.props().clone())))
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
        let storage = FollowLocationStorage::new(HashMap::new());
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
    fn local_paths_work_through_the_router() {
        let dir = std::env::temp_dir().join(format!("icebergr-route-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("x.txt");
        let path = path.to_str().unwrap();
        let storage = FollowLocationStorage::new(HashMap::new());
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
