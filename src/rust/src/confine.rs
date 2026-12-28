//! Whether all that a table names is inside the warehouse, for
//! `icebergr_register_table(confine = "strict")`.
//!
//! A metadata file names the table's other files by their whole paths, which can lead
//! anywhere. So a table that somebody else has made is looked through before it is
//! registered, and each path before the file at it is read.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use extendr_api::prelude::*;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, NamespaceIdent, TableIdent};

use crate::catalog::RCatalog;
use crate::directory::with_slashes;
use crate::errors::{RError, RResult, ctx};
use crate::files::{manifests_of, statistics};
use crate::runtime::{Failed, block_on, each, iceberg_runtime};
use crate::storage::{Backend, backend_for, local_path, one_spelling};

/// Properties that say where the table's next files go.
const PLACES: [&str; 4] = [
    "write.data.path",
    "write.metadata.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];

/// How many manifests are read before what they name is compared and forgotten.
const MANIFESTS: usize = 64;

/// A directory, here or in object storage, and what is inside.
enum Fence {
    Local {
        root: PathBuf,
        /// Directories seen so far, and where they are.
        dirs: HashMap<PathBuf, Option<PathBuf>>,
    },
    Remote(String),
}

impl Fence {
    fn new(root: &str) -> Result<Self, Error> {
        if !is_local(root) {
            return Ok(Fence::Remote(one_spelling(root)));
        }
        let root = std::fs::canonicalize(local_path(root)).map_err(|e| {
            Error::new(
                ErrorKind::Unexpected,
                format!("the warehouse {root:?}: {e}"),
            )
        })?;
        Ok(Fence::Local {
            root,
            dirs: HashMap::new(),
        })
    }

    fn holds(&mut self, path: &str) -> bool {
        match self {
            Fence::Remote(root) => {
                // An HTTP client takes these steps before it asks for anything.
                let steps = path.split('/').any(|part| matches!(part, "." | ".."));
                let path = one_spelling(path);
                let rest = path.strip_prefix(root.as_str());
                !steps && rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            }
            Fence::Local { root, dirs } => {
                is_local(path)
                    && real(&local_path(path), dirs).is_some_and(|path| path.starts_with(root))
            }
        }
    }
}

fn is_local(path: &str) -> bool {
    backend_for(path).is_ok_and(|backend| backend == Backend::Local)
}

/// Where the file at `path` is, or would be, once every link in the way is followed. `None`
/// if that cannot be said.
fn real(path: &Path, dirs: &mut HashMap<PathBuf, Option<PathBuf>>) -> Option<PathBuf> {
    let at = real_dir(path.parent()?, dirs)?.join(path.file_name()?);
    match std::fs::symlink_metadata(&at) {
        Ok(about) if about.is_symlink() => std::fs::canonicalize(&at).ok(),
        _ => Some(at),
    }
}

fn real_dir(dir: &Path, dirs: &mut HashMap<PathBuf, Option<PathBuf>>) -> Option<PathBuf> {
    if let Some(known) = dirs.get(dir) {
        return known.clone();
    }
    let found = match std::fs::canonicalize(dir) {
        Ok(found) => Some(found),
        // It is not there, unless it is a link to where nothing is so far.
        Err(_) if std::fs::symlink_metadata(dir).is_err() => dir
            .file_name()
            .zip(dir.parent())
            .and_then(|(name, parent)| Some(real_dir(parent, dirs)?.join(name))),
        Err(_) => None,
    };
    dirs.insert(dir.to_path_buf(), found.clone());
    found
}

/// What is outside, by what it is to the table.
struct Outside {
    fence: Fence,
    what: Vec<String>,
    path: Vec<String>,
    /// Where a link takes a path that looks as if it were inside.
    really: Vec<String>,
}

impl Outside {
    fn look(&mut self, what: &str, path: &str) {
        if self.fence.holds(path) {
            return;
        }
        self.what.push(what.to_string());
        self.path.push(path.to_string());
        self.really.push(match &mut self.fence {
            Fence::Local { root, dirs } if local_path(path).starts_with(&*root) => {
                real(&local_path(path), dirs).map_or_else(
                    || "a place that cannot be told".to_string(),
                    |path| format!("{:?}", with_slashes(&path)),
                )
            }
            _ => String::new(),
        });
    }

    fn report(self) -> List {
        list!(what = self.what, path = self.path, really = self.really)
    }
}

/// What the table with the metadata file at `location` names outside the directory `root`.
///
/// The first kind of file of which one is outside is the last to be looked at.
#[extendr]
fn rs_outside(cat: ExternalPtr<RCatalog>, location: &str, root: &str) -> RResult<List> {
    let failed = |e: Failed| {
        let what = "could not find out whether all of the table is in the catalog's warehouse";
        ctx(what, e)
    };
    let mut out = Outside {
        fence: Fence::new(root).map_err(|e| failed(e.into()))?,
        what: Vec::new(),
        path: Vec::new(),
        really: Vec::new(),
    };
    out.look("its metadata file", location);
    if !out.path.is_empty() {
        return Ok(out.report());
    }

    let io = &cat.storage;
    let metadata = block_on(TableMetadata::read_from(io, location)).map_err(failed)?;
    out.look("its location", metadata.location());
    for name in PLACES {
        if let Some(path) = metadata.properties().get(name) {
            out.look(&format!("its property `{name}`"), path);
        }
    }
    for before in metadata.metadata_log() {
        out.look("a metadata file", &before.metadata_file);
    }
    for (path, _) in statistics(&metadata) {
        out.look("a file with statistics", path);
    }
    let snapshots: Vec<_> = metadata.snapshots().cloned().collect();
    for snapshot in &snapshots {
        out.look("a list of manifests", snapshot.manifest_list());
    }
    if !out.path.is_empty() {
        return Ok(out.report());
    }

    let table = Table::builder()
        .identifier(TableIdent::new(
            NamespaceIdent::new("strict".to_string()),
            "table".to_string(),
        ))
        .file_io(io.clone())
        .runtime(iceberg_runtime().map_err(|e| RError::new(e.to_string()))?)
        .metadata(metadata)
        .metadata_location(location.to_string())
        .build()
        .map_err(|e| failed(e.into()))?;
    let manifests = manifests_of(&table, &snapshots, None).map_err(failed)?;
    for path in manifests.keys() {
        out.look("a manifest", path);
    }
    if !out.path.is_empty() {
        return Ok(out.report());
    }

    let manifests: Vec<_> = manifests.into_values().collect();
    let table = &table;
    for step in manifests.chunks(MANIFESTS) {
        let files = each(step, |manifest| async move {
            let manifest = table.manifest_reader().read(manifest).await?;
            // One that the table has no more is there too: dropping the table deletes it.
            let files = manifest.entries().iter();
            let files = files.map(|entry| entry.data_file().file_path().to_string());
            Ok(files.collect::<Vec<_>>())
        });
        for path in files.map_err(failed)?.iter().flatten() {
            out.look("a file with rows or deletes", path);
        }
    }
    Ok(out.report())
}

extendr_module! {
    mod confine;
    fn rs_outside;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_in_object_storage_is_inside_or_it_is_not() {
        let mut fence = Fence::new("s3://bucket/wh/").unwrap();
        for path in [
            "s3://bucket/wh/db/t",
            "s3a://bucket//wh//x",
            "s3://bucket/wh",
        ] {
            assert!(fence.holds(path), "{path}");
        }
        for path in [
            "s3://bucket/wh-old/x",
            "s3://bucket/x",
            "s3://other/wh/x",
            "s3://bucket/wh/../x",
            "s3://bucket/wh/./../x",
            "gs://bucket/wh/x",
            "https://bucket/wh/x",
            "/wh/x",
            "",
        ] {
            assert!(!fence.holds(path), "{path}");
        }
        let mut all = Fence::new("s3://bucket").unwrap();
        assert!(all.holds("s3://bucket/x"));
        assert!(!all.holds("s3://bucket-2/x"));
        let azure = "abfss://box@account.dfs.core.windows.net/wh";
        let mut fence = Fence::new(azure).unwrap();
        assert!(fence.holds("wasbs://box@account.blob.core.windows.net/wh/x"));
        assert!(!fence.holds("abfss://box@another.dfs.core.windows.net/wh/x"));
    }

    #[cfg(unix)]
    #[test]
    fn a_link_leads_to_where_it_leads() {
        use std::os::unix::fs::symlink;

        let dir = std::env::temp_dir().join(format!("icebergr-{}", uuid::Uuid::new_v4()));
        let (inside, outside) = (dir.join("wh/db"), dir.join("wh-2"));
        std::fs::create_dir_all(&inside).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("x"), "").unwrap();
        std::fs::write(inside.join("x"), "").unwrap();
        symlink(&outside, inside.join("dir")).unwrap();
        symlink(outside.join("x"), inside.join("file")).unwrap();
        symlink(outside.join("later"), inside.join("later")).unwrap();
        symlink(inside.join("x"), outside.join("back")).unwrap();
        symlink(dir.join("wh"), dir.join("alias")).unwrap();

        let at = |path: &str| dir.join(path).to_str().unwrap().to_string();
        for root in ["wh", "alias", "wh/", "wh/db/.."] {
            let mut fence = Fence::new(&at(root)).unwrap();
            for path in [
                "wh",
                "wh/db/x",
                "wh/db/none",
                "wh/no/such/dir",
                "alias/db/x",
            ] {
                assert!(fence.holds(&at(path)), "{path} in {root}");
                assert!(
                    fence.holds(&format!("file://{}", at(path))),
                    "{path} in {root}"
                );
            }
            assert!(fence.holds(&at("wh-2/back")));
            for path in [
                "",
                "wh-2",
                "wh-2/x",
                "wh/db/dir/x",
                "wh/db/dir/none",
                "wh/db/file",
                "wh/db/later",
                "wh/db/later/x",
                "wh/../wh-2/x",
                "wh/no/../../wh-2/x",
            ] {
                assert!(!fence.holds(&at(path)), "{path} in {root}");
            }
            assert!(!fence.holds("s3://bucket/x"));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
