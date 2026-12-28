//! Catalog connections.
//!
//! Four catalog kinds are reachable from R: `rest`, `memory`, `glue` and
//! `directory`. `memory` is iceberg-rust's in-process catalog over a warehouse
//! directory; `directory` is icebergr's own, in `directory.rs`, which needs no
//! registry because the warehouse directory tree *is* the catalog, and which
//! commits safely when several processes write to one table.
//!
//! Catalog properties are passed straight through as an opaque map. Their values
//! frequently are credentials, so no code path here formats them into a
//! message, a log line or a print method.

use std::collections::HashMap;
use std::sync::Arc;

use extendr_api::prelude::*;
use iceberg::io::{FileIO, FileIOBuilder, LocalFsStorageFactory, StorageConfig, StorageFactory};
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;

// not_compiled_in is referenced by full path below: whether it is used at all
// depends on which optional features are enabled, and an import that is unused
// under some feature combinations is a warning we would rather not have.
use crate::credentials::{self, Own};
use crate::directory::{DirectoryCatalog, with_slashes};
use crate::errors::{RError, RResult, config_err, ctx, no_catalog};
use crate::runtime::{block_on, iceberg_runtime};
use crate::storage::{Backend, FollowLocationFactory, backend_for, compiled_in};
use crate::table::RTable;

/// A live catalog connection, handed to R as an external pointer.
///
/// The kind and the connection name live on the R-side `icebergr_catalog` object,
/// which is the one place they are read from; keeping a second copy here that
/// nothing reads is state that can only drift.
pub struct RCatalog {
    pub inner: Arc<dyn Catalog>,
    /// Whether the catalog is this process, `memory` or `directory`, and no server.
    /// Then no answer can be lost, and an error means that nothing was changed.
    pub local: bool,
    /// `inner`, if it is a directory catalog.
    pub directory: Option<Arc<DirectoryCatalog>>,
    /// How to reach the storage of its tables, if the catalog may hand out credentials for it.
    pub vends: Option<FollowLocationFactory>,
    /// The storage as far as the user has said how to reach it.
    pub storage: FileIO,
}

impl RCatalog {
    /// A handle for one of this catalog's tables.
    pub fn handle(&self, table: Table) -> ExternalPtr<RTable> {
        let catalog = self.inner.clone();
        ExternalPtr::new(RTable::new(catalog, self.local, self.vends.clone(), table))
    }
}

/// Choose the storage backend.
///
/// `"auto"` follows each file's location (see `storage.rs`), which is the only
/// answer that works for a REST catalog whose warehouse is a name: nothing about
/// where its tables live is known until one is loaded. `"local"` and `"s3"` pin
/// one backend for every path, as before.
///
/// `own` is what the user has given to reach the storage.
fn storage_factory(storage: &str, own: Own) -> RResult<Option<FollowLocationFactory>> {
    match storage {
        "auto" => Ok(Some(FollowLocationFactory::new(None, own))),
        "local" => Ok(None),
        #[cfg(feature = "s3")]
        "s3" => Ok(Some(FollowLocationFactory::new(Some(Backend::S3), own))),
        #[cfg(not(feature = "s3"))]
        "s3" => Err(crate::errors::not_compiled_in(
            "Object storage (S3) access",
            "s3",
        )),
        other => Err(RError::new(format!(
            "unknown storage backend {other:?}; expected \"auto\", \"local\" or \"s3\""
        ))),
    }
}

/// Refuse, at connection time, a warehouse this build can never reach.
///
/// A REST warehouse that is a name has no scheme and passes. A location whose
/// backend is compiled out would otherwise connect and then fail at the first
/// table, which for a `memory` catalog is a `create_table` with nothing to say
/// about why.
fn check_warehouse_reachable(storage: &str, warehouse: Option<&str>) -> RResult<()> {
    let Some(w) = warehouse else { return Ok(()) };
    if storage != "auto" || !w.contains("://") {
        return Ok(());
    }
    match backend_for(w) {
        Ok(backend) if !compiled_in(backend) => {
            // The same message a table would give, raised now.
            FollowLocationFactory::default()
                .build(&StorageConfig::new())
                .and_then(|storage| storage.new_input(w))
                .map(drop)
                .map_err(|e| ctx("could not use this warehouse", e))
        }
        _ => Ok(()),
    }
}

#[cfg(feature = "glue")]
fn connect_glue(
    name: &str,
    props: HashMap<String, String>,
    factory: Arc<dyn StorageFactory>,
    runtime: iceberg::Runtime,
    keys: &[String],
) -> RResult<Arc<dyn Catalog>> {
    let builder = iceberg_catalog_glue::GlueCatalogBuilder::default()
        .with_runtime(runtime)
        .with_storage_factory(factory);

    let catalog = block_on(builder.load(name.to_string(), props))
        .map_err(|e| config_err("could not connect to the AWS Glue catalog", keys, e))?;
    Ok(Arc::new(catalog))
}

#[cfg(not(feature = "glue"))]
fn connect_glue(
    _name: &str,
    _props: HashMap<String, String>,
    _factory: Arc<dyn StorageFactory>,
    _runtime: iceberg::Runtime,
    _keys: &[String],
) -> RResult<Arc<dyn Catalog>> {
    Err(crate::errors::not_compiled_in(
        "The AWS Glue catalog",
        "glue",
    ))
}

/// `guarded` names the properties that are credentials of the user's and must neither
/// travel unencrypted nor go to an address that the server chose. It is NULL if the user has
/// lifted that guard. R has checked the addresses that the user gave.
#[extendr]
fn rs_catalog_connect(
    kind: &str,
    name: &str,
    storage: &str,
    keys: Vec<String>,
    values: Vec<String>,
    guarded: Nullable<Vec<String>>,
) -> RResult<ExternalPtr<RCatalog>> {
    if keys.len() != values.len() {
        return Err("internal error: property keys and values differ in length".into());
    }

    // Before anything can open a connection, whichever catalog and storage it is.
    crate::http::prepare();
    let runtime = iceberg_runtime().map_err(|e| ctx("could not open the catalog", e))?;

    let mut props: HashMap<String, String> = keys.iter().cloned().zip(values).collect();
    let warehouse = props.get("warehouse").cloned();
    check_warehouse_reachable(storage, warehouse.as_deref())?;
    let guarded = guarded.into_option();
    let guard = guarded.as_ref().is_some_and(|keys| !keys.is_empty());
    let follows = storage_factory(storage, Own::new(&props, guarded.as_deref()))?;
    let factory: Arc<dyn StorageFactory> = match &follows {
        Some(follows) => Arc::new(follows.clone()),
        None => Arc::new(LocalFsStorageFactory),
    };

    let storage = FileIOBuilder::new(factory.clone())
        .with_props(props.clone())
        .build();

    let mut directory = None;
    let inner: Arc<dyn Catalog> = match kind {
        "memory" => {
            let builder = MemoryCatalogBuilder::default()
                .with_runtime(runtime)
                .with_storage_factory(factory);
            let catalog = block_on(builder.load(name.to_string(), props))
                .map_err(|e| config_err("could not open the memory catalog", &keys, e))?;
            Arc::new(catalog)
        }
        "directory" => {
            let warehouse = warehouse
                .ok_or_else(|| RError::new("a directory catalog needs a warehouse directory"))?;
            let catalog = DirectoryCatalog::new(&warehouse, storage.clone(), runtime)
                .map_err(|e| config_err("could not open the directory catalog", &keys, e))?;
            directory.insert(Arc::new(catalog)).clone()
        }
        "rest" => {
            // Some products give theirs with a slash at the end, and none has two in a path.
            if let Some(uri) = props.get_mut("uri") {
                uri.truncate(uri.trim_end().trim_end_matches('/').len());
            }
            let could_not = |e| config_err("could not connect to the REST catalog", &keys, e);
            let signing = crate::aws::signing(&props).map_err(could_not)?;
            #[cfg(feature = "s3")]
            if let Some(region) = signing.as_ref().and_then(|s| s.region_of_tables()) {
                // Unless the user or the catalog names another.
                props
                    .entry("s3.region".to_string())
                    .or_insert_with(|| region.to_string());
            }
            if follows.is_some()
                && [Backend::S3, Backend::Gcs, Backend::Azure]
                    .map(compiled_in)
                    .contains(&true)
            {
                credentials::ask(&mut props);
            }
            // Always given a factory: iceberg-catalog-rest refuses to load any
            // table without one, and before `"auto"` followed locations a REST
            // warehouse identified by name got none.
            let builder = RestCatalogBuilder::default()
                .with_runtime(runtime)
                .with_storage_factory(factory);
            let no_client = |e| ctx("could not set up the HTTP client", e);
            let builder = match signing {
                None => builder
                    .with_client(crate::http::client().map_err(no_client)?)
                    .with_auth_manager(crate::auth::SignIn::new(guard)),
                #[cfg(feature = "s3")]
                Some(signing) => {
                    let signs = crate::aws::Signs::new(signing, &props, guard);
                    builder
                        .with_client(crate::http::signed().build().map_err(no_client)?)
                        .with_auth_manager(signs.map_err(could_not)?)
                }
                #[cfg(not(feature = "s3"))]
                Some(_) => {
                    return Err(crate::errors::not_compiled_in(
                        "Signing requests, as this catalog wants it,",
                        "s3",
                    ));
                }
            };
            let catalog = block_on(builder.load(name.to_string(), props))
                .map_err(|e| no_catalog(&keys, e))?;
            Arc::new(catalog)
        }
        "glue" => connect_glue(name, props, factory, runtime, &keys)?,
        other => {
            return Err(RError::new(format!(
                "unknown catalog type {other:?}.\n\
                 icebergr supports \"rest\", \"memory\", \"directory\" and \"glue\"."
            )));
        }
    };

    Ok(ExternalPtr::new(RCatalog {
        inner,
        local: matches!(kind, "memory" | "directory"),
        directory,
        vends: follows.filter(|_| kind == "rest"),
        storage,
    }))
}

/// Namespaces are multi-level; each is returned as a dot-joined string.
#[extendr]
fn rs_list_namespaces(cat: ExternalPtr<RCatalog>, parent: Vec<String>) -> RResult<Vec<String>> {
    let parent = if parent.is_empty() {
        None
    } else {
        Some(NamespaceIdent::from_vec(parent).map_err(|e| ctx("invalid namespace", e))?)
    };

    let found = block_on(cat.inner.list_namespaces(parent.as_ref()))
        .map_err(|e| ctx("could not list namespaces", e))?;

    Ok(found.iter().map(|n| n.as_ref().join(".")).collect())
}

/// Table names within `namespace`, without the namespace prefix.
#[extendr]
fn rs_list_tables(cat: ExternalPtr<RCatalog>, namespace: Vec<String>) -> RResult<Vec<String>> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    let found =
        block_on(cat.inner.list_tables(&ns)).map_err(|e| ctx("could not list tables", e))?;
    Ok(found.iter().map(|t| t.name().to_string()).collect())
}

#[extendr]
fn rs_namespace_exists(cat: ExternalPtr<RCatalog>, namespace: Vec<String>) -> RResult<bool> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    block_on(cat.inner.namespace_exists(&ns)).map_err(|e| ctx("could not check namespace", e))
}

#[extendr]
fn rs_create_namespace(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    keys: Vec<String>,
    values: Vec<String>,
) -> RResult<()> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    let props: HashMap<String, String> = keys.into_iter().zip(values).collect();
    block_on(cat.inner.create_namespace(&ns, props))
        .map_err(|e| ctx("could not create namespace", e))?;
    Ok(())
}

#[extendr]
fn rs_drop_namespace(cat: ExternalPtr<RCatalog>, namespace: Vec<String>) -> RResult<()> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    block_on(cat.inner.drop_namespace(&ns))
        .map_err(|e| ctx(&format!("could not drop namespace {}", ns.join(".")), e))
}

/// A namespace's properties, sorted by key.
#[extendr]
fn rs_namespace_properties(cat: ExternalPtr<RCatalog>, namespace: Vec<String>) -> RResult<List> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    let found = block_on(cat.inner.get_namespace(&ns))
        .map_err(|e| ctx(&format!("could not read namespace {}", ns.join(".")), e))?;
    let mut pairs: Vec<(&String, &String)> = found.properties().iter().collect();
    pairs.sort();
    let names: Vec<String> = pairs.iter().map(|(k, _)| (*k).clone()).collect();
    let values: Vec<String> = pairs.iter().map(|(_, v)| (*v).clone()).collect();
    Ok(list!(name = names, value = values))
}

/// Set and remove namespace properties.
///
/// iceberg-rust's `update_namespace` *replaces* the property map, so the
/// current one is read first and the change applied to it; sending only the
/// keys being set would have dropped every other property.
#[extendr]
fn rs_update_namespace(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    set_keys: Vec<String>,
    set_values: Vec<String>,
    remove: Vec<String>,
) -> RResult<()> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    let current = block_on(cat.inner.get_namespace(&ns))
        .map_err(|e| ctx(&format!("could not read namespace {}", ns.join(".")), e))?;
    let mut props = current.properties().clone();
    for key in &remove {
        props.remove(key);
    }
    props.extend(set_keys.into_iter().zip(set_values));
    block_on(cat.inner.update_namespace(&ns, props))
        .map_err(|e| ctx(&format!("could not update namespace {}", ns.join(".")), e))
}

fn ident_of(namespace: Vec<String>, name: &str) -> RResult<TableIdent> {
    let ns = NamespaceIdent::from_vec(namespace).map_err(|e| ctx("invalid namespace", e))?;
    Ok(TableIdent::new(ns, name.to_string()))
}

fn label(ident: &TableIdent) -> String {
    format!("{}.{}", ident.namespace().join("."), ident.name())
}

/// Drop a table; with `purge`, delete its data and metadata files too.
///
/// Returns the files that are still in the table's directory, if this catalog is one that
/// has a directory for each.
#[extendr]
fn rs_drop_table(
    cat: ExternalPtr<RCatalog>,
    namespace: Vec<String>,
    name: &str,
    purge: bool,
) -> RResult<Vec<String>> {
    let ident = ident_of(namespace, name)?;
    let dropped = if purge {
        block_on(cat.inner.purge_table(&ident))
    } else {
        block_on(cat.inner.drop_table(&ident))
    };
    dropped.map_err(|e| ctx(&format!("could not drop table {}", label(&ident)), e))?;
    let left = match &cat.directory {
        Some(directory) => directory.files_of(&ident),
        None => Ok(Vec::new()),
    };
    let left = left.map_err(|e| ctx("could not look for files that are left", e))?;
    Ok(left.iter().map(|f| with_slashes(f)).collect())
}

#[extendr]
fn rs_rename_table(
    cat: ExternalPtr<RCatalog>,
    from_namespace: Vec<String>,
    from_name: &str,
    to_namespace: Vec<String>,
    to_name: &str,
) -> RResult<()> {
    let from = ident_of(from_namespace, from_name)?;
    let to = ident_of(to_namespace, to_name)?;
    block_on(cat.inner.rename_table(&from, &to)).map_err(|e| {
        ctx(
            &format!("could not rename table {} to {}", label(&from), label(&to)),
            e,
        )
    })
}

extendr_module! {
    mod catalog;
    fn rs_catalog_connect;
    fn rs_list_namespaces;
    fn rs_list_tables;
    fn rs_namespace_exists;
    fn rs_create_namespace;
    fn rs_drop_namespace;
    fn rs_namespace_properties;
    fn rs_update_namespace;
    fn rs_drop_table;
    fn rs_rename_table;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_warehouse_this_build_cannot_reach_is_refused_at_connection() {
        // Names and local paths always pass.
        assert!(check_warehouse_reachable("auto", Some("analytics")).is_ok());
        assert!(check_warehouse_reachable("auto", Some("/data/wh")).is_ok());
        assert!(check_warehouse_reachable("auto", None).is_ok());
        if !compiled_in(crate::storage::Backend::Gcs) {
            let err = check_warehouse_reachable("auto", Some("gs://bucket/wh"))
                .unwrap_err()
                .to_string();
            assert!(err.contains("gcs"), "{err}");
        }
    }
}
