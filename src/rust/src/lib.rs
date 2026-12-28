//! R bindings to Apache Iceberg Rust.
//!
//! The Rust side is deliberately thin: it owns the tokio runtime, holds catalog
//! and table handles, and moves Arrow batches across the boundary. Everything
//! that can be expressed in R -- argument checking, filter translation, tibble
//! construction -- lives in R, where it is easier to test and to read.

mod add_files;
mod align;
mod arrow_bridge;
mod auth;
mod avro;
mod aws;
mod catalog;
mod check;
mod commit;
mod compact;
mod conditions;
mod confine;
mod convert;
mod credentials;
mod digest;
mod directory;
mod errors;
mod evolve;
mod files;
mod http;
mod maintain;
mod meta;
mod predicate;
mod progress;
mod read;
mod refs;
mod rewrite;
mod runtime;
mod scan;
mod sort;
mod storage;
mod stored;
mod table;
mod upsert;
mod variant;
mod write;

use extendr_api::prelude::*;

/// Which optional Cargo features this binary was compiled with.
// vec_init_then_push fires only when *every* feature is enabled, which is the one
// build where the pushes are not cfg'd away. The `vec![]` it suggests cannot be
// written here: each element exists or not depending on a cfg.
#[allow(clippy::vec_init_then_push)]
fn enabled_features() -> Vec<String> {
    // Every push below is cfg-gated, so in a default build none of them survive
    // and the binding is never actually mutated.
    #[allow(unused_mut)]
    let mut features: Vec<String> = Vec::new();
    #[cfg(feature = "s3")]
    features.push("s3".to_string());
    #[cfg(feature = "gcs")]
    features.push("gcs".to_string());
    #[cfg(feature = "azure")]
    features.push("azure".to_string());
    #[cfg(feature = "glue")]
    features.push("glue".to_string());
    features
}

/// Facts about this specific build.
///
/// Reported by `icebergr_spec_support()` so that "is Glue available?" is a
/// question R can answer without trying it and reading the error.
#[extendr]
fn rs_build_info() -> List {
    list!(
        // From Cargo.lock, by build.rs, so neither can go stale on a bump.
        iceberg_rust_version = env!("ICEBERGR_ICEBERG_VERSION"),
        arrow_version = env!("ICEBERGR_ARROW_VERSION"),
        features = enabled_features(),
        catalogs = {
            // As above: the only push is cfg-gated behind the glue feature.
            #[allow(unused_mut)]
            let mut c = vec![
                "rest".to_string(),
                "memory".to_string(),
                "directory".to_string(),
            ];
            #[cfg(feature = "glue")]
            c.push("glue".to_string());
            c
        },
        object_storage = cfg!(feature = "s3"),
        storage = {
            #[allow(unused_mut)]
            let mut s = vec!["local".to_string()];
            #[cfg(feature = "s3")]
            s.push("s3".to_string());
            #[cfg(feature = "gcs")]
            s.push("gcs".to_string());
            #[cfg(feature = "azure")]
            s.push("azure".to_string());
            s
        }
    )
}

/// What is in force in this process, for a report of a problem.
#[extendr]
fn rs_sitrep() -> List {
    let limit = runtime::timeout_duration();
    list!(
        threads = i32::try_from(runtime::threads_taken()).unwrap_or(i32::MAX),
        time_limit = limit.map_or(f64::INFINITY, |limit| limit.as_secs_f64()),
        // Making the client looks for this computer's root certificates.
        https = http::client().err().map(|e| errors::describe(&e)),
    )
}

/// Whether an external pointer still points at anything.
///
/// A catalog or table handle that has been through `saveRDS()`/`readRDS()`,
/// restored from a `.RData` file, or sent to a serialising parallel worker comes
/// back as a *null* external pointer: R serialises the box, never the Rust value
/// behind it. extendr does catch the dereference, but it reports the mechanism
/// ("expected non-null pointer in externalptr") rather than the mistake, which
/// reads like a bug in the package. R checks with this first and explains.
#[extendr]
fn rs_ptr_is_null(x: Robj) -> bool {
    if x.rtype() != Rtype::ExternalPtr {
        return true;
    }
    // SAFETY: guarded above on the SEXP really being an EXTPTRSXP. Reading the
    // address neither dereferences it nor takes ownership of anything.
    unsafe { x.external_ptr_addr::<std::ffi::c_void>().is_null() }
}

extendr_module! {
    mod icebergr;
    fn rs_build_info;
    fn rs_sitrep;
    fn rs_ptr_is_null;
    use catalog;
    use table;
    use meta;
    use maintain;
    use predicate;
    use files;
    use refs;
    use check;
    use confine;
    use scan;
    use commit;
    use write;
    use rewrite;
    use upsert;
    use compact;
    use add_files;
    use arrow_bridge;
    use digest;
    use progress;
}
