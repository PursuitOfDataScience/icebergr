//! Records which iceberg-rust and arrow this build resolved to.
//!
//! `icebergr_spec_support()` reports both, and they used to be typed into
//! `lib.rs` by hand, which nothing checked: a dependency bump could leave the
//! package telling users it ran a version it did not, and the test for it
//! compared one hardcoded string against another. Cargo tells a crate nothing
//! about the versions of its dependencies, so this reads the lock file, which is
//! what the build actually used. It ships in the tarball because an offline
//! build needs it anyway.

use std::path::PathBuf;

/// The newest iceberg-rust release that a build from git comes after.
///
/// iceberg-rust's main branch keeps an old version number between releases: it
/// calls itself 0.10.1 long after 0.11.0 came out. So a build from a git revision
/// is reported as this release and the revision, `0.11.0+224f0a5`. Update it with
/// the revision in Cargo.toml; it is unused once that names a release again.
const AFTER_RELEASE: &str = "0.11.0";

/// The version and the source `Cargo.lock` records for the package called
/// exactly `name`.
fn locked(lock: &str, name: &str) -> Option<(String, String)> {
    let header = format!("name = \"{name}\"");
    let mut lines = lock.lines().map(str::trim).skip_while(|l| *l != header);
    let mut field = |key: &str| -> Option<String> {
        let value = lines.find(|l| l.starts_with(key) || l.is_empty())?;
        let value = value.strip_prefix(key)?.strip_prefix(" = \"")?;
        Some(value.strip_suffix('"')?.to_string())
    };
    let version = field("version")?;
    Some((version, field("source").unwrap_or_default()))
}

/// How to name what `source` holds: the version, or for a git source the release
/// it comes after and the revision.
fn describe(version: String, source: &str) -> String {
    match source.strip_prefix("git+").and_then(|s| s.split_once('#')) {
        Some((_, revision)) if revision.len() >= 7 => {
            format!("{AFTER_RELEASE}+{}", &revision[..7])
        }
        _ => version,
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=Cargo.lock");

    // Never a reason to fail the build: "unknown" is a worse answer than the
    // real version, and a much better one than no package at all.
    let lock = std::env::var_os("CARGO_MANIFEST_DIR")
        .map(|dir| PathBuf::from(dir).join("Cargo.lock"))
        .and_then(|path| std::fs::read_to_string(path).ok())
        .unwrap_or_default();
    for (name, var) in [
        ("iceberg", "ICEBERGR_ICEBERG_VERSION"),
        ("arrow", "ICEBERGR_ARROW_VERSION"),
    ] {
        let version = locked(&lock, name)
            .map(|(version, source)| describe(version, &source))
            .unwrap_or_else(|| "unknown".to_string());
        println!("cargo:rustc-env={var}={version}");
    }
}
