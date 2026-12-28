# cran-comments.md

## This is an update

`icebergr` 0.3.0 has been on CRAN since 2026-12-18. This is 0.4.0.

**It stops changes that could leave a table destroyed**, and that is why it comes sooner
than the usual one to two months after the last release. With 0.3.0 and earlier,
partitioning a table by a column that has a dot in its name, as `Petal.Width` in `iris`
has, reported success and left a table that nothing could read any more. An append to a
catalog server whose answer got lost deleted data files that the table named by then. The
first section of NEWS lists eight such faults. Each has a test that fails with 0.3.0, a
table that the first one hit opens again, and the new `icebergr_check()` tells users
whether a table of theirs was hit.

It also

* answers the NOTE that 0.3.0 has on both Fedora flavors, "Please ensure forceSymbols =
  TRUE in dynlib 'icebergr'": `R_init_icebergr()` calls `R_forceSymbols()` now,
* fixes filters and appends that gave wrong answers, `x == 0.1 + 0.2` on a column of
  doubles among them, and
* can delete, update and replace rows, which was missing. 18 exported functions are new
  and none was removed. What a script may notice is under "Breaking changes" in NEWS.

There are no new hard dependencies. `cli`, `DBI`, `dbplyr`, `duckdb` and `targets` are new
in Suggests, and each use of them is conditional.

### Size

The tarball is 14.1 MB, against 12.1 MB for 0.3.0. Of the 2.0 MB more, 1.5 MB are the vendored
Rust sources and 0.5 MB the code, tests and documentation of the package.

It is above CRAN's limit of 10 MB, as every release was, so I ask for the increased limit
again. The reason is the one that was accepted at 0.1.0: `src/rust/vendor.tar.xz` holds the
sources of every Rust crate that is compiled, so that an installation needs no network. Of
the packages on CRAN with vendored Rust, `ggtypst`, `tantivyr`, `pdfsigner`,
`delta.sharing` and `gtfsrealtime` are larger today, at 15 to 43 MB.

What grew is Apache Iceberg's Rust implementation. The fixes for a good half of the faults
are in its development branch and not in a release yet. That branch also reads Avro data
files and the Variant and geospatial types of format version 3, and 307 crates are compiled
where it was 273.

What keeps it from growing further:

* `tools/vendor.R` takes out of each crate what no build reads: tests, benchmarks,
  examples, documentation, and most of the bindings for Windows. The 195 crates that Cargo
  wants to see and never compiles are a manifest and a licence each. `cargo vendor` writes
  434 MB, of which 114 MB are left, and 13.0 MB when they are compressed.
* The TLS library is `ring`. The default of its users is `aws-lc-sys`, 65 MB of C, which
  would add 4.5 MB to the archive.
* Object storage (S3, Google Cloud Storage, Azure) and AWS Glue are not in the CRAN build.
  They can be asked for from source with an environment variable, and their crates are
  downloaded then.
* CI fails if the archive or the tarball passes a ceiling.

An installation takes 1.26 times as long as that of 0.3.0 (651 seconds where it took 519, on
the same two cores; 6 pairs, 1.24 to 1.29 times in each), and its largest process 1.8 GB of
memory where it took 2.2 GB. With the compiler settings of 0.3.0 it would take another 16%
longer and 3.4 GB, so the link-time optimization is `thin` now. The installed library is 49 MB
with it, where it was 30 MB.

## Test environments

- Local: CentOS Linux 8 (x86_64), R 4.6.0, rustc 1.97.1. `R CMD build` and
  `R CMD check --as-cran` of the vendored package in a network namespace that has no
  network.
- Local: R 4.2.3 and R 4.5.3, the oldest allowed version of every dependency, the C locale
  and a Latin-1 one, `options(OutDec = ",")`, AddressSanitizer and
  UndefinedBehaviorSanitizer, and valgrind over the whole test suite.
- GitHub Actions: ubuntu-latest (R release, R-devel and R oldrel-1), macos-latest and
  windows-latest (R release), and Windows on ARM.
- GitHub Actions: the vendored package, built and checked without a network on
  ubuntu-latest, macos-latest and windows-latest, as CRAN does it. (I wrote the same about
  0.3.0. That job had in fact downloaded its crates, because `NOT_CRAN` was set there. Now it
  verifies that the archive was used.)
- GitHub Actions: rustc 1.88.0, the version that `SystemRequirements` names, compiles
  every crate.
- Local and GitHub Actions: Alpine Linux 3.24, whose C library is musl, from the vendored
  sources and with the whole test suite.
- Apache Spark, PyIceberg and DuckDB read what the package writes, and the package reads
  what they write, among these several thousand tables made at random.

There are 743 tests with about 12,000 expectations. On CRAN half of these run, in one minute
here. Tests that try every combination or random ones, and those that start a server or more
than one process, are left out there. Every feature is still gone through.

## R CMD check results

0 errors | 0 warnings | 1 note

The note is the CRAN incoming feasibility check, for the size of the tarball.

`R CMD check` also reports the installed size, 50.9 MB, of which 48.6 MB are `libs`: one
shared object with Iceberg's Rust implementation and the readers and writers for Parquet
and Avro.

## Notes for the reviewer

**Rust.** The package follows "Using Rust in CRAN packages".

- The crates are in `src/rust/vendor.tar.xz`. `configure` passes `--offline` and `-j 2` to
  Cargo, `CARGO_HOME` is inside the build directory, and both are removed afterwards.
- `LICENSE.note` lists the authors, the repository and the licence of all 502 crates, and is
  made from the vendored sources themselves. All licences are permissive. Apache-2.0 is the
  strictest, which is why the package is under GPL (>= 3).
- `iceberg-rust` is a modified copy: its development branch of 2026-12-24 with fixes that
  are on their way there or that only this package needs. Each changed file says so at its
  top, as section 4(b) of the Apache License asks, `inst/NOTICE` says it for the package, and
  `DEVELOPMENT.md` in the repository lists the changes. The copy is in the archive like every
  other crate, so an installation never needs GitHub.
- `rustc >= 1.88` is a measured minimum. `iceberg-rust` itself declares 1.95 as a matter of
  policy and needs nothing that is newer than 1.88. Cargo takes such a declaration for an
  error, so `src/Makevars` passes `--ignore-rust-version`, and `tools/msrv.R` compares
  the compiler with `SystemRequirements` before the build starts.

**Offline.** No example, test or vignette contacts a server or needs credentials. Tables
for them are made in `tempdir()` when they are needed, since Iceberg records absolute
paths and a table that came with the package would not open.

**Credentials** are read from environment variables. They cannot be passed as arguments, are
never printed, and error messages name the setting and not its value.

**Trademark.** Apache, Apache Iceberg and Iceberg are trademarks of The Apache Software
Foundation. The package is called `icebergr`, and `DESCRIPTION`, `inst/NOTICE` and the
documentation say that it is an independent community package that the foundation neither
maintains nor endorses.

## Downstream dependencies

None: no package on CRAN depends on `icebergr`, imports or suggests it.
