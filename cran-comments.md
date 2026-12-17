# cran-comments.md

## This is an update

`icebergr` 0.2.0 has been on CRAN since 2026-10-12. This is 0.3.0.

**It turns the package from a careful reader into a complete client**, and
fixes faults a 0.2.0 user can hit today. It adds no hard dependency (`utils`,
a base package, is now imported; `blob`, `hms`, `tidyselect` and `webfakes` are
new in Suggests), and builds on `iceberg-rust` 0.11.0, released 2026-11-03.

New: partitioned tables (created from R, appended to with partition values
computed per row), a `directory` catalog for local and shared-filesystem
warehouses with atomic commits, catalog and namespace management, metadata-only
table maintenance (properties, adding and dropping columns, snapshot expiry,
sort order, format upgrade), branch and tag reads, metadata tables (files with
column statistics, manifests, the metadata log), Arrow streams out, batch-wise
processing, and lazy dplyr verbs. 18 exported functions are new; none was
removed.

The faults fixed, each with a test that fails without its fix:

* A REST catalog whose warehouse is a name, the common case, could list tables
  but not open any of them with the default storage setting.
* Decimals above 15 significant digits lost precision without a word; they can
  now be read exactly, and the first rounding in a session says so.
* Two processes appending to one local table each committed the same version,
  and one append was lost although both reported success.
* `uuid` and `fixed` columns could not be read at all, a `POSIXlt` column was
  written as a struct of its components, and an `hms` column could not create a
  table.
* An append buffered its whole input and left its data files behind when it
  failed part way; it now streams and removes what it wrote.
* Several faults inherited from `iceberg-rust` 0.10 and fixed in 0.11, the
  worst being rows with a null equality-delete key dropped from merge-on-read
  tables, and `thrift` 0.17 (CVE-2026-43868) no longer in the build.

### On the timing of this submission

0.2.0 was published on 2026-10-12, so this follows it by two months, at the
interval CRAN policy asks for.

### Size

The tarball is 12,037,529 bytes, against 11,730,910 for 0.2.0 as CRAN has it: **306,619 bytes larger**. Of the
difference, `vendor.tar.xz` accounts for 213,580 bytes (11,474,752 against
11,261,172): `iceberg-rust` 0.11's own crate is larger than 0.10's (table
encryption, the Variant type and more metadata tables arrived with it), and it
brings one small proc-macro crate; no other dependency subtree arrived, and the
compiled set grew from 270 to 273 crates. The remaining 93,039 bytes are this
release's code, tests and vignettes.

This remains above CRAN's 10 MB guideline, for the reasons accepted at 0.1.0 and
restated under "The size request" below. Object storage (S3, Google Cloud
Storage, Azure) was deliberately kept *out* of the CRAN build so as not to grow
it further: those backends would add several MB of vendored sources, so they are
compiled into the r-universe binaries instead, where the builders have network
access, and are available from source with an environment variable. CI fails
the build if the tarball grows past a ceiling.

## Test environments

- Local: CentOS Linux 8 (x86_64), R 4.6.0, rustc 1.97.1: `R CMD build` and
  `R CMD check --as-cran` on a vendored, offline build, the same path a CRAN
  build takes. 1,303 test expectations pass.
- Local: every dependency type-checked with **rustc 1.88.0**, the declared
  floor, and with 1.91.0, the oldest toolchain a CRAN builder reports.
- GitHub Actions: ubuntu-latest (R release, R-devel and R oldrel-1),
  macos-latest (R release), windows-latest (R release), building against
  crates.io.
- GitHub Actions: the r-universe feature build (S3, GCS and Azure compiled in)
  on all three platforms, which CRAN never compiles.
- GitHub Actions: one job vendors every dependency and publishes the resulting
  `vendor.tar.xz`, and a three-platform matrix (ubuntu-latest, macos-latest and
  windows-latest) then builds and checks **that same archive** with no network
  access at all, reproducing the CRAN build path. Extended to macOS and Windows
  because the reductions described below prune crates that only those two
  platforms compile, and Linux alone cannot show that to be safe.
- GitHub Actions: a job that reads the floor out of `SystemRequirements` and
  type-checks the whole tree on exactly that toolchain, rustc 1.88.0, so the
  declared minimum cannot drift without CI going red. Every job above passed on
  the submitted tree, both windows-latest jobs included.

## R CMD check results

0 errors | 0 warnings | 1 note

The note is CRAN incoming feasibility, for the size of the tarball, which is
addressed under "Size" above.

On the local machine the result is 1 warning and 2 notes, and beyond the
incoming-feasibility note neither is a property of the package: each is a tool
that is not installed there. `checking top-level files` wants `checkbashisms`
(the package's own shell scripts are `configure` and `configure.win`, both two
lines and both POSIX), and `checking HTML version of manual` wants `tidy`. The
PDF manual checks cleanly. The GitHub Actions runners have the full set, and the
numbers above are from there.

Check also reports the installed size, essentially all of it `libs`: one
statically linked Rust library of about 28 MB, holding Apache Iceberg's Rust
implementation, the Arrow and Parquet columnar readers, and an Avro reader for
Iceberg manifests.

The figure `R CMD check` prints for it is worth reading loosely. It is a `du`
reading, so on a filesystem that compresses, as the one these numbers were
taken on does, it understates the library: three runs here reported 27.5 Mb,
24.0 Mb and 24.1 Mb, and the last two produced a byte-identical 28,743,200-byte
`.so`. Expect your own number to differ from any of them for that reason rather
than because the build did.

## What the package is

`icebergr` is a client for Apache Iceberg, the open table format: it works with
Iceberg's catalogs, snapshots, schemas and scan plans directly, rather than
through a query engine such as DuckDB. The package binds `iceberg-rust`, the
Apache-governed Rust implementation, via `extendr`.

## Notes for the reviewer

### Rust is required, and the vendored sources are large

`SystemRequirements` declares `Cargo (Rust's package manager), rustc >= 1.92, xz`.

The package follows "Using Rust in CRAN packages" in full:

- All Rust dependencies are vendored in `src/rust/vendor.tar.xz`, compressed with
  xz.
- The build never accesses the network. `configure` passes `--offline` to cargo
  whenever the vendored archive is present, `NOT_CRAN` is unset and no optional
  Cargo feature has been requested; see the size request below for why the last
  condition is now there.
- Cargo's parallelism is pinned with `-j 2`, since it would otherwise default to
  the number of logical CPUs.
- `CARGO_HOME` is confined to the build directory and removed afterwards.
- Authorship, repository and licence for every vendored crate are recorded in
  `LICENSE.note`, generated from the vendor tree itself so the inventory
  describes exactly what ships.
- Every one of those 471 crates is under a permissive licence, and none states no
  licence at all: MIT, Apache-2.0, BSD-2/3-Clause, ISC, Zlib, 0BSD, Unlicense,
  CC0-1.0, MIT-0, BSL-1.0, Unicode-3.0, Apache-2.0 WITH LLVM-exception, and
  CDLA-Permissive-2.0 for one crate that carries CA root *data* rather than code.
  Nothing bundled is copyleft. Apache-2.0 is the strictest of the set, and it is
  the reason the package is GPL (>= 3) rather than GPL (>= 2); see `inst/NOTICE`.
- `inst/NOTICE` carries the Apache-2.0 attribution and trademark notice for the
  bundled Apache Iceberg Rust code.

#### The size request, as answered at 0.1.0

Kept here because it is the basis on which 0.1.0 was accepted, and 0.3.0 does not
change it: the same stages now prune 471 crates, of which 273 are compiled, and
the reasons the tarball has grown since are given under "Size" above. The
figures below are 0.1.0's.

At 0.1.0 you asked me to bring the tarball under 10 MB, and to explain the Rust
crates if they really were all needed. Both, in that order.

**At 0.1.0 the tarball came to 11,170,566 bytes, down from 33,048,416: a 2.96x
reduction.** All of it came out of `tools/vendor.R`, which now reduces the vendor
tree before compressing it rather than only compressing it. Uncompressed, stage
by stage:

| | uncompressed |
| --- | --- |
| what `cargo vendor` writes | 442 crates, 373.8 MB |
| less tests, examples, benchmarks, fuzz targets, CI config, fixtures | -27.4 MB |
| less changelogs, each crate's own `Cargo.lock`, the `Cargo.toml.orig` copy | -9.7 MB |
| less `#[cfg(test)]` modules inside `src/`, `cargo-public-api` snapshots | -1.3 MB |
| less `windows-sys` bindings behind features nothing enables (219 of its 246 API modules) | -14.1 MB |
| less the 172 crates that no build on any platform R runs on compiles | -221.5 MB |
| shipped | 442 crates, 97.3 MB, compressing to 10.46 MB (10,970,960 bytes) |

That last row corrects something I got wrong in the previous submission. I wrote
there that the crates cargo vendors but never compiles "cannot be pruned,
because cargo resolves the whole lock graph before it selects features or
filters targets". The premise is right (an offline build really does fail with
`no matching package named ...` if a locked package is absent from the directory
source), but the conclusion was not. Cargo needs to *find* those packages; it
never reads them. They now ship as their `Cargo.toml`, their licence files and
an empty `lib.rs`: 172 crates in 0.5 MB rather than 222 MB. `aws-lc-sys` is the
clearest case. It is 63 MB of BoringSSL, it was the largest single item in the
previous tarball, and it is reachable only through the opt-in `glue` Cargo
feature, so no CRAN build has ever compiled a line of it.

Two consequences worth stating plainly:

- The archive now covers the **default** build only. A user who opts into the S3
  or AWS Glue backend with `ICEBERGR_CARGO_FEATURES` gets those roughly hundred
  extra crates from crates.io instead, because cargo replaces the crates.io
  source wholesale when a directory source is configured and so cannot fetch
  just the missing few. `tools/config.R` detects that case, does not unpack the
  archive, does not pass `--offline`, and says so. A default install, the only
  kind CRAN performs, still touches the network at no point.
- Every stage is derived from what cargo itself reports rather than from a
  hand-maintained list: `cargo tree --target ... -e normal,build` for the
  compiled set, `cargo tree -f "{p} :: {f}"` for which `windows-sys` features
  are on. A dependency update therefore cannot silently make the pruning wrong.
  `tools/vendor.R` also checks the result twice before writing the archive, with
  `cargo metadata --offline --locked` against the pruned tree and with a scan
  for markdown that a compiled crate pulls into its rustdoc via `include_str!`.
  Both checks exist because both caught a real mistake while I was writing this.

**On whether the remaining 10.46 MB is all needed: it is 270 crates of source,
every one of which is compiled into the shared object, and there is no longer
anything in it that dominates.** Compressed individually, the ten largest are
`ring` 0.89 MB, `parquet` 0.51, `brotli` 0.48, `tokio` 0.44, `zstd-sys` 0.43,
`regex-automata` 0.38, `iceberg` 0.37, `libc` 0.37, `windows-sys` 0.35 and
`rustls` 0.25: 4.45 MB in total. The other 432 directories average 22 KB each.

The shape of that list is the explanation. Apache Iceberg's data path is Arrow
and Parquet and its metadata path is Avro, so the `iceberg` crate depends
unconditionally on twelve `arrow-*` crates, `parquet`, `apache-avro` and the
compression codecs those two require; a REST catalog is HTTPS, so it also
depends on `tokio`, `hyper`, `reqwest`, `rustls` and `ring`. `iceberg` declares
`[features] default = []` and has no optional dependencies at all, so there is
no feature configuration that removes any of it, and 264 of the 270 are compiled
on a single machine; the extra six are the macOS and Windows system bindings.

**For scale.** `arcgisgeocode` is on CRAN today at **13 MB**, with the same
`SystemRequirements` profile as this package (`Cargo (Rust's package manager),
rustc, xz`) and no data in it, so its size is vendored Rust and nothing else.
Checked against the current listing in `src/contrib/` rather than remembered:
`arcgisgeocode_0.4.0.tar.gz`, 13M, and `prqlr_0.10.1.tar.gz` at 9.0M is the next
one down. At 10.65 MiB then, and 10.89 MiB now, this package is smaller than an
exception already granted for exactly this reason, which was the main ground on
which I asked.

**On the separate-package suggestion.** You mentioned that data can go in a
separate package that is only infrequently updated. This package ships no data at
all (outside `vendor.tar.xz` the whole tarball is 199,606 bytes), so that route
does not apply literally, but the analogous move does exist and I want to be
straight about it rather than leave it unaddressed: a companion package
containing nothing but the vendored archive and a function returning its path,
with this package's `configure` locating it.

It would not get either package under 10 MB, since the companion would be the
same 10.46 MB and would need the same exception. What it would do is answer what
I take to be the underlying concern. The bulk changes only when `iceberg-rust`
does, which is a few times a year, whereas this package will see the ordinary
rate of bug-fix releases; splitting them would mean the frequently-updated
package is ~200 KB and your mirrors carry the 10 MB rarely instead of on every
release.

I have not done it because it makes an installation depend on a second package
being present at *build* time, which is unusual enough that I would rather not
invent it unilaterally, and because it is your infrastructure the trade-off is
about. If you would prefer that shape, say so and I will restructure it; if the
exception is simpler for you, this submission is that.

One further reduction of about 0.6 MB does exist and I have not taken it.
Parquet supports Brotli as a column codec, and `brotli` plus
`brotli-decompressor` are 6.2 MB of source and 0.62 MB of the archive. Setting
`default-features = false` on our own `parquet` dependency does not remove it:
`iceberg` depends on it with default features on, and cargo unions features
across the graph rather than intersecting them, so the only way to drop Brotli
is to override a feature inside the bundled `iceberg` manifest: a modification
to a third-party crate, in exchange for not being able to read
Brotli-compressed Parquet data files. That seemed the wrong trade to make
silently, but it is available if you would rather have the 0.6 MB than the
codec.

That was the request 0.1.0 was accepted on: 10.65 MiB rather than the 31.52 MiB
of the submission before it (33,048,416 bytes; the units are MiB throughout
this section, since `du` and the check's byte count disagree by 5% and mixing
them is how a 21 KB delta once read as 1.55 MB). 0.2.0 stands at 11.18
MiB, the difference being built vignettes, dependency updates and the musl fix,
so I am not asking for anything further here. If the figure should stop growing
at some particular number, I would value knowing it:
CI now fails the build when the tarball passes a ceiling, and that ceiling is a
constant I can set to whatever you name.

### Rust version

`SystemRequirements` declares rustc >= 1.88. That is a measured floor: the
complete vendored tree was built offline with rustc 1.88.0 and the full test
suite run against the result, and a CI job type-checks the tree on exactly the
version `SystemRequirements` names. It is also tight: on 1.87 the package's own
code, and `icu_locale_core`, use `let` chains, which 1.88 stabilised.

0.1.0 declared 1.92, the version `00install.out` reported from the Windows farm
at the time, and the r-oldrel-macos-arm64 builder's 1.91.1 is below that, which
is the ERROR on 0.1.0's check page. 1.88 covers every toolchain the CRAN builders
have reported.

What went wrong at the first submission of 0.1.0 is worth restating, because the
number declared then was not a compiler requirement at all. `iceberg-rust`
declares its `rust-version` under a rolling-MSRV policy that bumps it on most
releases whether or not the code needs it: 0.11.0 declares 1.95 (its changelog
calls the bump policy, done at release time), `fastnum` declares 1.94, and the
AWS crates behind the optional `glue` feature declare 1.94.1. None of them uses
a language or library feature newer than 1.88: every dependency was
type-checked on 1.88.0 and on 1.91.0 before this submission. One dependency
does need more: `uuid` 1.27 uses a `const fn` that 1.88 does not have, so the
package holds `uuid` below 1.27, and says why in `Cargo.toml`.

Two things carry the measurement over to Windows and macOS, which I have no
1.88 machines to check directly. None of the four 1.94-declaring crates contains
any platform-specific code (no `cfg(windows)` or `cfg(target_os = ...)` in their
sources), so they have no platform-gated path a Linux build would have skipped.
And the seven crates a default build compiles only on macOS or Windows, from
`windows-sys` to `security-framework`, declare 1.85 at most.

Cargo, however, treats a *dependency's* `rust-version` as a hard error rather
than a warning:

    error: rustc 1.92.0 is not supported by the following packages:
      fastnum@0.7.5 requires rustc 1.94
      iceberg@0.11.0 requires rustc 1.95
      iceberg-catalog-rest@0.11.0 requires rustc 1.95

so the build stops at resolution, before rustc ever sees the code. `src/Makevars`
and `src/Makevars.win` therefore pass `--ignore-rust-version`, which is cargo's
documented opt-in for precisely this case and has been respected since Cargo
1.56, the same release that began enforcing the field, so no toolchain can
enforce the declaration without also accepting the flag. The declarations
themselves are left exactly as upstream ships them: the vendored sources are
unmodified, and `tools/vendor.R` needs no patch step.

That leaves `tools/msrv.R`, run from `configure`, as the single version gate. It
reads the floor from `SystemRequirements` so `DESCRIPTION` stays the source of
truth, and fails early with a message naming both the required and the installed
version rather than failing partway through a compile. `DEVELOPMENT.md` records
that it may only be raised after building and testing on the new value.

The optional backends are compiled on every CI run with clippy, on the current
stable toolchain; the floor is measured on the default build, which is the only
one CRAN compiles.

### Examples, tests and vignettes are fully offline

No example, test or vignette contacts a network service, a catalog server, or
requires credentials. `icebergr_example_table()` builds a real Iceberg table in
`tempdir()` on the local filesystem, and everything else runs against tables
built the same way. The tests that serve a mock REST catalog on a loopback port,
or start several R processes to append concurrently, are skipped on CRAN.

The table is generated rather than shipped in `inst/` because Iceberg records
absolute paths in its table metadata and inside its Avro manifests, so a
pre-built table would not resolve once installed to a different location.

### Credentials

Credentials for remote catalogs are read only from environment variables. They
are never accepted as function arguments, never printed by any `print()` method,
and error messages report configuration *keys* only, never values.

### Trademark

Apache, Apache Iceberg and Iceberg are trademarks of The Apache Software
Foundation. The package is named `icebergr`, not `iceberg`, and `inst/NOTICE`,
`DESCRIPTION` and the documentation each state that this is an independent
community package with no ASF affiliation or endorsement. Uses of the mark in the
Title and Description are nominative, identifying the format the package reads
and writes.

## Downstream dependencies

None. Nothing on CRAN depends on `icebergr`, so this update cannot break a
reverse dependency.
