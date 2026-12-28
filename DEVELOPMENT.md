# Developing icebergr

Notes for maintaining an R package with a Rust core. If your other
packages are pure R, the unfamiliar part here is not the Rust but the
build system, and it is worth understanding before the first thing goes
wrong.

## Setting up

``` sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustup update stable
rustc --version   # must be >= 1.88
```

That is the whole toolchain. `cargo` fetches and compiles dependencies
itself; it does not need a system package manager.

R side:

``` r

install.packages(c("nanoarrow", "rlang", "tibble", "testthat", "devtools"))
```

## Day-to-day loop

**Set `DEBUG=true` while iterating on the Rust.** It builds the debug
profile and keeps `src/rust/target/`, so a rebuild compiles only what
changed. It implies `NOT_CRAN`, which lets cargo use the network:

``` sh
DEBUG=true R CMD INSTALL --preclean .
```

or from R:

``` r

Sys.setenv(DEBUG = "true")
devtools::load_all()
devtools::test()
```

`NOT_CRAN=true` on its own is not enough to make rebuilds cheap. It lets
cargo use the network and every core, but still builds the release
profile and deletes `src/rust/target/` afterwards, so each build
compiles from scratch. For every kind of build, `CARGO_HOME` points
inside the build tree and is removed at the end, so crates are fetched
again each time the network is in use.

Without either, every build is treated as a CRAN build: release, `-j 2`,
cleaned afterwards, offline whenever `src/rust/vendor.tar.xz` is
present, and slow. Do that deliberately before a release, not while
iterating. A debug build is not fit for `R CMD check`, which reports the
C that build scripts generate and the unoptimised library’s references
to `exit` and `abort`.

The first build compiles 307 crates and takes a while: several minutes
on a workstation, ten or more on two cores.

## How the build actually works

    R CMD INSTALL
      └─ configure                       (must be executable: check `git ls-files -s configure`)
          └─ Rscript tools/config.R
              ├─ tools/msrv.R            checks rustc exists and is new enough
              └─ writes src/Makevars     from src/Makevars.in, substituting:
                                           @CRAN_FLAGS@   -j 2 --offline, or empty
                                           @FEATURES@     --features ..., from
                                                          ICEBERGR_CARGO_FEATURES
                                           @PROFILE@      --release, or empty
                                           @LIBDIR@       release, or debug
                                           @CLEAN_TARGET@ what to delete afterwards
      └─ make -f src/Makevars
          └─ cargo build --lib           produces libicebergr.a
          └─ links src/entrypoint.c      forwards R_init_icebergr into Rust

Two things about that chain trip people up:

- `src/Makevars` and `src/Makevars.win` are **generated**. Never edit
  them; edit the `.in` templates. They are gitignored and
  `.Rbuildignore`d for that reason.
- `src/entrypoint.c` exists so the linker does not discard the static
  library as unreachable. Without it the package compiles and then fails
  to load with a missing-symbol error. If you rename the package,
  `R_init_<pkg>` in `entrypoint.c`, `src/icebergr-win.def` and
  `useDynLib` in `NAMESPACE` all have to change together.

## Adding a binding

Five places, in order. Missing any one of them produces a confusing
failure rather than a clear error.

1.  **Write the Rust function** in the relevant `src/rust/src/*.rs`,
    marked `#[extendr]`.
2.  **Register it** in that file’s `extendr_module! { }` block.
3.  **Declare the R wrapper** in `R/extendr-wrappers.R`, by hand, as
    `rust(.Call(wrap__<fn_name>, ...))`. A binding returns its error as
    a value, and `rust()` raises it, so a wrapper without it hands the
    error to its caller as if it were a result. `rextendr::document()`
    writes the file without `rust()`: do not use it here.
4.  **Write the user-facing R function** that validates arguments and
    calls it. Keep the Rust side thin: argument checking, tibble
    construction and error messages are all easier to write, read and
    test in R. **A function that changes a table** makes its commit
    through `commit()` in `commit.rs` and calls the binding inside
    `committed()`, from `R/commit.R`: the first finds out what became of
    a commit whose answer was lost, and the second guards `memory`
    tables that another process changes too.
5.  **Export it** with roxygen’s `@export`, then `devtools::document()`.

Names must match exactly across steps 1 to 3. A typo shows up as
`object 'wrap__rs_whatever' not found`, and a wrong *argument count*
shows up as `Incorrect number of arguments (n), expecting m` on every
call, which is easy to introduce where step 3 is done by hand.

Neither mistake needs a build to catch. This checks all three lists
agree, and that every wrapper’s arity matches its Rust signature:

``` sh
python3 - <<'PY'
import re, glob
src = "\n".join(open(f).read() for f in sorted(glob.glob("src/rust/src/*.rs")))
def arity(after):                      # count top-level params from just past "("
    d, n, cur = 1, 0, ""
    for c in src[after:]:
        if c in "([<{": d += 1
        elif c in ")]>}":
            d -= 1
            if not d: break
        if d == 1 and c == ",":        # rustfmt's trailing comma is not a parameter
            n += bool(cur.strip()); cur = ""
        else:
            cur += c
    return n + bool(cur.strip())
rust = {m.group(1): arity(m.end()) for m in re.finditer(
    r"#\[extendr\][^\n]*\n(?:\s*#\[[^\]]*\]\s*\n)*\s*fn\s+(rs_[a-z_0-9]+)\s*\(", src)}
mod = set(re.findall(r"fn\s+(rs_[a-z_0-9]+);", src))
w = open("R/extendr-wrappers.R").read()
rw = {m.group(1): len([a for a in m.group(2).split(",") if a.strip()])
      for m in re.finditer(r"^(rs_[a-z_0-9]+)\s*<-\s*function\((.*?)\)\s*(?:\{|rust\(|\.)", w, re.S|re.M)}
print("not registered:", sorted(set(rust) - mod) or "ok")
print("no R wrapper  :", sorted(mod - set(rw)) or "ok")
print("arity mismatch:", [(n, rust[n], rw[n]) for n in rust if n in rw and rust[n] != rw[n]] or "ok")
PY
```

## Checking the Rust without R

Much faster than a full `R CMD check`, and it catches most mistakes:

``` sh
cargo fmt   --manifest-path src/rust/Cargo.toml
cargo check --manifest-path src/rust/Cargo.toml --all-targets
cargo clippy --manifest-path src/rust/Cargo.toml -- -D warnings
LD_LIBRARY_PATH="$(R RHOME)/lib" \
  cargo test --manifest-path src/rust/Cargo.toml --lib
```

`cargo check` type-checks without linking, so it does not need libR. Run
it before `R CMD INSTALL`: a type error found in 30 seconds beats one
found after a ten-minute build.

`cargo test` is for the pure-Rust helpers whose inputs are awkward to
reach from R, anything taking a path or a file name in particular. It
earns its place: `metadata_name_is_committable()` split a path on `/`
only, which refused every append on Windows and passed on every other
platform, so a single OS’s R tests were the only thing standing between
that and a release. Note that `cargo check --all-targets` compiles
`#[cfg(test)]` code without running it, which is not the same thing.

Nothing in these tests may **call into R**, since there is no R session
under a test binary, but they may use `extendr`’s own types, and
`predicate.rs`’s do: `datum()` returns `RResult`, and what is worth
pinning about it is that a bound past `i64::MAX` is refused rather than
clamped. That is why the command above sets `LD_LIBRARY_PATH`.
`cargo test` builds a binary, that binary links libR (`readelf -d` shows
`NEEDED libR.so` and no RPATH), and nothing puts R’s library directory
on the loader path for a bare process the way `R CMD ...` does. Without
it the harness dies before the first test with

    error while loading shared libraries: libR.so: cannot open shared object file

## Tests that need more than R

`tests/testthat` runs everywhere, and what needs another program skips
itself unless an environment variable says where that program is. The
`engines` job in `.github/workflows/R-CMD-check.yaml` has all of them,
and a skipped test fails there.

| Test file | What it checks | Needs |
|----|----|----|
| `test-engines.R` | icebergr reads tables of every shape that Spark and PyIceberg write, and changes their rows | `ICEBERGR_TEST_ENGINES`, the directory that `tests/engines/pyiceberg_tables.py` and `spark_tables.py` filled |
| `test-engines-read.R` | DuckDB, PyIceberg and Spark read what icebergr wrote | `ICEBERGR_TEST_PYTHON` and `ICEBERGR_TEST_SPARK_JAR` |
| `test-rest-server.R` | Apache’s own REST server takes every change | `ICEBERGR_TEST_REST_URI`, with a warehouse on this computer |
| `test-object-storage.R` | S3 and Glue, on a server such as moto | `ICEBERGR_TEST_S3_ENDPOINT`, with a bucket called `icebergr`, and a build with `glue` |
| `test-faults.R` | Lost answers, full disks, wrong clocks and the user’s Ctrl-C | `ICEBERGR_TEST_FAULTS`, the path of `tests/faults`, on Linux with a C compiler and Python |

`tests/testthat/parquet` has small Parquet files as programs without
Iceberg write them, for `test-add-files.R`.
`tests/engines/parquet_files.py` made them, and the `engines` job runs
it again with the pyarrow and the DuckDB of the day.

CRAN asks for checks that take little time, and for no more than two
processes at once. `skip_on_cran()` is therefore the first line of a
test that tries every combination or random ones, or that starts several
processes. What is left takes about a minute, and still goes through
every feature. `NOT_CRAN=false` runs the tests as CRAN does.

The servers in `tests/faults` listen on the loopback interface, and each
explains itself in its first lines. The three C files there are
preloaded in front of the C library: one loses the answer of `link()` as
NFS can, one fills the disk, and one moves the clock.

## Looking for memory errors

No CI job does this, so run all four before a release. Before 0.4.0 none
had anything to report, neither for the suite nor, with the first two,
for the tests with S3, Glue and a REST server.

**The address and undefined-behaviour sanitizers**, for the Rust and the
C at once. Build the library with a nightly compiler:

``` sh
export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
export RUSTFLAGS="-Zsanitizer=address -Cdebug-assertions=on"
export CFLAGS_x86_64_unknown_linux_gnu="-fsanitize=address -fno-omit-frame-pointer"
cargo +nightly build --release --lib --ignore-rust-version \
  --target x86_64-unknown-linux-gnu --manifest-path src/rust/Cargo.toml
```

Then take a copy of the package without `configure`, give it this
`src/Makevars`, and install it with `R CMD INSTALL --no-configure`:

``` make
PKG_CFLAGS = -fsanitize=address,undefined -fno-sanitize-recover=undefined
PKG_LIBS = -Lrust/target/x86_64-unknown-linux-gnu/release -licebergr -fsanitize=address,undefined
```

Install nanoarrow with the same flags, from a file that
`R_MAKEVARS_USER` names, because the data passes through its C. R itself
is not instrumented, so the sanitizers have to be loaded first:

``` sh
LD_PRELOAD="$(gcc -print-file-name=libasan.so):$(gcc -print-file-name=libubsan.so)" \
  ASAN_OPTIONS=detect_leaks=0:detect_odr_violation=0 \
  NOT_CRAN=true Rscript -e 'testthat::test_local(load_package = "installed")'
```

**valgrind**, which also sees memory that is read before anything was
written to it. Any build will do. Each step takes some thirty times as
long, so the package gets more time for it:

``` sh
ICEBERGR_TIMEOUT_SECONDS=3000 NOT_CRAN=true R -d "valgrind --error-limit=no" \
  --no-echo -e 'testthat::test_local(load_package = "installed")'
```

**A garbage collection at every allocation**, for R objects that the
Rust still uses and has not protected. Only the native calls get it,
48,000 of them in the suite as CRAN runs it, or it would take days. It
takes an hour, and five minutes with a process for each test file:

``` r

library(icebergr)
ns <- asNamespace("icebergr")
tortured <- new.env(parent = ns)
tortured$.Call <- function(...) {
  gctorture(TRUE)
  on.exit(gctorture(FALSE))
  base::.Call(...)
}
for (name in grep("^rs_", ls(ns), value = TRUE)) {
  f <- ns[[name]]
  environment(f) <- tortured
  unlockBinding(name, ns)
  assign(name, f, ns)
}
testthat::test_local(load_package = "installed")
```

**Constants that native code changes.** R looks for them itself, and
CRAN calls the check `rcnst`. It takes three minutes, where the same
tests take one without it:

``` sh
R_COMPILE_PKGS=1 R_JIT_STRATEGY=4 R_CHECK_CONSTANTS=5 NOT_CRAN=false \
  Rscript -e 'testthat::test_local(load_package = "installed")'
```

## Optional features

`s3`, `gcs`, `azure` and `glue` (which implies `s3`) are opt-in through
`ICEBERGR_CARGO_FEATURES`. `tools/config.R` turns on `s3,gcs,azure` by
itself when `MY_UNIVERSE` is set and both crates.io and GitHub answer,
so the r-universe binaries reach object storage;
`ICEBERGR_NO_UNIVERSE_FEATURES=true` opts out. The vendored archive
covers the default build only, so any feature build needs the network.

Off by default, because each substantially enlarges the dependency tree:

``` sh
ICEBERGR_CARGO_FEATURES=s3   NOT_CRAN=true R CMD INSTALL --preclean .
ICEBERGR_CARGO_FEATURES=glue NOT_CRAN=true R CMD INSTALL --preclean .
```

`icebergr_spec_support()$cargo_features` reports what a given install
has. Code paths that need an absent feature raise an informative error
rather than failing at link time; see `errors::not_compiled_in`.

## The `iceberg-rust` this package builds on

`src/rust/Cargo.toml` pins a revision of a fork, not a release:

<https://github.com/PursuitOfDataScience/iceberg-rust>

Its branch `icebergr-0.4` is upstream’s `main` at `8fde49e2`, 327
commits after 0.11.0, with the commits below on top. 0.11.0 returns
wrong rows for tables that another engine has evolved, `main` does not,
and `main` has not been released. Each commit names the pull request it
comes from, and is written so that it can go as soon as upstream has it.

| Commit | What it does | Upstream |
|----|----|----|
| `89ac8c46` | Matches a file’s columns by field id even where the names line up, so renamed and swapped columns keep their own values | issue \#3475 |
| `b8797356` | Makes `TableCommit::builder()` public, which is how icebergr commits what `Transaction` has no action for |  |
| `30cd06d4` | Measures `truncate` in characters, not bytes, when a filter is turned into a partition filter | \#3955 |
| `24a94065` | Refuses to commit to a table that was dropped and created again | \#4035 |
| `3fb3ecc0` | Adds the overwrite action | \#3300 |
| `7be2cb2e` | Reads specs with two fields on one time column, or a field named after a column | \#3972 |
| `33b5bf4c` | Refuses to read what the catalog restricts and iceberg-rust cannot enforce | \#3989 |
| `5144e07b` | Uses the namespace separator a REST server asks for | \#3802 |
| `224f0a51`, `57bf1332` | Describe a Parquet file that is there already as a data file, from its footer alone, for registering existing files |  |
| `8ca04853` | Filters on a `time` column | \#3448 |
| `1663c778` | Reads a `uuid` partition column whose value is only in the metadata | \#4027 |
| `b5d5deb9` | Escapes partition field names in manifests, as Java does | \#3956 |
| `72a6033a` | Lets a caller read an error’s context, which is where a server’s answer is |  |
| `8a07b688` | Selects a table’s own column where a metadata column has the same name, such as `_file` |  |
| `a93345fb` | Reads and filters timestamps in the unit and zone that a file has, and refuses a file’s column of another type instead of reading it as null | issues \#3616, \#3617 |
| `8ab3e685` | Names the file in every error of reading one, and says when it is not Parquet |  |
| `d098143e` | Says which format version or type in a table’s metadata it does not know |  |
| `be778550` | Gives a file bounds that cover all of its row groups, long text included | \#3537 |
| `fdd4c504` | Changes the properties of a namespace on a REST catalog | \#3937 |
| `ade4a82d` | Writes a date or time outside chrono’s range as a number instead of panicking | \#3871 |
| `c6209496` | The same, in partition paths and in metadata | \#3916 |
| `99a60aa1` | Leaves out the counts of a field inside a list or map, which were of its own and not of its rows | \#3771 |
| `087b295f` | Records on a data file which sort order its rows are in | \#3998 |
| `d8340980` | Opens a `file:` address with a drive letter on Windows |  |
| `ebb246a6` | Gives the error of an equality delete file that cannot be read to every reader that waits for it, instead of panicking |  |
| `3eb62697` | Removes two functions that the commits above leave unused |  |
| `29b3a20d` | Reads a file with very long values in smaller batches, where a batch would hold more text than its offsets can address |  |
| `6419aa7d` | Adds a transaction action for updates that the caller makes, so that a change of the columns and the rows that need it are one commit |  |
| `0680f68d` | Appends and overwrites can commit to a branch other than `main` |  |
| `851f5570` | An overwrite can remove the delete files that apply to no other data file |  |
| `f19dfa88` | An action of the caller’s can look at the table of each attempt, and refuse the commit if the files it was worked out from have changed |  |
| `5eaf37fb` | A file of a scan says whether all of its rows match the filter by its partition alone, and can be read with other columns or without the filter |  |
| `98419ea6` | Lists the manifests of a new snapshot newest first, as Java does; DuckDB goes by the order | \#3970 |
| `cd19c8ac` | Puts small manifests together when a commit goes through the merging producer | \#3978 |
| `9959cd35` | Reads the manifests that a commit looks through at the same time |  |
| `c4342b70` | An overwrite that leaves the rows as they are is recorded as `replace` |  |
| `e0f3856d` | Lists the files under a prefix, which finding the ones that belong to no snapshot takes | \#2754 |
| `cd24288c` | The files of a plan share its filter, so that a plan with many files fits in memory |  |
| `dedfa4cf` | A file of a scan can be split at its row groups, for several threads to read |  |
| `bca6d4d9` | A scan can be told to read no more than so many rows of each file, and only their pages |  |
| `07e7ceec` | A file that a table has twice does not lose the rows that are deleted in only one of its entries |  |
| `bb928f81` | Evaluates `IS NULL` on a required field of a struct that is not there itself | \#3775 |
| `6eb89836` | Filters on fields inside structs | \#2906 |
| `2fd08b03` | Applies equality deletes on fields inside structs |  |
| `61df98fb` | Looks a row and a bound up in a long `IN` instead of comparing them with each value, and skips files by it whatever its length | \#3739 |
| `6181e1c2`, `8b009f77` | A scan can read only the files that given snapshots added, which is how icebergr reads what is new | selects as \#2997 does |
| `40b3adb8` | Tells a client of the read restrictions that a catalog put on a table |  |
| `9d1e6e28` | The REST client repeats harmless requests while the server is busy, as Java’s does |  |
| `a1758034` | Makes the function public that fills a column with one value, for defaults |  |
| `99d1b671` | Reads the manifests of a table with variants, whose bounds are in a form of their own | \#3707 |
| `0f34bd8a`, `e40b1b3b` | Writes variants to Parquet | \#3699 |
| `35001917` | Makes the Parquet schema of a table with variants public, for handing such a table to DuckDB |  |
| `1460bef9` | A file keeps the numbers of its rows when a commit writes its manifest twice |  |
| `7e035cce` | Reads a format version 3 table that was a version 1 table once |  |
| `3ead9377` | Says at the top of each changed file that it was changed, as section 4(b) of the Apache License asks |  |
| `d8b3ee90`, `3a698d61` | Reads the manifests that Java writes of files whose partition column was dropped since, and leaves those alone that still know the value |  |
| `2d9341fb`, `873c60a4` | Writes to a version 1 table whose old partition column was dropped, and lets another column have its name |  |

`src/rust/vendor-config.toml` names the same repository and revision,
because cargo replaces a git source only by an entry that matches it
exactly. `tools/vendor.R` checks that it does.

**Moving to another revision.** Push it to the fork, put it in
`Cargo.toml` (four times) and `vendor-config.toml`, run `cargo update`
for the four crates, and set `AFTER_RELEASE` in `build.rs` if a release
has come out since. A file that is changed for the first time gets the
notice at its top that the others have. **A revision that a CRAN release
was built from is tagged `icebergr-<version>` in the fork and is never
removed**, or that release could no longer be built with its optional
features.

**When upstream releases what is above**, go back to the release on
crates.io: four version numbers in `Cargo.toml`, and no git entry in
`vendor-config.toml`. `tools/config.R` then needs only crates.io to
answer.

## Releasing

``` r
Rscript tools/vendor.R          # needs network; writes vendor.tar.xz + LICENSE.note
```

Then build and check with `NOT_CRAN` **unset**, which exercises the
offline path that a release actually uses:

``` sh
R CMD build .
R CMD check --as-cran icebergr_*.tar.gz
```

CRAN asks for a tarball that the current release of R has built. CI’s
job `vendored offline build (ubuntu-latest)` makes one, checks it, and
keeps it for 90 days:

``` sh
gh run list --workflow R-CMD-check.yaml --branch main --limit 3
gh run download <id> --name source-tarball
```

`tools/vendor.R` also prints the vendored size, which is the number the
CRAN size exemption request rests on. See `FEASIBILITY.md` §8d for what
it is made of and what does and does not reduce it.

**`main` keeps the released version until the next release is
prepared**, with no `.9000` development version. `--as-cran` compares
the version with CRAN’s, so from the day a release is published that
comparison can only report “Insufficient package version”, and the
`vendored offline build` jobs fail on a WARNING. They therefore skip
that one comparison while `DESCRIPTION` names exactly the version CRAN
has. Bump the version before submitting the next release, which brings
the comparison back. The release tag stays on the commit CRAN was sent.

**On an `iceberg-rust` or `arrow` bump, the versions
[`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
reports take care of themselves:** `src/rust/build.rs` reads both out of
`Cargo.lock` at build time. The prose does not. The `reason` strings in
`feature_matrix()`, the vignettes and the comments say what iceberg-rust
can and cannot do, so check every one of those claims again:
`grep -rn 'iceberg-rust'` finds them, and the tests in the table above
notice most of what they do not say. `test-spec-support.R` pins the
version, which is what makes a bump a deliberate act. The rustc floor
has a single source of truth too: `tools/msrv.R` reads it from
`SystemRequirements` in `DESCRIPTION`.

**Updating the Rust dependencies.** Run

``` sh
CARGO_RESOLVER_INCOMPATIBLE_RUST_VERSIONS=allow cargo update --manifest-path src/rust/Cargo.toml
```

not a bare `cargo update`. The floor in `Cargo.toml` sits below what
several dependencies declare, so cargo’s MSRV-aware resolver would
otherwise downgrade `fastnum`, `roaring` and the AWS crates to releases
declaring less, all of which the floor builds anyway. Then check the
floor on the new lock
(`cargo +1.88.0 check --ignore-rust-version --all-targets`, which the
`msrv` CI job also does) and audit it (`cargo audit`). A dependency that
really does need a newer compiler is held back in `Cargo.toml` with a
comment saying why, as `uuid` is, or the floor is raised. **`aes` is
held back in `Cargo.lock` only**, since icebergr does not name it: 0.9.3
needs rustc 1.89, so after every update run

``` sh
cargo update --manifest-path src/rust/Cargo.toml -p aes --precise 0.9.2
```

Re-run `tools/vendor.R` afterwards. It unpacks some 11,000 small files,
which takes minutes on a local disk and most of an hour on a network
filesystem.

**But that value is the floor the package has been *checked* against,
which is not the maximum `rust-version` declared in the tree.**
Conflating the two is what broke the first CRAN submission.
iceberg-rust’s crates declare 1.95 under its rolling-MSRV policy,
`fastnum` 1.94 and the AWS crates behind `glue` 1.94.1, while nothing in
any build uses a language or library feature newer than 1.88. But CRAN’s
Windows farm carried 1.92.0 and its r-oldrel-macos-arm64 builder 1.91.1,
and cargo refuses a build outright when a *dependency* declares more
than the active toolchain, so the install never reached the compiler.
`src/Makevars{,.win}` therefore pass `--ignore-rust-version`, which
makes `tools/msrv.R` the only gate. 0.1.0 declared 1.92 and so failed on
that macOS builder; 0.2.0 measured 1.88, and 1.87 cannot build the `let`
chains this crate uses.

The consequence for maintenance: raise `SystemRequirements` only after
building and running the test suite on the new floor, and lower it
whenever a measurement shows an older toolchain works.

That declared maximum is still worth knowing, since it is what you would
have to satisfy if the flag were ever dropped. Compute it from an
extracted vendor tree:

``` sh
tar xf src/rust/vendor.tar.xz -C /tmp && grep -rhE '^\s*rust-version\s*=' /tmp/vendor/*/Cargo.toml |
  sed -E 's/.*"([0-9.]+)".*/\1/' | sort -uV | tail -1
```

Measure that tree’s size with `find -printf '%s\n'`, not `du`: this
filesystem compresses, so `du -sm` reported 123 MiB for a tree whose
files total 343.9 MiB.

### Pre-submission checklist

Things that need a human, and cannot be done by CI:

Email `trademarks@apache.org` describing the package and the name, and
keep the reply. See `FEASIBILITY.md` §1a: this is the one item that is a
genuine external dependency rather than a task.

Reconfirm the name is free with
[`available.packages()`](https://rdrr.io/r/utils/available.packages.html),
not just against the GitHub CRAN mirror (`FEASIBILITY.md` §6).

Re-read “Using Rust in CRAN packages” and the Repository Policy
directly; both move.

Re-run `Rscript tools/vendor.R` so `vendor.tar.xz` and `LICENSE.note`
match the `Cargo.lock` being shipped, and update the measured figures in
`cran-comments.md`, `NEWS.md` and the README if they have moved.

Run the four checks for memory errors, as above.

Read the current release’s CRAN check page, “Additional issues”
included, and say in `cran-comments.md` what the submission does about
each item. 0.1.0’s failure on Alpine Linux appeared only there. CI has a
job for that now, and none for most of the others.

Fill in the “Test environments” and “R CMD check results” sections of
`cran-comments.md` from the actual submission run.

## Things that will go wrong, and what they mean

| Symptom | Cause |
|----|----|
| `configure: Permission denied` | `configure` lost its executable bit. `git update-index --chmod=+x configure` |
| `object 'wrap__rs_x' not found` | Binding missing from `extendr_module!` or from `R/extendr-wrappers.R` |
| Package installs, then fails to load with a missing symbol | `entrypoint.c` name does not match the package name |
| `UNSUPPORTED RUST VERSION` | `rustup update stable`. The required version comes from `SystemRequirements` in `DESCRIPTION` |
| Undefined references to `ws2_32`, `bcrypt`, `ntdll` on Windows | A crate needs a Windows system library not in `PKG_LIBS`. The `--print=native-static-libs` output in the build log lists the authoritative set |
| `A dynamic link library (DLL) initialization routine failed` when the package loads on Windows | Rust 1.101 or newer with a GNU linker older than 2.44, such as Rtools45’s 2.43.1, and `tools/tls-relocs.R` did not run after the link. That script’s header has the whole story. It can go once Rtools carries binutils 2.44 |
| `error: no matching package named ...` during an offline build | `vendor.tar.xz` is stale. Re-run `tools/vendor.R` |
| Builds are mysteriously slow every time | `NOT_CRAN` is unset, so each build is a cleaned release build |
| Tests hang | A `block_on` was reached from inside the tokio runtime. Every entry point must be called from R’s thread; see `src/rust/src/runtime.rs` |
| `this process was forked from one that had already used icebergr` | A forked child, such as a [`parallel::mclapply()`](https://rdrr.io/r/parallel/mclapply.html) worker, called into icebergr after the parent had started the runtime. Its worker threads do not survive `fork()`, so in 0.1.0 `block_on` in the child waited forever, with no error and no way to interrupt it. `tokio_runtime()` in `runtime.rs` now records the process id that started the runtime and refuses in any other. Forking *before* any call is fine. Rebuilding the runtime in the child is not a fix: every catalog handle holds the parent’s runtime, and its HTTP pool shares sockets with the parent. `check_live_ptr()` cannot catch it, because after a fork the pointer really is valid |
| `No provider set`, or `default HTTP transport is not installed` | A request was made before `http::prepare()` ran |
| `Failed to convert between uuid und iceberg value, invalid character: found \`x\``| Not a data problem. A metadata file whose name is not`-.metadata.json`; the stray character is the first letter of the file name. Iceberg derives the next name from the current one. Test fixtures must use`metadata_file_name()`| |`could not resolve host: github.com`, or`Unable to update <https://github.com/PursuitOfDataScience/iceberg-rust>`, while building | A build that is not offline takes`iceberg-rust`from GitHub as well as the other crates from crates.io. Behind a firewall that allows only crates.io, build from the source package, whose archive holds everything | |`Cannot add redundant partition`| Two time transforms (year, month, day, hour) of one column. Iceberg forbids it, as Java does | |`struct`in a schema |`iceberg::spec::Type`'s own`Display`runs a struct's child types together with no names.`table.rs::type_label()`exists for this; do not replace it with`to_string()`| | Hidden-file NOTE naming a dot-directory | It is in the tarball but not in`.Rbuildignore`. Local tooling state belongs in both that and`.gitignore`| |`tar: corrupted data`then`tar: short read`, on Alpine or another musl system | BusyBox's xz decoder refuses a dictionary over 64 MiB.`tools/vendor.R`compresses with exactly 64 MiB and checks the archive it writes; do not raise it for the few KB it would save | |`Metadata location not under “/metadata” subdirectory`after the data was written | A memory or Glue table registered from a metadata file outside the table's`metadata`directory.`uncommittable_because()`in`write.rs`now refuses it before writing; if it reaches the commit, that check and`MetadataLocation::from_str\` have drifted apart |  |

## Design decisions worth not undoing

- **Snapshot ids are character, not numeric.** Iceberg assigns them as
  random 64-bit integers; R numerics carry 53 bits. A double round trip
  silently selects the wrong snapshot, which is worse than an error.

- **Scan schemas come from the first batch**, not from converting the
  Iceberg schema. A C stream whose schema disagrees with its arrays is
  undefined behaviour in the consumer.

- **Credentials are never function arguments.** They come from
  environment variables, are never printed, and never appear in error
  messages; only property *keys* do. `errors::config_err` exists to
  enforce that.

- **Filters are translated in R, typed in Rust.** `iceberg-rust` has no
  expression parser, so `R/filter.R` emits a JSON predicate tree and
  `src/rust/src/predicate.rs` types each literal from the *column’s*
  declared Iceberg type. Literals bind against the snapshot’s schema,
  not the current one.

- **The test fixture is generated, not committed.** Iceberg records
  absolute paths in metadata and in Avro manifests, so a committed table
  does not survive being installed elsewhere.
  [`icebergr_example_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_example_table.md)
  builds one on demand.

- **`as_of` resolves against the snapshot *log*, not the snapshot
  list.** A rollback appends a log entry pointing back at an earlier
  snapshot while leaving the abandoned one in the list with its own,
  later, timestamp. Resolved against the list, a rolled-back table read
  as of *now* returns the one state it demonstrably was not in.

- **Name resolution prefers an exact match, and refuses ambiguity.**
  Iceberg column names are case-sensitive, so a schema may hold both
  `id` and `ID`. `column_index()` in `R/utils.R` returns an exact match
  ahead of a case-insensitive one and errors when a name matches two
  columns and neither exactly. `predicate.rs::reference` mirrors it,
  because the upstream case-insensitive index is a map keyed on the
  lowercased name and its winner is arbitrary.

- **An append that cannot be committed is refused *before* anything is
  written**: to a table that was dropped and created again, and to one
  whose metadata file has a name that Iceberg cannot derive a successor
  from. Iceberg discovers each only at the commit, after the work of
  writing the data. `metadata_name_is_committable()` deliberately
  mirrors `MetadataLocation::parse_file_name` rather than being
  stricter.

- **No change is reported as failed, and no data file deleted, before
  the table was looked at again** (`commit.rs`). A catalog can make a
  change and lose the answer. An append that then removed its files
  destroyed the table, which was what 0.3.0 did. So every change goes
  through `commit()`: it notes what was sent, and when the answer is not
  a clear yes, it loads the table and looks for the change. Found, it
  succeeds. Refused and not found, the files go. Neither, the files stay
  and the condition is `icebergr_commit_unknown`. A new kind of update
  needs a line in `shows()`, or its fate can only be called unknown.

- **An error is a value until it is back in R.** Raising an R error
  inside Rust would jump over the Rust frames in between, so a binding
  returns an `RError`, which extendr hands over as a list, and `rust()`
  in `R/errors.R` raises it with a class. The classes are documented in
  [`?icebergr_errors`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md),
  so renaming one breaks scripts.

- **`type_label()` renders Iceberg types, not `Display`.** Upstream
  writes a struct as its children’s types run together with no names or
  separator (`struct<doubledouble>`), and a list or map as a bare word.

- **Every per-column helper in `arrow-bridge.R` recurses into data frame
  columns**, because a data frame column is how a `struct` arrives. All
  three had to learn this separately, so treat it as the rule for any
  new one: `rewrite_int64()` (a `long` inside a struct loses precision
  exactly as a top-level one does), `normalise_timestamps()` (a naive
  `POSIXct` inside a struct otherwise reaches nanoarrow as the
  *session’s* zone, and `create_table()` fails with
  `Unsupported Arrow data type: Timestamp(us, "America/Chicago")` on a
  data frame that works on a UTC machine), and `canonicalise_utc()` (a
  nested `timestamptz` otherwise keeps `"+00:00"` and warns
  `'tzone' attributes are inconsistent`). `list` and `map` are
  deliberately left alone, since their columns are not data frames.

- **A filter is built in R’s three-valued logic, not Iceberg’s.**
  `predicate.rs` builds every node as a `Truth`, the pair of predicates
  for the rows where R says TRUE and the rows where it says FALSE,
  resolves `!` by swapping the pair, and hands Iceberg only the TRUE
  half. Handing Iceberg a `NOT` lets its own null rules back in:
  `NOT IN` drops the nulls that R’s never-`NA` `%in%` keeps. Every float
  comparison carries `IS NOT NAN`, because Arrow orders NaN above every
  number while file statistics leave it out, which made `x > 1` return a
  NaN only from the files that were read; and a zero literal is a range,
  because the same total order puts -0.0 below 0.0. `test-pushdown.R`
  checks 150 random filters against R’s own evaluation. After touching
  this, run it with more seeds.

- **Every comparison also requires `IS NOT NULL`**, in
  `predicate.rs::comparable`. It looks redundant and is not: for a data
  file that predates a column, `iceberg-rust`’s row filter answers each
  predicate from a table of constants, and answers TRUE for `<`, `<=`,
  `NOT STARTS WITH`, `NOT IN` and `NOT NAN`, so without it `b < 15`
  returned every row of every older file. `test-pushdown.R` checks
  random filters over such a table against R.

- **The scan is planned case-sensitively, always.**
  `case_sensitive = FALSE` is honoured by resolving every name to the
  table’s spelling first, in R and in `predicate::reference`. Passed on
  to `iceberg-rust`, it has each name looked up again without regard to
  case, which refuses both `id` and `ID` where a table has the two.

- **A read of the table as it is, or of a branch, uses the table’s
  current schema. A read of a snapshot, a tag or a time uses the one
  that snapshot was written with** (`scan_schema()` in R,
  `RTable::schema_at()` in Rust), as in Java. So a column added after
  the last write is there at once, and history reads as it was. Names
  are resolved, and filters bound, against the same schema iceberg-rust
  plans with, or a filter could name a column the read does not have.

- **Any field name is accepted in a manifest that is read** (`avro.rs`).
  Avro allows only ASCII letters, digits and `_`, but Java writes other
  letters too, and 0.3.0 wrote whatever a partition field was called.
  Values are found by field id, so the name does not matter. What is
  written is escaped, by the fork.

- **A `long` filter literal is range-checked, not cast.** `f as i64`
  *saturates* in Rust, so `id == 1e19` quietly became
  `id == 9223372036854775807` and returned whichever rows hold
  `i64::MAX`. `as_i64()` in `predicate.rs` bounds against 2^63 rather
  than against `i64::MAX as f64`, which rounds *up* to 2^63 and would
  let through the one value that cannot convert.

- **`storage = "auto"` routes per file** (`storage.rs`). iceberg-rust
  builds one `Storage` per table from a factory that is never told a
  location, so the factory cannot choose; `FollowLocationStorage`
  chooses per path instead, and builds each backend on first use. Every
  catalog gets it. Returning no factory, as 0.2.0 did for a REST
  warehouse given by name, made every table unloadable.

- **The directory catalog’s commit is an exclusive create**
  (`directory.rs`): the new metadata is written in full under a
  temporary name, then hard-linked to `v<N+1>.metadata.json`, which
  fails if another writer got there first; that failure is a commit
  conflict, which is retryable, so iceberg-rust’s `Transaction::commit`
  reloads and re-applies. A link that failed is compared with the file
  that is there, because NFS can lose the answer to a link it made. The
  new metadata, and every manifest the change added, is read back before
  it is published: a version that cannot be read would be the table from
  then on. The current version is always the highest on disk, across
  both naming conventions; `version-hint.text` is written for other
  engines and never read here. Two files with one version are a fork and
  are refused, never resolved by picking one. It replicates
  `TableCommit::apply` (requirements, updates, build) because `apply`
  derives the next name through `MetadataLocation`, which only knows
  `<N>-<uuid>`.

- **Appends stream and clean up** (`write.rs`). Name checks run on the
  stream’s schema before any batch is read; each batch is aligned, split
  by partition and written; the location generator is wrapped to record
  every path it hands out, and any failure after the first file,
  including the commit, deletes those paths. The table’s `write.*`
  properties configure the Parquet writer, the target file size and the
  location generator.

- **Batches for R are converted in Rust** (`convert.rs`): uuid to
  string, fixed to binary, run-end encoding decoded, extension metadata
  dropped, at every depth. The raw stream for Arrow consumers keeps
  FixedSizeBinary.

- **Every change to a `memory` table checks the metadata directory**
  before and after committing (`committed()` in `R/commit.R`). It
  compares against the catalog’s own view after a reload, so stale
  handles in one process, which the catalog serialises, do not trip it.

- **Requests go through one HTTP client and one storage** (`http.rs`,
  `auth.rs`, `storage.rs`), which is where credentials are kept safe and
  slow connections served. A redirect is followed only on the same
  address. A token is renewed before it ends. An address that the server
  names is checked like the user’s own, so no credential travels
  unencrypted. Uploads are cut into pieces of 8 MiB, because each
  request has a time limit of its own. `http::prepare()` installs the
  TLS provider and opendal’s HTTP transport, and has to run before the
  first client is built.

- **Handles carry a reconnect recipe**, never a secret. `live_catalog()`
  and `live_table()` revive a dead pointer; a `memory` table
  re-registers the metadata file it was reading.

## Verifying a claim before making it

The feature matrix in `R/spec-support.R` is the package’s honesty
artifact, and twice now a row in it has been wrong in a way only a check
against reality would catch: `map` was claimed to round trip when
nanoarrow cannot build a map array, and overwrite writes were blamed on
this package’s scope when `iceberg-rust` had no overwrite action at all.
Two habits follow.

- **Attribute the gap to whoever owns it.** A user deciding whether to
  wait for the next `icebergr` or reach for another engine needs to know
  which. Check the vendored source before writing “not implemented in
  iceberg-rust”: it can have the writer for something and no way to
  commit the result, or the reverse.
- **Exercise a capability before claiming it.** What only another engine
  can produce, such as delete files, `tests/engines` has Spark and
  PyIceberg produce.
