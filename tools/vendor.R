# Produce src/rust/vendor.tar.xz and LICENSE.note.
#
# This needs network access and is therefore never run during an install; it is
# a packaging step, run by a maintainer or by CI before building the tarball.
#
#   Rscript tools/vendor.R
#
# CRAN requires that the vendored sources be compressed with xz and that
# authorship and licensing of every bundled crate be recorded. LICENSE.note is
# the conventional place for the latter.
#
# Size is the hard part. `cargo vendor` writes every package in Cargo.lock, and
# a lockfile is a union over platforms and over optional features -- cargo
# resolves dependencies without looking at `cfg(target_os)` or at which features
# are on, so the vendor tree that comes out is far larger than anything a build
# reads. For this package that was 442 crates and 344 MB, which compressed to a
# 33 MB tarball; CRAN's guidance is 10 MB. Of those 442 crates only 270 are
# compiled on any platform R runs on, and the largest single crate in the tree
# (aws-lc-sys, 63 MB of BoringSSL) is reached only through the opt-in `glue`
# feature, which a CRAN build never turns on.
#
# So this script reduces the tree in five stages before compressing it. In the
# order they run -- which is cheapest first, and so very nearly the reverse of
# the order of their yield:
#
#   1. test corpora, examples, benchmarks, fuzz targets and CI configuration.
#   2. files cargo never reads: each crate's own Cargo.lock (only ours counts
#      inside a vendor tree) and the Cargo.toml.orig copy `cargo package`
#      leaves behind, plus changelogs.
#   3. `#[cfg(test)]` modules that live inside src/ and so escaped stage 1, and
#      the cargo-public-api snapshots a few crates ship for their own CI.
#   4. windows-sys ships generated bindings for the whole Win32 surface, one
#      module per cargo feature, and 219 of its 246 modules are behind features
#      nothing here enables. 17 MB -> 3 MB.
#   5. crates outside the compiled set, cut down to their manifest -- 222 MB of
#      the 274 MB this all removes. They cannot simply be deleted: cargo's
#      resolver is target- and feature-blind, so it insists on finding every
#      lockfile entry in the directory source, and an absent one is a hard "no
#      matching package named ..." error at `cargo build` time. A manifest, a
#      licence and an empty lib satisfy the resolver, and nothing else about
#      them is ever read because the build never selects them.
#
# Then xz, tuned: pb=0 suits text far better than the default preset does.
#
# Every stage is mechanical and derived from what cargo itself reports, and what is
# left is resolved and compiled offline before the archive is written, so a stage that
# goes too far fails here rather than on CRAN's build farm. That is for the platform this
# runs on; the `vendored offline build` jobs of CI do the same on the others.

vendor_dir <- file.path("src", "rust", "vendor")
archive <- file.path("src", "rust", "vendor.tar.xz")
manifest <- file.path("src", "rust", "Cargo.toml")

if (Sys.which("cargo") == "") {
  stop("`cargo` was not found on the PATH.")
}
if (Sys.which("tar") == "") {
  stop("`tar` was not found on the PATH.")
}
if (Sys.which("xz") == "") {
  stop("`xz` was not found on the PATH.")
}

# Any stale vendor directory has to go, or removed dependencies linger in the
# archive and the licence inventory.
if (dir.exists(vendor_dir)) {
  message("Removing stale ", vendor_dir)
  unlink(vendor_dir, recursive = TRUE)
}

features <- Sys.getenv("ICEBERGR_CARGO_FEATURES")
feature_args <- if (nzchar(features)) {
  c("--features", features)
} else {
  character()
}

message("Vendoring Rust dependencies. This downloads several hundred crates.")
status <- system2(
  "cargo",
  c("vendor", "--versioned-dirs", "--manifest-path", manifest, feature_args, vendor_dir)
)
if (status != 0L) {
  stop("`cargo vendor` failed with status ", status)
}

dir_bytes <- function(paths) {
  files <- unlist(lapply(paths, function(p) {
    if (dir.exists(p)) {
      list.files(p, recursive = TRUE, all.files = TRUE, full.names = TRUE)
    } else {
      p
    }
  }), use.names = FALSE)
  files <- files[!is.na(files) & !dir.exists(files)]
  sum(file.size(files), na.rm = TRUE)
}

report <- function(label, before, after) {
  message(sprintf(
    "  %-46s %7.1f MB -> %7.1f MB  (-%5.1f MB)",
    label, before / 1024^2, after / 1024^2, (before - after) / 1024^2
  ))
}

crate_dirs <- function() list.dirs(vendor_dir, recursive = FALSE, full.names = TRUE)

total_before <- dir_bytes(vendor_dir)
message(sprintf(
  "\nVendored %d crates, %.1f MB. Reducing to what a build reads.\n",
  length(crate_dirs()), total_before / 1024^2
))

# ---- which crates are actually compiled --------------------------------------
# The platforms R is built for. `cargo tree` filters by target, which is the
# only way to find out that (say) every windows_*_msvc import library and the
# whole wasm-bindgen subtree are dead weight here: cargo's own resolution keeps
# them because resolution ignores `cfg(...)` entirely.
#
# 32-bit Windows is deliberately absent -- R dropped it in 4.2, and DESCRIPTION
# requires R >= 4.2 -- and so is 32-bit x86 Linux, for the same practical
# reason CRAN no longer builds it.
targets <- c(
  "x86_64-unknown-linux-gnu",
  "aarch64-unknown-linux-gnu",
  "x86_64-apple-darwin",
  "aarch64-apple-darwin",
  "x86_64-pc-windows-gnu"
)

cargo_tree <- function(extra) {
  # system2() pastes its arguments into a shell command line, so anything with a
  # space in it -- the "{p} :: {f}" format below -- has to be quoted here or it
  # arrives at cargo as three separate arguments and the call fails.
  out <- suppressWarnings(system2(
    "cargo",
    shQuote(c(
      "tree", "--manifest-path", manifest, "--locked", "--edges", "normal,build",
      feature_args, extra
    )),
    stdout = TRUE, stderr = FALSE
  ))
  if (!is.null(attr(out, "status")) && attr(out, "status") != 0L) {
    stop("`cargo tree` failed; cannot determine which crates are compiled.")
  }
  out
}

root <- sub("^([^ ]+) v([^ ]+).*$", "\\1-\\2", cargo_tree(c("--prefix", "none", "--format", "{p}"))[1])

# Kept as cargo printed them -- "name vX.Y.Z" -- so that the name and the
# version can each be taken from their own field. Deriving the name by stripping
# a version off the directory string instead does not survive build metadata: of
# the 443 packages in Cargo.lock, `wasi-0.11.1+wasi-snapshot-preview1` and
# `wasip2-1.0.4+wasi-0.2.12` both carry hyphens after the `+`, and any
# strip-the-tail pattern recovers the wrong name for them.
tree_lines <- unique(unlist(lapply(targets, function(target) {
  message("  resolving build graph for ", target)
  lines <- cargo_tree(c("--target", target, "--prefix", "none", "--format", "{p}"))
  lines[grepl("^[^ ]+ v[0-9]", lines)]
}), use.names = FALSE))

compiled <- setdiff(sub("^([^ ]+) v([^ ]+).*$", "\\1-\\2", tree_lines), root)
compiled_names <- unique(sub("^([^ ]+) v.*$", "\\1", tree_lines))

vendored <- basename(crate_dirs())
missing <- setdiff(compiled, vendored)
if (length(missing)) {
  stop(
    "cargo reports crates that are not in the vendor tree: ",
    paste(missing, collapse = ", ")
  )
}

# The check above catches cargo naming a crate the tree does not have. It cannot
# catch the opposite and more dangerous case: `cargo tree` succeeding while the
# line filter above matches nothing, because its output format changed. That
# leaves `compiled` empty or thinly populated, every crate gets stubbed down to
# its manifest, and the archive is written with reassuring per-stage numbers.
#
# Nothing downstream notices. `cargo metadata --offline --locked` still passes,
# because a stub keeps its Cargo.toml and cargo only has to *find* a locked
# package, not read it -- which is the same property that makes stubbing work at
# all. Only a real compile fails, on CI, minutes later.
#
# So: assert by name that the crates a default build certainly compiles are in
# the set. Names rather than a count, because a count has to be picked and then
# maintained, while "a build that does not compile parquet is not this package"
# stays true.
must_compile <- c("iceberg", "parquet", "arrow", "tokio", "serde_json")
absent <- setdiff(must_compile, compiled_names)
if (length(absent)) {
  stop(
    "the compiled set is implausible: it does not include ",
    paste(absent, collapse = ", "),
    ".\n  `cargo tree` returned ", length(compiled), " crates out of ",
    length(vendored), " vendored.",
    "\n  Check that `cargo tree --format '{p}'` still prints `name vX.Y.Z`;",
    " the filter in cargo_tree()'s caller depends on it."
  )
}
message(sprintf(
  "  %d of %d vendored crates are compiled on at least one of R's platforms.\n",
  length(compiled), length(vendored)
))

# ---- what the sources themselves include --------------------------------------
# include_str!() makes a source file of whatever it names, usually a README or an example
# that is the crate's documentation as well, and every build reads it. winnow 1.0.5 has a
# file of its examples/ in it, and an archive without that directory did not compile. So
# what is included is found here, before anything goes, stays, and is looked for again
# when everything else has gone.
#
# What only tests include does not count. No build of a dependency reads it, and it can be
# large.
without_tests <- function(lines) {
  drop <- logical(length(lines))
  for (at in grep("^\\s*#\\[cfg\\((test|all\\(test\\b.*\\))\\)\\]\\s*$", lines, useBytes = TRUE)) {
    # The module may have other attributes.
    mod <- at + 1L
    while (mod < length(lines) && grepl("^\\s*(#\\[|//)", lines[[mod]], useBytes = TRUE)) mod <- mod + 1L
    if (mod > length(lines) || !grepl("^\\s*(pub(\\([a-z ]+\\))?\\s+)?mod\\s+\\w+\\s*[{;]", lines[[mod]], useBytes = TRUE)) next
    end <- mod
    if (!grepl(";\\s*$", lines[[mod]], useBytes = TRUE)) {
      closing <- which(lines == paste0(sub("\\S.*$", "", lines[[mod]], useBytes = TRUE), "}"))
      end <- c(closing[closing > mod], length(lines))[[1L]]
    }
    drop[at:end] <- TRUE
  }
  lines[!drop]
}

# The files that a crate's sources include, as paths in the crate.
included <- function(crate) {
  files <- list.files(crate, recursive = TRUE, all.files = TRUE)
  # Cargo builds none of these for a crate that another one uses.
  sources <- grep("\\.rs$", files, value = TRUE)
  sources <- sources[!grepl("^(tests?|examples?|benches|benchmarks|fuzz)/|^src/bin/", sources)]
  uses <- 'include(_str|_bytes)?!\\s*\\(\\s*"[^"]+"|#!?\\[path\\s*=\\s*"[^"]+"'
  found <- lapply(sources, function(source) {
    text <- paste(without_tests(readLines(file.path(crate, source), warn = FALSE)), collapse = " ")
    named <- regmatches(text, gregexpr(uses, text, useBytes = TRUE))[[1L]]
    lapply(gsub('^[^"]*"|"$', "", named, useBytes = TRUE), function(name) {
      path <- character()
      for (part in strsplit(file.path(dirname(source), name), "/", fixed = TRUE)[[1L]]) {
        path <- if (part == "..") head(path, -1L) else if (part %in% c(".", "")) path else c(path, part)
      }
      path <- paste(path, collapse = "/")
      if (path %in% files) {
        return(path)
      }
      # In a macro a path is relative to the file that uses the macro, which cannot be known
      # from here. Then every file counts that could be meant.
      files[endsWith(paste0("/", files), paste0("/", sub("^(\\.{1,2}/)+", "", name)))]
    })
  })
  unique(unlist(found))
}

needed <- unlist(lapply(file.path(vendor_dir, compiled), function(crate) {
  files <- included(crate)
  if (length(files)) file.path(crate, files)
}))

# Remove a directory, but for what is needed of it.
remove_directory <- function(dir) {
  files <- list.files(dir, recursive = TRUE, all.files = TRUE, full.names = TRUE)
  if (!any(files %in% needed)) {
    unlink(dir, recursive = TRUE)
    return(invisible())
  }
  unlink(setdiff(files, needed))
  remove_empty_directories(dir)
}

# Directories left holding nothing are noise in the archive listing.
remove_empty_directories <- function(root) {
  repeat {
    empty <- list.dirs(root, recursive = TRUE)
    empty <- empty[vapply(empty, function(d) {
      length(list.files(d, all.files = TRUE, no.. = TRUE)) == 0L
    }, logical(1))]
    if (!length(empty)) break
    unlink(empty, recursive = TRUE)
  }
}

# ---- stages 1 and 2: test corpora, and files cargo never reads --------------
# Licence, notice and authorship files are never touched: they are required both
# by Apache-2.0 and by CRAN, and LICENSE.note below is generated from them.
licence_rx <- "^(LICEN[CS]E|COPYING|COPYRIGHT|NOTICE|AUTHORS|PATENTS)"

prunable <- c(
  "tests", "test", "examples", "example", "benches", "benchmarks", "fuzz",
  ".github", ".circleci", "ci", "testdata", "test_data", "test-data",
  "fixtures", "tests_data"
)
candidates <- list.files(
  vendor_dir,
  pattern = paste0("^(", paste(gsub("\\.", "\\\\.", prunable), collapse = "|"), ")$"),
  recursive = TRUE,
  include.dirs = TRUE,
  full.names = TRUE
)
candidates <- candidates[dir.exists(candidates)]
has_licence <- vapply(
  candidates,
  function(d) any(grepl(licence_rx, list.files(d, recursive = TRUE), ignore.case = TRUE)),
  logical(1)
)
before <- total_before
for (dir in candidates[!has_licence]) remove_directory(dir)
after <- dir_bytes(vendor_dir)
report(sprintf("test/example/CI directories (%d)", sum(!has_licence)), before, after)
if (any(has_licence)) {
  message(
    "    kept ", sum(has_licence),
    " otherwise-prunable directories because they contain licence files"
  )
}

# A crate's own Cargo.lock is meaningless inside a vendor tree (ours is the only
# one cargo reads) and Cargo.toml.orig is a copy `cargo package` leaves behind.
# Changelogs and READMEs are not read either, unless the sources include them.
before <- after
for (crate in crate_dirs()) {
  droppable <- list.files(
    crate,
    pattern = "(\\.md$|^Cargo\\.lock$|^Cargo\\.toml\\.orig$)",
    recursive = TRUE, full.names = TRUE, ignore.case = TRUE
  )
  keep <- grepl(licence_rx, basename(droppable), ignore.case = TRUE) | droppable %in% needed
  unlink(droppable[!keep])
}
after <- dir_bytes(vendor_dir)
report("changelogs, per-crate lockfiles, .orig copies", before, after)

# ---- stage 3: cfg(test) modules inside src/, and API snapshots ---------------
# Unit tests living inside src/ escaped the directory sweep above. A `tests`
# module is conventionally `#[cfg(test)]`, and then the file is dead weight in a
# non-test build -- but only conventionally, so the guard is read rather than
# assumed, and a module declared without it keeps its file. `public-api.txt` is a
# cargo-public-api snapshot that a few crates ship for their own CI.
before <- after
kept_tests <- 0L
for (crate in crate_dirs()) {
  units <- list.files(
    file.path(crate, "src"),
    pattern = "^tests?\\.rs$", recursive = TRUE, full.names = TRUE
  )
  for (unit in units) {
    modname <- sub("\\.rs$", "", basename(unit))
    declarers <- c(
      file.path(dirname(unit), c("mod.rs", "lib.rs")),
      paste0(dirname(unit), ".rs")
    )
    declarers <- declarers[file.exists(declarers)]
    gated <- any(vapply(declarers, function(f) {
      lines <- readLines(f, warn = FALSE)
      at <- grep(sprintf("^\\s*(pub\\s+)?mod\\s+%s\\s*;", modname), lines)[1]
      !is.na(at) && any(grepl("cfg\\(test\\)", lines[pmax(at - 2L, 1L):at]))
    }, logical(1)))
    if (gated) unlink(unit) else kept_tests <- kept_tests + 1L
  }
}
unlink(list.files(vendor_dir, pattern = "^public-api\\.txt$", recursive = TRUE, full.names = TRUE))
after <- dir_bytes(vendor_dir)
report("cfg(test) modules inside src/, API snapshots", before, after)
if (kept_tests) {
  message("    kept ", kept_tests, " test modules that are not cfg(test)-gated")
}

# ---- stage 4: windows-sys' unreachable half of the Win32 API -----------------
# Every module under src/Windows is `#[cfg(feature = "...")]`-gated, and the
# feature name is the module path with underscores for separators, so the
# feature set cargo resolves for the Windows target says exactly which files can
# go. Doing it from `cargo tree -f {f}` rather than from a hand-written list
# means a dependency that starts asking for a new part of the API is picked up
# automatically.
before <- after
for (crate in crate_dirs()) {
  name <- basename(crate)
  # A windows-sys the build never selects (an older major left in the lockfile
  # by some dependency) is not pruned here: stage 1 removes its sources whole.
  if (!grepl("^windows-sys-", name) || !name %in% compiled) next
  windows_root <- file.path(crate, "src", "Windows")
  if (!dir.exists(windows_root)) next

  lines <- cargo_tree(c(
    "--target", "x86_64-pc-windows-gnu", "--prefix", "none", "--format", "{p} :: {f}"
  ))
  spec <- sub("^([^ ]+) v([^ ]+)", "\\1-\\2", lines)
  spec <- spec[startsWith(spec, paste0(name, " "))]
  if (!length(spec)) {
    stop(name, " is vendored but absent from the Windows build graph.")
  }
  spec <- sub("\\s*\\(\\*\\)\\s*$", "", spec)
  enabled <- unique(unlist(strsplit(trimws(sub("^.*:: ", "", spec)), ","), use.names = FALSE))
  enabled <- setdiff(enabled, c("default", "docs", ""))

  keep <- c(
    file.path(windows_root, "mod.rs"),
    file.path(windows_root, gsub("_", "/", enabled), "mod.rs")
  )
  keep <- keep[file.exists(keep)]
  all_mods <- list.files(windows_root, pattern = "^mod\\.rs$", recursive = TRUE, full.names = TRUE)
  unlink(setdiff(all_mods, keep))
  remove_empty_directories(windows_root)
  message(sprintf(
    "    %s: %d of %d API modules enabled", name, length(keep), length(all_mods)
  ))
}
after <- dir_bytes(vendor_dir)
report("windows-sys modules behind disabled features", before, after)

# ---- stage 5: crates no build compiles, reduced to their manifest ------------
# Cargo validates the *paths* a manifest declares when it parses it, even for a
# package it will never build, so an emptied crate still has to have a file
# wherever its manifest points. The vendored manifests are the normalised form
# cargo writes on publish, which always states `path` explicitly, so scraping
# those is enough; `build` is handled too, and gets a real empty main so that
# the file would compile if anything ever did reach for it.
before <- after
stubs <- setdiff(vendored, compiled)
for (name in stubs) {
  crate <- file.path(vendor_dir, name)
  toml <- file.path(crate, "Cargo.toml")
  lines <- readLines(toml, warn = FALSE)

  declared <- unlist(regmatches(
    lines, gregexpr('^\\s*(path|build)\\s*=\\s*"[^"]+"', lines)
  ), use.names = FALSE)
  declared <- gsub('^.*"([^"]+)"$', "\\1", declared)
  declared <- declared[!startsWith(declared, "..") & !startsWith(declared, "/")]
  declared <- unique(c("src/lib.rs", declared))

  survivors <- list.files(crate, all.files = TRUE, no.. = TRUE)
  protect <- survivors[
    survivors %in% c("Cargo.toml", ".cargo-checksum.json") |
      grepl(licence_rx, survivors, ignore.case = TRUE)
  ]
  unlink(file.path(crate, setdiff(survivors, protect)), recursive = TRUE)

  for (path in declared) {
    target <- file.path(crate, path)
    dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE)
    body <- if (grepl("(^|/)(build|main)\\.rs$", path)) "fn main() {}" else character()
    writeLines(body, target)
  }
}
after <- dir_bytes(vendor_dir)
report(sprintf("crates reduced to a manifest (%d)", length(stubs)), before, after)

# ---- gate: what is included is still there ------------------------------------
# For every platform. Compiling, below, is for this one.
gone <- needed[!file.exists(needed)]
if (length(gone)) {
  stop(
    "pruning removed files that the sources of compiled crates include:\n  ",
    paste(gone, collapse = "\n  ")
  )
}
message("\nThe ", length(needed), " files that the sources of compiled crates include are all there.")

# ---- checksums --------------------------------------------------------------
# `cargo vendor` writes checksums that include the files we just pruned, so they
# have to be neutralised or cargo will refuse to build from the vendor tree.
checksums <- list.files(
  vendor_dir,
  pattern = "^\\.cargo-checksum\\.json$",
  recursive = TRUE,
  full.names = TRUE,
  all.files = TRUE
)
message("\nRewriting ", length(checksums), " vendored checksum files.")
for (f in checksums) {
  txt <- readLines(f, warn = FALSE)
  pkg <- sub('.*"package":\\s*("[a-f0-9]+"|null).*', "\\1", paste(txt, collapse = ""))
  if (identical(pkg, paste(txt, collapse = ""))) pkg <- "null"
  writeLines(sprintf('{"files":{},"package":%s}', pkg), f)
}

# ---- gate ------------------------------------------------------------------
# The whole point of the reductions above is that neither cargo nor rustc looks at what
# was removed. Prove it here, offline and against the pruned tree, rather than
# discovering otherwise on a build farm.
cargo_home <- file.path(tempdir(), "vendor-check-cargo-home")
dir.create(cargo_home, showWarnings = FALSE, recursive = TRUE)
# The configuration is the shipped one, so that this also proves it names every
# source Cargo.toml uses: a git dependency needs an entry of its own, with the
# same revision, or cargo goes looking for the network. The only change is the
# directory. vendor-config.toml names it relatively, because at install time
# cargo runs from src/ with the tree unpacked beside it. Here it has to be
# absolute: a config read from CARGO_HOME resolves relative paths against
# CARGO_HOME, which is a temporary directory.
config <- readLines(file.path("src", "rust", "vendor-config.toml"), warn = FALSE)
at <- grep('^directory = "vendor"$', config)
if (length(at) != 1L) {
  stop('src/rust/vendor-config.toml no longer says `directory = "vendor"`.')
}
config[at] <- sprintf('directory = "%s"', normalizePath(vendor_dir))
writeLines(config, file.path(cargo_home, "config.toml"))
gate <- function(what, args) {
  message(what)
  log <- tempfile(fileext = ".log")
  on.exit(unlink(log))
  status <- system2(
    "cargo", c(args, "--manifest-path", manifest, "--offline", "--locked"),
    stdout = log, stderr = log,
    env = c(paste0("CARGO_HOME=", cargo_home), "CARGO_TERM_COLOR=never")
  )
  if (status != 0L) {
    detail <- readLines(log, warn = FALSE)
    from <- c(grep("^error", detail), 1L)[[1L]]
    stop("the pruned vendor tree does not pass:\n", paste(head(detail[from:length(detail)], 20L), collapse = "\n"))
  }
  message("  cargo ", args[[1L]], " --offline --locked: OK")
}
gate("Checking that cargo still resolves the pruned tree.", c("metadata", "--format-version", "1"))
# The sources of a crate's C code are compiled for this as well, by its build script.
checked <- file.path(tempdir(), "vendor-check-target")
gate("Checking that the pruned tree compiles, which takes a few minutes.", c(
  "check", "--ignore-rust-version", "--target-dir", shQuote(checked)
))
unlink(c(cargo_home, checked), recursive = TRUE)

# ---- archive ---------------------------------------------------------------
if (file.exists(archive)) invisible(file.remove(archive))

# pb=0 tells LZMA2 that matches are not aligned to a 4-byte boundary, which is
# true of text and worth ~1% here.
#
# The dictionary is 64 MiB, the -9 preset's own, and must not be raised.
# BusyBox's xz decoder, which is what `tar` uses on Alpine and the other musl
# systems, refuses any stream whose dictionary is larger than that, and says so
# only as "tar: corrupted data" followed by "tar: short read". 0.1.0 shipped
# with a 128 MiB dictionary, sized to hold the whole tree in one window, and
# that is exactly the failure CRAN's musl check recorded for it. The bigger
# window was worth 80 KB of archive.
message("Creating ", archive)
# As root's files, and not as this user's. A container without real root rights knows only
# some of the numbers that users have, and tar, which there takes itself for root, failed to
# give the files to one that it did not know.
#
# And in the order of their names, all with one date and the same rights, so that the archive
# is the same wherever it is made. A disk that lists its files in an order of its own, as
# those of GitHub's runners do, made it 240 KB larger, because the versions of a crate were
# far apart.
gnu_tar <- any(grepl("GNU tar", suppressWarnings(system2("tar", "--version", stdout = TRUE))))
alike <- if (gnu_tar) {
  c("--owner=0", "--group=0", "--numeric-owner", "--sort=name", "--mtime=@946684800", "--mode=u=rwX,go=rX")
} else {
  c("--uid", "0", "--gid", "0")
}
tarball <- tempfile(fileext = ".tar")
status <- system2(
  "tar",
  c("-cf", shQuote(tarball), alike, "-C", shQuote(file.path("src", "rust")), "vendor")
)
if (status != 0L) {
  unlink(tarball)
  stop("`tar` failed with status ", status)
}
status <- system2(
  "xz",
  c(
    "--check=crc32", "--lzma2=preset=9e,dict=64MiB,pb=0", "--threads=1",
    "--stdout", shQuote(tarball)
  ),
  stdout = archive
)
unlink(tarball)
if (status != 0L) {
  stop("`xz` failed with status ", status)
}

# Read back off the archive rather than trusted to the flag above, which is one
# edit away from undoing the musl fix without any build here noticing: GNU tar
# and every other xz decoder accept a larger dictionary without complaint.
listing <- system2("xz", c("--robot", "--list", "-vv", shQuote(archive)), stdout = TRUE)
blocks <- grep("^block\t", listing, value = TRUE)
dicts <- regmatches(blocks, regexec("dict=([0-9]+)([KMG])iB", blocks))
dict_bytes <- vapply(dicts, function(m) {
  if (length(m) != 3L) {
    return(NA_real_)
  }
  as.numeric(m[[2L]]) * 1024^match(m[[3L]], c("K", "M", "G"))
}, numeric(1))
if (!length(dict_bytes) || anyNA(dict_bytes) || any(dict_bytes > 64 * 1024^2)) {
  stop(
    "vendor.tar.xz must be compressed with an xz dictionary of at most 64 MiB, ",
    "or BusyBox tar cannot unpack it. `xz --robot -lvv` reported:\n",
    paste(blocks, collapse = "\n")
  )
}
message("  xz dictionary: ", max(dict_bytes) / 1024^2, " MiB (BusyBox's limit is 64)")

archive_bytes <- file.size(archive)
size_mb <- archive_bytes / 1024^2
message(sprintf(
  "\n%s: %.2f MB, from %d crates totalling %.1f MB on disk (was %.1f MB).",
  archive, size_mb, length(vendored), dir_bytes(vendor_dir) / 1024^2,
  total_before / 1024^2
))

# Where the weight actually is. When the total does move, this list is what
# says which subtree moved it; a single number cannot.
sizes <- vapply(crate_dirs(), dir_bytes, numeric(1))
top <- head(order(sizes, decreasing = TRUE), 15L)
message("\nLargest vendored crates (uncompressed):")
for (i in top) {
  message(sprintf("  %8.1f MB  %s", sizes[[i]] / 1024^2, basename(names(sizes)[[i]])))
}
message("")

# What this number is for, and what it is not for.
#
# CRAN's 10 MB guidance was answered once, at 0.1.0, and the exemption was
# granted with the arithmetic in cran-comments.md; the released archive was
# 10,970,960 bytes. So the bar here is not "get under 10 MB" -- the only
# feature-shaped lever left is Parquet's Brotli codec, worth about 0.6 MB, and
# spending it would cost the ability to read a Brotli-compressed data file
# another engine wrote. The bar is "do not grow": a new dependency subtree is
# what would need explaining, not the figure that is already on the record.
#
# The same reasoning, and the same numbers, are in the two CI guards that fail
# the build when the archive or the tarball passes a ceiling.
released <- 10970960
delta <- archive_bytes - released
message(sprintf(
  "Archive: %s bytes (%+d against the %s released in 0.1.0).",
  format(archive_bytes, big.mark = ","), delta, format(released, big.mark = ",")
))
if (abs(delta) > 200000) {
  message(
    "NOTE: that is a real change. The same crates give the same archive, give or\n",
    "take a few KB if xz is another version. Check the per-crate sizes above for a\n",
    "subtree that arrived or left, and say which in cran-comments.md."
  )
}

# ---- LICENSE.note -----------------------------------------------------------
# Read each vendored crate's own manifest for authors, repository and licence.
# Doing it from the vendor tree rather than from `cargo metadata` means the
# inventory always describes exactly what is shipped -- including the crates
# that are present only as a manifest, which are still distributed and so still
# have to be credited.

read_field <- function(lines, field) {
  # Minimal TOML scraping, confined to the [package] table. A real TOML parser
  # would be a heavier dependency than this task warrants.
  start <- grep("^\\s*\\[package\\]\\s*$", lines)
  if (!length(start)) return(NA_character_)
  rest <- lines[(start[1] + 1):length(lines)]
  nxt <- grep("^\\s*\\[", rest)
  if (length(nxt)) rest <- rest[seq_len(nxt[1] - 1)]

  hit <- grep(sprintf("^\\s*%s\\s*=", field), rest)
  if (!length(hit)) return(NA_character_)
  val <- sub(sprintf("^\\s*%s\\s*=\\s*", field), "", rest[hit[1]])

  if (grepl("^\\[", val)) {
    # Authors are an array, possibly spanning lines.
    joined <- paste(rest[hit[1]:length(rest)], collapse = " ")
    val <- sub("^\\s*[a-z-]+\\s*=\\s*\\[", "", joined)
    val <- sub("\\].*$", "", val)
    parts <- regmatches(val, gregexpr('"[^"]*"', val))[[1]]
    return(paste(gsub('"', "", parts), collapse = ", "))
  }
  trimws(gsub('"', "", sub("#.*$", "", val)))
}

crates <- sort(crate_dirs())
entries <- vapply(crates, function(dir) {
  toml <- file.path(dir, "Cargo.toml")
  if (!file.exists(toml)) return("")
  lines <- readLines(toml, warn = FALSE)
  nm <- read_field(lines, "name")
  authors <- read_field(lines, "authors")
  lic <- read_field(lines, "license")
  if (is.na(lic) || !nzchar(lic)) {
    lic <- read_field(lines, "license-file")
    if (!is.na(lic) && nzchar(lic)) lic <- paste0("see ", lic)
  }
  repo <- read_field(lines, "repository")
  paste(
    "-------------------------------------------------------------",
    sprintf("Name:        %s", if (is.na(nm)) basename(dir) else nm),
    sprintf("Repository:  %s", if (is.na(repo)) "unknown" else repo),
    sprintf("Authors:     %s", if (is.na(authors) || !nzchar(authors)) "unstated" else authors),
    sprintf("License:     %s", if (is.na(lic) || !nzchar(lic)) "unstated" else lic),
    sprintf("Compiled:    %s", if (basename(dir) %in% compiled) "yes" else "no, manifest only"),
    "",
    sep = "\n"
  )
}, character(1))

header <- c(
  "The binary compiled from the source code of this package statically links",
  "Apache Iceberg Rust and its dependency tree. The crates below are bundled in",
  "src/rust/vendor.tar.xz. See also inst/NOTICE.",
  "",
  sprintf("Inventory generated by tools/vendor.R from %d vendored crates.", length(crates)),
  sprintf(
  "%d of them are compiled into the library on at least one platform R runs on;",
    length(compiled)
  ),
  "the rest are entries in Cargo.lock that cargo's resolver insists on being",
  "able to find but that no build on any such platform reads, and are present",
  "as their manifest and licence only.",
  "",
  ""
)

writeLines(c(header, entries), "LICENSE.note")
message("Wrote LICENSE.note (", length(crates), " crates).")
