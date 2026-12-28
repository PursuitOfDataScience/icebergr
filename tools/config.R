# Generate src/Makevars{,.win} from the .in templates.
#
# The substitutions decide five things:
#   * whether the build unpacks the vendored crates,
#   * whether cargo may reach the network (it may not, when building for CRAN),
#   * whether we build release or debug,
#   * whether the target directory is cleaned afterwards,
#   * which optional Cargo features are compiled in.

source("tools/msrv.R")

vendor_exists <- file.exists("src/rust/vendor.tar.xz")

# Read as a flag, not as "is it set at all". `NOT_CRAN=false` is a value R
# tooling really does pass -- devtools::check() sets exactly that -- and treating
# any non-empty string as TRUE turned a --as-cran check into a networked,
# unrestricted build, which is the one thing this switch exists to prevent. An
# unrecognised value is read as TRUE, so "1", "yes" and "true" all keep working.
as_flag <- function(name) {
  value <- tolower(trimws(Sys.getenv(name)))
  nzchar(value) && !value %in% c("false", "f", "no", "n", "0", "off")
}

is_not_cran <- as_flag("NOT_CRAN")
is_debug <- as_flag("DEBUG")

if (is_debug) {
  # CRAN builds are always release builds, so a debug build implies NOT_CRAN.
  is_not_cran <- TRUE
  message("Creating DEBUG build.")
}

if (!is_not_cran) {
  message("Building for CRAN.")
  if (!vendor_exists) {
    message(paste(
      c(
        "",
        "NOTE: src/rust/vendor.tar.xz was not found, so cargo will be allowed",
        "to resolve dependencies from the network. That is fine for a local",
        "install but is not permitted for a CRAN build. Run",
        "`Rscript tools/vendor.R` to produce the vendored archive.",
        ""
      ),
      collapse = "\n"
    ))
  }
}

# Optional backends are off by default because each substantially enlarges the
# dependency tree. ICEBERGR_CARGO_FEATURES is what ?icebergr_catalog, the README
# and the "not compiled in" error all tell users to set, so it has to reach
# cargo from here -- nothing else in the build reads it.
env_features <- trimws(Sys.getenv("ICEBERGR_CARGO_FEATURES"))

# r-universe builds the binaries most people install outside CRAN, and its
# builders have network access, so there the object-storage backends are
# compiled in: a Windows or macOS user who needs S3, GCS or Azure gets a binary
# that reaches them without a Rust toolchain. r-universe sets MY_UNIVERSE during
# a build (its documentation's "How to know whether tests are run on
# R-universe?"). Only when both places the crates come from can be reached,
# crates.io and github.com, which has iceberg-rust itself (see
# src/rust/Cargo.toml). So a build without network still falls back to the
# vendored default rather than failing. And never when the caller chose features
# themselves.
reachable <- function(address) {
  old <- options(timeout = 10)
  on.exit(options(old))
  ok <- tryCatch(
    {
      con <- url(address, open = "r")
      close(con)
      TRUE
    },
    error = function(e) FALSE,
    warning = function(w) FALSE
  )
  isTRUE(ok)
}
crate_sources_reachable <- function() {
  git <- grep("^git = ", readLines("src/rust/vendor-config.toml", warn = FALSE), value = TRUE)
  git <- gsub('^git = "|"$', "", git)
  all(vapply(c("https://index.crates.io/config.json", git), reachable, logical(1)))
}
if (!nzchar(env_features) && nzchar(Sys.getenv("MY_UNIVERSE")) &&
  !as_flag("ICEBERGR_NO_UNIVERSE_FEATURES")) {
  if (crate_sources_reachable()) {
    message("r-universe build with network access: compiling in s3, gcs and azure.")
    env_features <- "s3,gcs,azure"
  } else {
    message("r-universe build without network access: building the default features.")
  }
}
.features <- if (nzchar(env_features)) {
  # Accept "s3,glue" and "s3 glue" alike; cargo wants one comma-separated list.
  parts <- unique(trimws(unlist(strsplit(env_features, "[,[:space:]]+"))))
  parts <- parts[nzchar(parts)]
  known <- c("s3", "gcs", "azure", "glue")
  unknown <- setdiff(parts, known)
  if (length(unknown)) {
    stop(
      "Unknown ICEBERGR_CARGO_FEATURES value(s): ",
      paste(unknown, collapse = ", "),
      ". Known features are: ", paste(known, collapse = ", "), "."
    )
  }
  message("Building with Cargo features: ", paste(parts, collapse = ", "))
  paste("--features", paste(parts, collapse = ","))
} else {
  ""
}

# Whether the build reads vendor.tar.xz, which is also what decides whether
# cargo may reach the network.
#
# The archive holds only the crates a *default* build compiles. Everything else
# in Cargo.lock is in there as a manifest and nothing more, because CRAN's 10 MB
# tarball guidance leaves no room for the ~100 additional crates -- the AWS SDK
# and the whole of AWS-LC among them -- that s3 and glue drag in. Cargo replaces
# a source wholesale when a directory source is configured for it, so it cannot
# fetch just the missing few: a feature build has to ignore the archive entirely
# and resolve from the network. Hence the third condition, without which
# `ICEBERGR_CARGO_FEATURES=glue R CMD INSTALL` would fail deep inside a compile
# rather than simply going to the network for what it needs.
#
# Nor has it the three crates that only R for Windows on ARM needs, which is another
# target of Rust, and a machine that CRAN does not have.
is_windows <- .Platform[["OS.type"]] == "windows"
is_windows_arm <- is_windows && identical(R.version[["arch"]], "aarch64")
.target <- if (is_windows_arm) "aarch64-pc-windows-gnullvm" else "x86_64-pc-windows-gnu"

use_vendor <- !is_not_cran && vendor_exists && !nzchar(env_features) && !is_windows_arm
if (!is_not_cran && vendor_exists && is_windows_arm) {
  message(
    "NOTE: the vendored sources do not cover Windows on ARM, so the crates are ",
    "downloaded from crates.io and github.com."
  )
}
if (!is_not_cran && vendor_exists && nzchar(env_features)) {
  message(paste(
    c(
      "",
      "NOTE: the vendored sources cover the default build only, so the optional",
      "backend(s) requested through ICEBERGR_CARGO_FEATURES will be downloaded",
      "from crates.io and github.com. This build therefore needs network access.",
      ""
    ),
    collapse = "\n"
  ))
}

# Two separate decisions, previously made by one condition.
#
# `-j 2` keeps us inside CRAN's limit on parallelism, which cargo would
# otherwise blow past by defaulting to the number of logical CPUs. That limit
# applies to any build CRAN runs, whether or not it happens to be using the
# vendored archive -- so it is tied to NOT_CRAN, not to `use_vendor`. Tying it
# to `use_vendor` meant a CRAN build that asked for an optional backend, or one
# where the archive was missing, silently ran cargo at full width.
#
# `--offline` is the vendoring half: it can only be passed when there is an
# unpacked tree for cargo to resolve against, so it stays on `use_vendor`.
.cran_flags <- paste(
  c(
    if (!is_not_cran) "-j 2",
    if (use_vendor) "--offline"
  ),
  collapse = " "
)

# rustls-native-certs reads the macOS system trust store through the Security
# framework, and reqwest's proxy detection pulls in SystemConfiguration. Decided
# here rather than with `ifeq` in the template, so that the generated Makevars
# stays free of the GNU make extensions R CMD check warns about.
.pkg_libs_extra <- if (identical(Sys.info()[["sysname"]], "Darwin")) {
  "-framework Security -framework CoreFoundation -framework SystemConfiguration"
} else {
  ""
}

# cargo compiles the C inside vendored crates (zstd, aws-lc's assembly) against
# whatever SDK is installed. When that is newer than the deployment target R
# itself was built for -- routine on macOS, where the SDK runs ahead of the R
# binary -- the linker emits "was built for newer 'macOS' version" for every
# object file, and R CMD check turns that into an install WARNING.
#
# The warning is one-directional: it fires only when an object targets a
# *newer* OS than the link does. Building for an older one is always accepted.
# So the target does not have to be guessed exactly -- it only has to be no
# newer than R's.
#
# R records its own in etc/Makeconf, so prefer that. When the flag is absent
# there -- in which case R is taking clang's SDK-derived default and there is no
# number to read -- fall back to the floor for the architecture, which is what
# the CRAN builds of R use anyway: 11.0 for arm64 (macOS 11 is the first release
# that ran on it at all) and 10.13 for x86_64.
.macos_export <- ""
if (identical(Sys.info()[["sysname"]], "Darwin")) {
  makeconf <- file.path(R.home("etc"), "Makeconf")
  target <- if (file.exists(makeconf)) {
    flags <- readLines(makeconf, warn = FALSE)
    found <- unlist(regmatches(
      flags,
      regexpr("-mmacosx-version-min=[0-9][0-9.]*", flags)
    ))
    if (length(found)) sub("^-mmacosx-version-min=", "", found[[1L]]) else ""
  } else {
    ""
  }
  if (!nzchar(target)) {
    arch <- Sys.info()[["machine"]]
    target <- if (identical(arch, "arm64") || identical(arch, "aarch64")) {
      "11.0"
    } else {
      "10.13"
    }
    message(
      "R states no macOS deployment target; using the ", arch, " floor instead."
    )
  }
  if (nzchar(target)) {
    message("Building Rust against MACOSX_DEPLOYMENT_TARGET=", target, ".")
    # No trailing backslash: the template supplies the line continuation, so an
    # empty substitution still leaves the recipe as one shell invocation.
    .macos_export <- paste0("export MACOSX_DEPLOYMENT_TARGET=", target, " &&")
  }
}

.profile <- if (is_debug) "" else "--release"
.clean_targets <- if (is_debug) "" else "$(TARGET_DIR)"
.libdir <- if (is_debug) "debug" else "release"

mv_fp <- if (is_windows) "src/Makevars.win.in" else "src/Makevars.in"
mv_ofp <- if (is_windows) "src/Makevars.win" else "src/Makevars"

if (file.exists(mv_ofp)) {
  message("Cleaning previous `", mv_ofp, "`.")
  invisible(file.remove(mv_ofp))
}

mv_txt <- readLines(mv_fp, warn = FALSE)

new_txt <- gsub("@CRAN_FLAGS@", .cran_flags, mv_txt)
new_txt <- gsub("@TARGET@", .target, new_txt)
new_txt <- gsub("@FEATURES@", .features, new_txt)
new_txt <- gsub("@USE_VENDOR@", if (use_vendor) "true" else "false", new_txt)
new_txt <- gsub("@PKG_LIBS_EXTRA@", .pkg_libs_extra, new_txt)
new_txt <- gsub("@MACOS_EXPORT@", .macos_export, new_txt)
new_txt <- gsub("@PROFILE@", .profile, new_txt)
new_txt <- gsub("@CLEAN_TARGET@", .clean_targets, new_txt)
new_txt <- gsub("@LIBDIR@", .libdir, new_txt)

# Every placeholder has to have been substituted. An unsubstituted one is not
# inert: it survives into src/Makevars as a literal, make passes it to cargo as
# an argument, and the build fails several minutes later complaining about
# something like `@NEW_THING@` with no hint that a template and this script have
# drifted apart. The two sets agree today; this is what keeps them agreeing when
# the next option is added to one and not the other.
leftover <- unique(unlist(regmatches(
  new_txt, gregexpr("@[A-Z_][A-Z_0-9]*@", new_txt)
)))
if (length(leftover)) {
  stop(paste(
    c(
      "",
      "-------------------- [UNSUBSTITUTED PLACEHOLDER] --------------------",
      paste0("`", mv_fp, "` contains placeholders that `tools/config.R` does"),
      "not substitute:",
      "",
      paste("  ", leftover, collapse = "\n"),
      "",
      "Add a `gsub()` for each, next to the others above.",
      "---------------------------------------------------------------------"
    ),
    collapse = "\n"
  ))
}

message("Writing `", mv_ofp, "`.")
con <- file(mv_ofp, open = "wb")
writeLines(new_txt, con, sep = "\n")
close(con)

message("`tools/config.R` has finished.")
