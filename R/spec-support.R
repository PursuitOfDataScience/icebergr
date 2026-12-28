# What this build supports, reported honestly and programmatically.

# Kept as data rather than prose so that it can be tested, and so that a user can
# check a capability before relying on it instead of discovering the gap at
# runtime.
feature_matrix <- function() {
  tibble::tribble(
    ~feature, ~supported, ~reason,
    "Read table (Arrow)", TRUE, NA_character_,
    "Arrow stream out", TRUE, "nanoarrow::as_nanoarrow_array_stream() on a scan or table, and icebergr_scan_batches() for bounded memory",
    "Copy into DuckDB", TRUE, "icebergr_to_duckdb() copies what a scan returns into a table of a connection, when duckdb and DBI are installed",
    "Predicate pushdown", TRUE, NA_character_,
    "Projection pushdown", TRUE, NA_character_,
    "Row group pruning", TRUE, NA_character_,
    "Metadata columns", TRUE, "_file, _pos, _spec_id and _partition can be selected, and the numbers of rows in format version 3",
    "Snapshot time travel", TRUE, NA_character_,
    "Timestamp time travel", TRUE, "icebergr_scan(as_of =) reads the snapshot that was the current one at that time, by the table's history",
    "Branch and tag reads", TRUE, "icebergr_scan(ref =) and icebergr_refs()",
    "Manage branches and tags", TRUE, "icebergr_create_tag(), icebergr_create_branch() and icebergr_drop_ref()",
    "Rollback", TRUE, "icebergr_rollback() makes an earlier snapshot the current one and deletes nothing, so it can be undone",
    "Snapshot history", TRUE, NA_character_,
    "Citations of what was read", TRUE, "icebergr_cite() names the snapshot and has a checksum of its rows, which icebergr_verify() compares",
    "Metadata tables", TRUE, "Files with column statistics, manifests, references and the metadata log, read from the manifests without opening data files",
    "Append writes", TRUE, NA_character_,
    "Add existing Parquet files", TRUE, "icebergr_add_files() makes files part of a table where they are, a Hive table's among them",
    "Streaming appends", TRUE, "An Arrow stream is written batch by batch, and a failed append removes the files it wrote",
    "Row-level deletes (write)", TRUE, "icebergr_delete() writes the files that have such rows again without them (copy on write), and writes no delete files",
    "Overwrite writes", TRUE, "icebergr_overwrite() replaces all rows, those that a condition names, or the partitions of the new rows",
    "MERGE / upsert", TRUE, "icebergr_upsert() updates the rows that have the same key, adds the others and leaves equal ones alone",
    "Writes to a branch", TRUE, "branch = in every function that changes rows, and icebergr_fast_forward() to publish it",
    "Create table", TRUE, "With a partition spec, sort order, properties, Iceberg types R cannot infer, required columns and format version 1, 2 or 3",
    "Partitioned table creation", TRUE, NA_character_,
    "Append to a partitioned table", TRUE, "Partition values come from iceberg-rust's transforms, which the package's tests check against the Iceberg specification's reference values",
    "Table write properties", TRUE, "write.parquet.*, write.target-file-size-bytes, write.data.path and write.object-storage.enabled govern the files an append writes",
    "Sorted writes", TRUE, "A data frame is sorted by the table's sort order before it is written; a stream is written as it arrives",
    "Create and drop namespaces", TRUE, NA_character_,
    "Namespace properties", TRUE, "Not in a directory catalog, where a namespace is only a directory",
    "Drop and purge tables", TRUE, "A directory catalog drops a table only with purge = TRUE, since the table is its directory",
    "Rename tables", TRUE, "Not in a directory catalog, whose tables record their files by absolute path",
    "Register existing table", TRUE, NA_character_,
    "REST catalog", TRUE, "?icebergr_first_connection has the addresses of several products",
    "Signed REST requests (AWS SigV4)", NA, "For the REST catalogs of AWS Glue and S3 Tables; requires the optional 's3' Cargo feature, which the r-universe binaries include",
    "Storage keys from the catalog", NA, "Asked for with each table and renewed before they end; requires the 's3', 'gcs' or 'azure' Cargo feature, all of which the r-universe binaries include",
    "Row filters and masks of a catalog", FALSE, "Not applied by this version of icebergr, which refuses a table of which a catalog shows an account only a part",
    "In-process memory catalog", TRUE, NA_character_,
    "Directory catalog", TRUE, "icebergr's own: Spark's Hadoop layout, atomic commits on local and POSIX shared filesystems",
    "AWS Glue catalog", NA, "Requires the optional 'glue' Cargo feature",
    "Object storage (S3)", NA, "Requires the optional 's3' Cargo feature, which the r-universe binaries include",
    "Google Cloud Storage", NA, "Requires the optional 'gcs' Cargo feature, which the r-universe binaries include",
    "Azure Data Lake Storage", NA, "Requires the optional 'azure' Cargo feature, which the r-universe binaries include",
    "Read positional deletes", TRUE, "Applied by iceberg-rust during the scan",
    "Read equality deletes", TRUE, "Applied by iceberg-rust during the scan, except when the equality field is a list or a map column, which it refuses",
    "Nested types (read/write)", TRUE, "struct and list round trip; a struct arrives as a data frame column. A map column can be created, but writing map values needs the 'arrow' package: nanoarrow cannot build a map array on its own",
    "uuid and fixed columns", TRUE, "A uuid reads as its canonical string and is written from one; fixed and binary read as blob",
    "Variant columns", TRUE, "JSON text in R, both ways; DuckDB gets them as its own type",
    "Geometry and geography columns", TRUE, "A blob of well-known binary, both ways, which sf and wk read; files are not skipped by where a place is",
    "Exact decimals", TRUE, "decimal = \"character\" in icebergr_collect(); the default double holds about 15 digits",
    "Decimal predicates", TRUE, NA_character_,
    "Nanosecond timestamps", TRUE, "Read, written and filtered, but R's POSIXct is a double of seconds, so sub-microsecond precision is lost and nanoarrow warns on every such read",
    "Time of day (hms)", TRUE, "Written as Iceberg time (microseconds) and read back as hms",
    "Filters on fields of a struct", TRUE, "As in `filter = place$lat > 40`; the fields inside a list or a map cannot be filtered",
    "Reading a single field of a struct", FALSE, "iceberg-rust reads a struct column as a whole; select it and take the field in R",
    "Table properties (read)", TRUE, NA_character_,
    "Table properties (write)", TRUE, NA_character_,
    "Add and drop columns", TRUE, "An added column can be required if it has a default",
    "Defaults of columns", TRUE, "In format version 3, for a whole column with single values and not for a field inside one",
    "Rename, retype or reorder columns", TRUE, "int widens to long, float to double, and a decimal to more digits; no data file is rewritten",
    "Partition evolution", TRUE, "icebergr_update_partitions(); files that are there stay under the partitioning they were written with",
    "Snapshot expiry", TRUE, "`delete_files = TRUE` also deletes the files that only the expired snapshots needed",
    "Orphan file removal", TRUE, "icebergr_remove_orphans() lists files that no snapshot needs, and deletes them if asked to",
    "Compaction", TRUE, "icebergr_compact() puts small files together, in the table's sort order, and takes deleted rows out of the files",
    "Format version upgrade", TRUE, "To version 2 or 3; there is no way back",
    "Sort order replacement", TRUE, NA_character_,
    "dplyr verbs", TRUE, "filter(), select(), rename(), relocate() and slice_head() are lazy; count(), distinct() and pull() read the columns they name; ?icebergr_dplyr has the others",
    "Handles survive serialisation", TRUE, "A handle restored by readRDS() or sent to a parallel worker reads the same snapshot, with credentials from that session's environment",
    "targets pipelines", TRUE, "icebergr_tar_format() stores a table's snapshot, so what depends on it runs again when the table has changed",
    "Hadoop/filesystem catalog", FALSE, "Not implemented in iceberg-rust; the directory catalog reads and writes Spark's Hadoop layout",
    "Row limit pushdown", TRUE, "No more files are opened, nor more of their pages read, than it takes to have so many rows; with a filter, files are read until enough rows match",
    "Table encryption", FALSE, "Not exposed by this version of icebergr",
    "Spec v1 tables", TRUE, NA_character_,
    "Spec v2 tables", TRUE, NA_character_,
    "Spec v3 tables", TRUE, "Rows keep their numbers through every change; deletion vectors are applied and not written"
  )
}

#' What this build of icebergr supports
#'
#' Reports the supported Iceberg spec versions and a feature-by-feature matrix,
#' resolved against the optional Cargo features this particular binary was
#' compiled with. Checking here is more reliable than inferring from the
#' documentation, because optional features change what is available.
#'
#' @return A list with class `icebergr_spec_support`:
#'   \describe{
#'     \item{`iceberg_rust_version`}{The `iceberg-rust` this build contains: a
#'       release, or `"0.11.0+224f0a5"` for a revision of the development branch
#'       after that release, which is kept at
#'       <https://github.com/PursuitOfDataScience/iceberg-rust>.}
#'     \item{`arrow_version`}{The version of the Rust `arrow` crate the
#'       interchange layer was built against.}
#'     \item{`spec_versions`}{Iceberg table spec versions that can be read and
#'       written.}
#'     \item{`catalogs`}{Catalog types available in this build.}
#'     \item{`storage`}{Storage backends available in this build: `"local"`,
#'       and `"s3"`, `"gcs"` and `"azure"` when compiled in.}
#'     \item{`cargo_features`}{Optional Cargo features compiled in.}
#'     \item{`features`}{A tibble of `feature`, `supported` and `reason`.
#'       `supported` is `TRUE`, `FALSE`, or `NA` for something this build
#'       supports only in part, with `reason` saying which part. A feature that
#'       depends on an optional Cargo feature is resolved against this build, so
#'       it is `TRUE` or `FALSE` here and never `NA`.}
#'   }
#'
#' @examples
#' support <- icebergr_spec_support()
#' support
#'
#' # Check a capability before relying on it.
#' features <- support$features
#' features[features$feature == "Spec v3 tables", ]
#' @export
icebergr_spec_support <- function() {
  info <- build_info()

  features <- feature_matrix()

  # Resolve the build-dependent rows against what is actually compiled in.
  compiled <- info$features
  features$supported[features$feature == "AWS Glue catalog"] <- "glue" %in% compiled
  features$supported[features$feature == "Object storage (S3)"] <- "s3" %in% compiled
  features$supported[features$feature == "Signed REST requests (AWS SigV4)"] <- "s3" %in% compiled
  features$supported[features$feature == "Storage keys from the catalog"] <-
    any(c("s3", "gcs", "azure") %in% compiled)
  features$supported[features$feature == "Google Cloud Storage"] <- "gcs" %in% compiled
  features$supported[features$feature == "Azure Data Lake Storage"] <- "azure" %in% compiled

  structure(
    list(
      iceberg_rust_version = info$iceberg_rust_version,
      arrow_version = info$arrow_version,
      spec_versions = 1:3,
      catalogs = info$catalogs,
      storage = info$storage,
      cargo_features = compiled,
      features = features
    ),
    class = "icebergr_spec_support"
  )
}

#' @export
print.icebergr_spec_support <- function(x, ...) {
  cat("<icebergr_spec_support>\n")
  cat("  iceberg-rust:   ", x$iceberg_rust_version, "\n", sep = "")
  cat("  arrow (Rust):   ", x$arrow_version, "\n", sep = "")
  cat("  spec versions:  ", paste0("v", x$spec_versions, collapse = ", "), "\n", sep = "")
  cat_field("catalogs:", paste(x$catalogs, collapse = ", "))
  cat_field("storage:", paste(x$storage, collapse = ", "))
  cat_field(
    "cargo features:",
    if (length(x$cargo_features)) paste(x$cargo_features, collapse = ", ") else "<none>"
  )

  supported <- x$features[isTRUE_vec(x$features$supported), , drop = FALSE]
  # Not "not in this build": the rows that really do depend on a build option were resolved
  # to TRUE or FALSE above, so everything still NA by here is a feature this build has in part.
  partial <- x$features[is.na(x$features$supported), , drop = FALSE]
  unsupported <- x$features[isFALSE_vec(x$features$supported), , drop = FALSE]

  cat("\n  Supported (", nrow(supported), "):\n", sep = "")
  for (f in supported$feature) cat("    + ", f, "\n", sep = "")

  if (nrow(partial)) {
    cat("\n  Partial (", nrow(partial), "):\n", sep = "")
    for (i in seq_len(nrow(partial))) {
      cat_feature("~", partial$feature[[i]], partial$reason[[i]])
    }
  }

  cat("\n  Not supported (", nrow(unsupported), "):\n", sep = "")
  for (i in seq_len(nrow(unsupported))) {
    cat_feature("-", unsupported$feature[[i]], unsupported$reason[[i]])
  }

  invisible(x)
}

#' One feature and its reason, wrapped to the terminal
#'
#' The reasons are sentences, not labels. Several run past 140 characters, which
#' a terminal wraps wherever it happens to land, mid-word and without indent.
#' Wrapping here keeps the continuation aligned under the feature it belongs to.
#' @noRd
cat_feature <- function(marker, feature, reason) {
  entry <- if (is.na(reason) || !nzchar(reason)) {
    paste(marker, feature)
  } else {
    paste0(marker, " ", feature, " - ", reason)
  }
  # A floor of 40 so a very narrow terminal still produces something readable
  # rather than one word per line.
  width <- max(40L, getOption("width", 80L))
  writeLines(strwrap(entry, width = width, initial = "    ", prefix = "        "))
  invisible(NULL)
}

#' One header field, its value wrapped under itself at the terminal width
#' @noRd
cat_field <- function(label, value) {
  width <- max(40L, getOption("width", 80L))
  lead <- formatC(label, width = -16)
  writeLines(strwrap(value,
    width = width, initial = paste0("  ", lead),
    prefix = strrep(" ", 18)
  ))
  invisible(NULL)
}

#' @noRd
isTRUE_vec <- function(x) !is.na(x) & x

#' @noRd
isFALSE_vec <- function(x) !is.na(x) & !x
