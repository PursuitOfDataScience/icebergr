# Append-only writes, plus the minimum needed to bring a table into existence.

#' Create a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace to create. Accepts `"db"` or `c("a", "b")`.
#' @param properties Optional named character vector of namespace properties,
#'   such as `c(owner = "analytics")`. A `directory` catalog stores none.
#'
#' @return `catalog`, invisibly.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
#' icebergr_list_namespaces(catalog)
#' icebergr_namespace_properties(catalog, "db")
#' @export
icebergr_create_namespace <- function(catalog, namespace, properties = NULL) {
  catalog <- live_catalog(catalog)
  levels <- as_namespace(namespace)
  props <- check_named_chr(properties, "properties")

  # An Iceberg catalog will not create "a.b" until "a" exists, so creating a
  # nested namespace in one call fails with "No such namespace". Walk the
  # parents and fill in the missing ones. The leaf is still created
  # unconditionally, so asking for a namespace that already exists is an error
  # rather than a silent no-op.
  for (i in seq_len(length(levels) - 1L)) {
    parent <- levels[seq_len(i)]
    if (!rs_namespace_exists(catalog$ptr, parent)) {
      rs_create_namespace(catalog$ptr, parent, character(), character())
    }
  }

  rs_create_namespace(catalog$ptr, levels, names(props), unname(props))
  invisible(catalog)
}

#' Drop a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace to drop. Accepts `"db"` or `c("a", "b")`.
#'
#' @return `catalog`, invisibly.
#'
#' @details
#' Only an empty namespace can be dropped: drop its tables with
#' [icebergr_drop_table()] and its child namespaces first. A non-empty one is
#' an error that names what is still in it.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "scratch")
#' icebergr_drop_namespace(catalog, "scratch")
#' icebergr_list_namespaces(catalog)
#' @export
icebergr_drop_namespace <- function(catalog, namespace) {
  catalog <- live_catalog(catalog)
  levels <- as_namespace(namespace)
  # Said here rather than left to the catalog, which may refuse a non-empty
  # namespace with nothing more than "namespace is not empty".
  tables <- tryCatch(rs_list_tables(catalog$ptr, levels), error = function(e) character())
  children <- tryCatch(rs_list_namespaces(catalog$ptr, levels), error = function(e) character())
  if (length(tables) || length(children)) {
    abort(c(
      paste0("Namespace ", paste(levels, collapse = "."), " is not empty."),
      i = if (length(tables)) paste0("Tables: ", paste(tables, collapse = ", "), "."),
      i = if (length(children)) paste0("Namespaces: ", paste(children, collapse = ", "), "."),
      i = "Drop them first with icebergr_drop_table() and icebergr_drop_namespace()."
    ))
  }
  rs_drop_namespace(catalog$ptr, levels)
  invisible(catalog)
}

#' The properties of a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace. Accepts `"db"` or `c("a", "b")`.
#'
#' @return A tibble of `name` and `value`, ordered by name.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
#' icebergr_namespace_properties(catalog, "db")
#' @export
icebergr_namespace_properties <- function(catalog, namespace) {
  catalog <- live_catalog(catalog)
  as_result_tbl(rs_namespace_properties(catalog$ptr, as_namespace(namespace)))
}

#' Set and remove namespace properties
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace. Accepts `"db"` or `c("a", "b")`.
#' @param set A named character vector of properties to set.
#' @param unset A character vector of property names to remove.
#'
#' @return `catalog`, invisibly.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
#' icebergr_update_namespace(catalog, "db", set = c(team = "data"), unset = "owner")
#' icebergr_namespace_properties(catalog, "db")
#' @export
icebergr_update_namespace <- function(catalog, namespace, set = NULL, unset = NULL) {
  catalog <- live_catalog(catalog)
  set <- check_named_chr(set, "set")
  unset <- check_names_chr(unset, "unset")
  both <- intersect(names(set), unset)
  if (length(both)) {
    abort(paste0(
      "`set` and `unset` both name ", paste(encodeString(both, quote = "\""), collapse = ", "), "."
    ))
  }
  rs_update_namespace(catalog$ptr, as_namespace(namespace), names(set), unname(set), unset)
  invisible(catalog)
}

#' Create an Iceberg table
#'
#' The table's schema is taken from `data`, so an existing data frame is enough
#' to define one. Iceberg field ids are assigned automatically, since a data
#' frame has no concept of them.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table A table identifier, `"namespace.table"`. The namespace must
#'   already exist; see [icebergr_create_namespace()].
#' @param data A data frame whose columns define the schema. No rows are written;
#'   only the column names and types are used (see [icebergr_write()] to create
#'   and fill a table in one call). An Arrow schema is also accepted.
#' @param location Where to store the table. `NULL` lets the catalog decide,
#'   which is almost always what you want. A local path is expanded and made
#'   absolute first, since it is recorded in the table's metadata as written.
#' @param partition_by Partition fields, as a character vector of Iceberg
#'   transforms in the spelling Spark SQL uses: a bare column for identity,
#'   `"year(col)"`, `"month(col)"`, `"day(col)"`, `"hour(col)"`,
#'   `"bucket(n, col)"`, `"truncate(width, col)"` or `"void(col)"`. Each
#'   partition field is named as Java names it (`col_day`, `col_bucket`, ...)
#'   unless the element is named: `c(signup = "day(created_at)")`. Such a name
#'   may hold only letters, digits and `_`, so any other character in a column's
#'   name becomes `_` in the default: `"Petal.Width"` gives `Petal_Width`. The
#'   column itself keeps its name. Inside a transform, a column name that is not
#'   valid R goes in backticks: ``"day(`event-time`)"``.
#' @param sort_by The table's sort order, as a character vector of columns,
#'   each optionally wrapped as `"desc(col)"` or `"asc(col)"`, with
#'   `nulls = "first"` or `"last"` inside to override the default (first for
#'   ascending, last for descending): `c("day", "desc(amount, nulls = 'first')")`.
#' @param properties A named character vector of table properties, such as
#'   `c("write.parquet.compression-codec" = "snappy")`.
#' @param types A named character vector of Iceberg types for columns whose type
#'   R cannot express, overriding what is inferred from `data`:
#'   `c(id = "uuid", amount = "decimal(38, 2)", hash = "fixed[16]",
#'   at = "timestamp_ns")`.
#' @param required Names of columns that may never be `NA`. An append with an
#'   `NA` there is refused before anything is written.
#' @param doc A named character vector of column documentation.
#' @param format_version The Iceberg table format version, `2` (the default) or
#'   `1` for older readers.
#'
#' @return An `icebergr_table` handle for the new, empty table.
#'
#' @section Partitioning:
#' A partitioned table stores rows with the same partition values together, so
#' a filter on the partition source column skips every other partition without
#' opening its files. [icebergr_append()] computes each row's partition values
#' with the table's transforms; they agree with the values Java, Spark and
#' PyIceberg compute, including for dates before 1970 and negative numbers,
#' which the package's own tests check against the Iceberg specification.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#'
#' tbl <- icebergr_create_table(
#'   catalog, "db.events",
#'   data.frame(id = integer(), amount = double(), at = Sys.time()[0]),
#'   partition_by = c("day(at)", "bucket(8, id)"),
#'   sort_by = "at",
#'   types = c(amount = "decimal(12, 2)"),
#'   required = "id",
#'   properties = c("write.parquet.compression-codec" = "zstd")
#' )
#' icebergr_schema(tbl)
#' icebergr_partitions(tbl)
#' @export
icebergr_create_table <- function(catalog, table, data, location = NULL,
                                  partition_by = NULL, sort_by = NULL,
                                  properties = NULL, types = NULL,
                                  required = NULL, doc = NULL,
                                  format_version = 2L) {
  catalog <- live_catalog(catalog)
  check_string(location, "location")
  ident <- parse_identifier(table)

  if (!is.data.frame(data) && !inherits(data, "nanoarrow_schema")) {
    abort("`data` must be a data frame, or an Arrow schema.")
  }
  if (!is.numeric(format_version) || length(format_version) != 1L ||
    !format_version %in% c(1, 2)) {
    abort(c(
      "`format_version` must be 1 or 2.",
      i = "iceberg-rust cannot write format version 3 tables yet."
    ))
  }

  if (!is.null(location)) {
    # An empty one reached iceberg-rust as the table's root, so the memory
    # catalog tried to create `/metadata` at the top of the filesystem.
    if (!nzchar(trimws(location))) {
      abort(c(
        "`location` must not be empty.",
        i = "Use `location = NULL` to let the catalog decide."
      ))
    }
    # A caller-supplied location may be a local path or a URI. Only a path has
    # anything to normalise: made absolute and expanded, see absolute_path(),
    # and with its separators forward, which is how Iceberg wants them.
    if (is_local_dir(location)) {
      location <- absolute_path(location)
    }
    location <- as_iceberg_location(location)
  }

  columns <- if (is.data.frame(data)) names(data) else names(data$children)
  partition_json <- partition_spec_json(partition_by, columns = columns)
  sort_json <- sort_order_json(sort_by, columns = columns)
  props <- check_named_chr(properties, "properties")
  check_table_properties(names(props), "properties")
  overrides_json <- column_overrides_json(types, required, doc)

  # The schema object has to outlive the call: Rust only borrows it.
  holder <- export_schema(data)
  ptr <- rs_create_table(
    catalog$ptr, ident$namespace, ident$name, holder$addr, location,
    partition_json, sort_json, overrides_json, names(props), unname(props),
    as.integer(format_version)
  )
  new_icebergr_table(ptr, catalog)
}

#' Register an existing table with a catalog
#'
#' Points a catalog at a table that already exists, by giving it the table's
#' metadata file or its directory. This is how a warehouse directory becomes
#' visible to an in-process `memory` catalog, which keeps no persistent registry
#' of its own. A `directory` catalog needs none of this: it finds every table
#' under its warehouse by path.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table A table identifier, `"namespace.table"`, to register it under.
#' @param metadata_location The table's directory, its `metadata` directory, or
#'   one metadata file in it. Given a directory, the metadata file with the
#'   highest version is used, which is the table's current state. A location in
#'   object storage, such as `"s3://bucket/db/events/metadata/..."`, has to name
#'   the file. A local path has to exist.
#' @param confine Whether to require `metadata_location` to sit inside the
#'   catalog's own `warehouse`. `TRUE` (the default) refuses anything outside
#'   it; `FALSE` allows any path. Ignored when the catalog has no local warehouse
#'   directory to confine against, such as a REST catalog identified by name or
#'   one whose warehouse is in object storage.
#'
#' @section Choosing the metadata file:
#' Every commit writes a new metadata file, and only the newest describes the
#' table as it is. Registering an older one reads an older state, and
#' **appending from it forks the table**: the commit derives the next version
#' from the old file, and every later commit is lost from the new history. So
#' give the directory and let icebergr pick: it chooses by the version number in
#' each file's name, never by modification time, which copying, syncing or
#' restoring a warehouse reorders. Two files with the same highest version are
#' a fork that has already happened, and are refused, naming both. A file that
#' is not the newest in its directory is registered with a warning.
#'
#' @section Registering a metadata file you did not write:
#' A metadata file names its table's `location`, its manifest list and every
#' data file, all as absolute paths, and registering it makes this package read
#' them. Those paths are not constrained by where the metadata file itself sits,
#' so a file from a shared drive or an issue attachment can point anywhere on
#' disk. With object storage compiled in it can also point at an `s3://` or
#' `https://` location, which turns opening a nominally offline `memory`-catalog
#' table into an outbound request to a host of its author's choosing.
#'
#' `confine = TRUE` is the guard: the metadata file has to be inside the
#' catalog's warehouse, which is the directory you nominated. It does not vet
#' the paths *within* the file, so treat `confine = FALSE` as equivalent to
#' running the file's author's code against your filesystem.
#'
#' @return An `icebergr_table` handle.
#'
#' @examples
#' # Build a table, then re-attach it from a second catalog, as you would in a
#' # new session: a memory catalog keeps no registry between sessions.
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = 1:3))
#' tbl <- icebergr_append(tbl, data.frame(id = 1:3))
#'
#' # The table's directory is enough: the newest metadata file is used.
#' reopened <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(reopened, "db")
#' again <- icebergr_register_table(reopened, "db.events", file.path(warehouse, "db", "events"))
#' icebergr_collect(again)
#' @export
icebergr_register_table <- function(catalog, table, metadata_location,
                                    confine = TRUE) {
  catalog <- live_catalog(catalog)
  check_string(metadata_location, "metadata_location", allow_null = FALSE)
  check_bool(confine, "confine")
  ident <- parse_identifier(table)

  # Only a local path can be checked for, or resolved, here. An `s3://` location
  # is the catalog's to find, and used to be refused outright as "No metadata
  # file" because file.exists() cannot see into a bucket.
  location <- metadata_location
  if (is_local_dir(metadata_location)) {
    if (!file.exists(metadata_location)) {
      abort(paste0(
        "No metadata file at ", encodeString(metadata_location, quote = "\""), "."
      ))
    }
    if (dir.exists(metadata_location)) {
      metadata_location <- newest_metadata_file(metadata_location)
    } else {
      warn_if_not_newest(metadata_location)
    }
    # Resolved before the comparison: ".." and a symlink both make a path that
    # looks confined and is not.
    location <- as_iceberg_location(normalizePath(metadata_location, mustWork = TRUE))
  }

  warehouse <- catalog$warehouse
  if (confine && !is.null(warehouse) &&
    !(is_local_dir(warehouse) && dir.exists(warehouse))) {
    # Nothing to compare against: the warehouse is a remote location, or a
    # name a REST server resolves. dir.exists() as well as is_local_dir(),
    # because a name has no scheme either: `warehouse = "analytics"` was
    # compared as the directory `analytics` under the working directory, so
    # every registration on such a catalog was refused.
    confine <- FALSE
  }
  if (confine && !is.null(warehouse)) {
    root <- as_iceberg_location(normalizePath(warehouse, mustWork = FALSE))
    if (!is_inside(location, root)) {
      abort(c(
        paste0(
          "The metadata file is outside the catalog's warehouse: ",
          encodeString(location, quote = "\""), "."
        ),
        i = paste0("The warehouse is ", encodeString(root, quote = "\""), "."),
        i = paste0(
          "A metadata file names absolute paths for its data, so registering ",
          "one from an untrusted source reads files of its author's choosing."
        ),
        i = "Pass `confine = FALSE` if the file is trusted."
      ))
    }
  }

  ptr <- rs_register_table(catalog$ptr, ident$namespace, ident$name, location)
  new_icebergr_table(ptr, catalog)
}

# The version a metadata file name carries: `v<N>.metadata.json` (Spark's
# Hadoop layout and the directory catalog) or `<N>-<uuid>.metadata.json` (the
# memory and REST catalogs), either possibly gzipped as `.gz.metadata.json`.
# NA for anything else.
#' @noRd
metadata_file_version <- function(files) {
  base <- basename(files)
  stem <- sub("(\\.gz)?\\.metadata\\.json$", "", base)
  ok <- grepl("\\.metadata\\.json$", base)
  hadoop <- ok & grepl("^v[0-9]+$", stem)
  uuidish <- ok & grepl("^[0-9]+-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$", stem)
  out <- rep(NA_real_, length(files))
  out[hadoop] <- as.numeric(sub("^v", "", stem[hadoop]))
  out[uuidish] <- as.numeric(sub("-.*$", "", stem[uuidish]))
  out
}

# The metadata files of a table's metadata directory, with their versions.
#' @noRd
metadata_files <- function(dir) {
  files <- list.files(dir, pattern = "\\.metadata\\.json$", full.names = TRUE)
  versions <- metadata_file_version(files)
  keep <- !is.na(versions)
  list(files = files[keep], versions = versions[keep])
}

# The current metadata file of a table, given its directory or its metadata
# directory: the highest version, refusing a tie, which is a fork.
#' @noRd
newest_metadata_file <- function(dir, call = rlang::caller_env()) {
  meta <- if (dir.exists(file.path(dir, "metadata"))) file.path(dir, "metadata") else dir
  found <- metadata_files(meta)
  if (!length(found$files)) {
    abort(
      c(
        paste0("No Iceberg metadata file in ", encodeString(meta, quote = "\""), "."),
        i = "Expected v<N>.metadata.json or <N>-<uuid>.metadata.json."
      ),
      call = call
    )
  }
  top <- max(found$versions)
  newest <- found$files[found$versions == top]
  if (length(newest) > 1L) {
    abort(
      c(
        paste0(
          "The table has ", length(newest), " different metadata files for version ",
          format(top, scientific = FALSE), ", so its history has forked."
        ),
        i = paste0("Files: ", paste(basename(newest), collapse = ", "), "."),
        i = paste(
          "Two writers each committed that version without seeing the other.",
          "Decide which to keep, move the other out of the metadata directory,",
          "and register again."
        )
      ),
      call = call
    )
  }
  newest
}

# Warn when an explicitly named metadata file is not the table's newest.
#' @noRd
warn_if_not_newest <- function(file) {
  version <- metadata_file_version(file)
  if (is.na(version)) {
    return(invisible(NULL))
  }
  found <- metadata_files(dirname(file))
  newer <- found$versions > version
  if (any(newer)) {
    warn(c(
      paste0(
        "Registering version ", format(version, scientific = FALSE), " of the table, but its ",
        "metadata directory also holds version ", format(max(found$versions), scientific = FALSE), "."
      ),
      i = "An append from an older version forks the table and loses the newer commits.",
      i = "Pass the table's directory to register its newest version."
    ))
  }
  invisible(NULL)
}

# The keys Iceberg writes into a snapshot summary itself, which a user-supplied
# property must not collide with.
#
# `operation` is a field of the summary rather than a property, so a property of
# that name was serialised as a *second* `"operation"` key in the metadata JSON.
# The append reported success, and the table could then never be loaded again:
# not reloaded, not registered, not appended to, by this package or any other
# engine, since the file no longer parses.
#
# The rest are the metrics iceberg-rust computes (the constants in its
# `spec/snapshot_summary.rs`, which are private, hence the copy). A computed one
# overwrites a colliding user value, but an append computes only what is
# positive, so a user-supplied `deleted-records` survived and was subtracted
# into `total-records`: `properties = c("deleted-records" = "7")` on a five-row
# append into a five-row table recorded a total of 3. `partitions.` is the
# prefix of the per-partition summaries it writes for a partitioned table.
reserved_summary_keys <- c(
  "operation",
  "added-data-files", "added-delete-files", "added-equality-delete-files",
  "added-equality-deletes", "added-files-size", "added-position-delete-files",
  "added-position-deletes", "added-records", "changed-partition-count",
  "deleted-data-files", "deleted-records", "removed-delete-files",
  "removed-equality-delete-files", "removed-equality-deletes",
  "removed-files-size", "removed-position-delete-files",
  "removed-position-deletes", "total-data-files", "total-delete-files",
  "total-equality-deletes", "total-files-size", "total-position-deletes",
  "total-records"
)

#' @noRd
is_reserved_summary_key <- function(keys) {
  keys %in% reserved_summary_keys | startsWith(keys, "partitions.")
}

#' Append rows to an Iceberg table
#'
#' Writes `data` as one or more new Parquet data files and commits a new
#' snapshot. Nothing already in the table is rewritten or removed.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param data A data frame, or anything [nanoarrow::as_nanoarrow_array_stream()]
#'   accepts, such as an Arrow Table, a DuckDB result or another table's scan.
#'   A stream is written batch by batch, so it need not fit in memory.
#' @param compression Parquet compression: `NULL` (the default) uses the table's
#'   `write.parquet.compression-codec` property, which is `"zstd"` unless the
#'   table says otherwise; or one of `"zstd"`, `"snappy"`, `"gzip"`, `"lz4"` and
#'   `"uncompressed"` for this append only.
#' @param properties Optional named character vector recorded in the new
#'   snapshot's summary, for provenance. Do not put credentials here: snapshot
#'   summaries are stored in table metadata and are readable by anyone who can
#'   read the table. The keys Iceberg writes into a summary itself, such as
#'   `"operation"` and `"added-records"`, are refused, since a value for one
#'   would corrupt the record of what the commit did. `engine-name` and
#'   `engine-version` are recorded as `"icebergr"` and the package version
#'   unless given here.
#' @param max_partitions The most partitions one append may write to, each of
#'   which holds an open file while the append runs. An append that would exceed
#'   it is refused before it commits, and its files are removed.
#' @param evolve Whether `data` may bring columns the table does not have. With
#'   `TRUE`, they are first added to the table as optional columns with
#'   [icebergr_update_schema()], in a commit of their own, and the append
#'   follows. With `FALSE` (the default), an unknown column is an error.
#'
#' @return An updated `icebergr_table` handle that sees the new snapshot. The
#'   handle passed in is unchanged, so reassign it: `tbl <- icebergr_append(tbl, x)`.
#'
#' @details
#' Columns are matched to the table by *name*, not position, so column order in
#' `data` does not matter. Types are cast where they differ from the table's, a
#' value the table's type cannot hold is an error rather than a silent `NA`, and
#' a column the table does not have is an error rather than being dropped
#' silently. A character column bound for a `uuid` column is parsed, and a
#' malformed value is reported with its row.
#'
#' A partitioned table gets each row's partition values computed with the
#' table's transforms, and one set of files per partition.
#'
#' The table's own `write.*` properties govern the files: the Parquet codec,
#' row-group and page sizes, the target file size, and `write.data.path` and
#' `write.object-storage.enabled` for where they go. They are the settings every
#' other engine writing the table uses.
#'
#' Appending zero rows is a no-op: it warns, and returns the table unchanged
#' rather than committing an empty snapshot that records that nothing happened.
#'
#' A failed append leaves nothing behind. Every check that can be made before
#' writing is made then; a failure part way, such as a value in a later batch
#' that does not fit its column or a commit another writer won, removes the data
#' files the append had written.
#'
#' @section Several writers at once:
#' A REST catalog's server and a `directory` catalog both commit atomically:
#' of two appends racing for the same version, one wins and the other is
#' retried on top of it, so every row lands. A `memory` catalog lives inside one
#' R process, so two processes appending through their own `memory` catalogs
#' cannot see each other's commits. icebergr checks the table's metadata
#' directory before and after committing and stops with an error when another
#' writer got there first, but cannot close that window completely: give
#' parallel jobs on a shared filesystem a `directory` catalog.
#'
#' A table registered with [icebergr_register_table()] on a `memory` or `glue`
#' catalog must also have been registered from a metadata file named the way
#' Iceberg names them, `<version>-<uuid>.metadata.json`, inside the table's own
#' `metadata` directory, because those catalogs write the next one beside it and
#' derive its name from that one. A renamed, moved or hand-made one reads fine
#' and is refused here, before anything is written.
#'
#' This is an append. Overwrites, row-level deletes and MERGE need transaction
#' actions `iceberg-rust` does not have yet; see [icebergr_spec_support()].
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#'
#' events <- data.frame(id = 1:3, amount = c(1.5, 2.5, 3.5))
#' tbl <- icebergr_create_table(catalog, "db.events", events)
#' tbl <- icebergr_append(tbl, events)
#' icebergr_collect(tbl)
#'
#' # New columns join the table as optional ones.
#' tbl <- icebergr_append(tbl, data.frame(id = 4L, amount = 4.5, note = "late"), evolve = TRUE)
#' icebergr_schema(tbl)
#' @export
icebergr_append <- function(tbl,
                            data,
                            compression = NULL,
                            properties = NULL,
                            max_partitions = 1000L,
                            evolve = FALSE) {
  tbl <- live_table(tbl)
  if (!is.null(compression)) {
    codecs <- c("zstd", "snappy", "gzip", "lz4", "uncompressed")
    if (!is.character(compression) || length(compression) != 1L ||
      !compression %in% codecs) {
      abort(paste0(
        "`compression` must be NULL, for the table's own setting, or one of ",
        paste(encodeString(codecs, quote = "\""), collapse = ", "), "."
      ))
    }
  }
  check_count(max_partitions, "max_partitions", max = .Machine$integer.max)
  if (is.null(max_partitions) || max_partitions < 1) {
    abort("`max_partitions` must be at least 1.")
  }
  check_bool(evolve, "evolve")
  check_partition_names(tbl)

  keys <- character()
  values <- character()
  if (!is.null(properties)) {
    # anyNA(names()) as well as anyNA(values): nzchar(NA) is TRUE, so an NA name
    # slipped past the emptiness check and failed inside Rust with a bare
    # "Must not be NA".
    if (!is.character(properties) || is.null(names(properties)) ||
      any(!nzchar(names(properties))) || anyNA(names(properties)) ||
      anyNA(properties)) {
      abort("`properties` must be a fully named character vector without NAs.")
    }
    # Rust collects these into a map, so a repeated name kept one of its values
    # and dropped the other without saying which.
    repeated <- unique(names(properties)[duplicated(names(properties))])
    if (length(repeated)) {
      abort(paste0(
        "`properties` names ", paste(encodeString(repeated, quote = "\""), collapse = ", "),
        " more than once."
      ))
    }
    reserved <- names(properties)[is_reserved_summary_key(names(properties))]
    if (length(reserved)) {
      abort(c(
        paste0(
          "`properties` cannot set ", paste(encodeString(reserved, quote = "\""), collapse = ", "),
          ": Iceberg writes that key into the snapshot summary itself."
        ),
        i = "Choose another name for provenance, such as \"source\" or \"job-id\"."
      ))
    }
    keys <- names(properties)
    values <- unname(properties)
  }
  # Which engine wrote a snapshot, as Spark and PyIceberg record it, unless the
  # caller already said.
  provenance <- c(`engine-name` = "icebergr", `engine-version` = package_version_string())
  provenance <- provenance[!names(provenance) %in% keys]
  keys <- c(keys, names(provenance))
  values <- c(values, unname(provenance))

  if (evolve && is.data.frame(data)) {
    extra <- setdiff(names(data), table_columns(tbl))
    if (length(extra)) {
      tbl <- icebergr_update_schema(tbl, add = data[0, extra, drop = FALSE])
    }
  }

  data <- sort_for_table(tbl, data)

  memory_guard <- identical(tbl$catalog$type, "memory")
  if (memory_guard) {
    # The catalog's own view, which includes commits this process made through
    # other handles; only a newer file on disk than that is another process.
    tbl <- new_icebergr_table(rs_table_reload(tbl$ptr), tbl$catalog)
    check_no_newer_metadata(tbl)
  }

  before <- rs_table_current_snapshot(tbl$ptr)

  # The stream must outlive the call: Rust drains it during the append.
  holder <- export_stream(data)
  ptr <- rs_table_append(
    tbl = tbl$ptr,
    stream_addr = holder$addr,
    compression = compression,
    property_keys = keys,
    property_values = values,
    # Whether the commit derives the next metadata file from the current one,
    # which only some catalogs do; see derives_next_metadata_location().
    catalog_kind = tbl$catalog$type,
    max_partitions = as.integer(max_partitions)
  )

  # Reported from what Rust actually did rather than from nrow(data), which only
  # exists for a data frame: an Arrow stream carrying no batches used to be a
  # silent no-op.
  if (identical(rs_table_current_snapshot(ptr), before)) {
    warn("`data` has no rows; the table is unchanged and no snapshot was committed.")
  }

  out <- new_icebergr_table(ptr, tbl$catalog)
  if (memory_guard) check_no_fork(out)
  out
}

# Order a data frame by the table's sort order, so the files icebergr writes
# keep the promise the order makes. Strings sort by their bytes, as Iceberg
# compares them, not by the session's collation; a stream is written as it
# arrives.
#' @noRd
sort_for_table <- function(tbl, data) {
  if (!is.data.frame(data) || nrow(data) < 2L) {
    return(data)
  }
  order_spec <- rs_table_sort_order(tbl$ptr)
  cols <- order_spec$source_name
  if (!length(cols) || anyNA(cols) || !all(cols %in% names(data)) ||
    !all(order_spec$transform == "identity")) {
    return(data)
  }
  keys <- lapply(cols, function(col) {
    v <- data[[col]]
    if (is.data.frame(v) || is.list(v)) {
      return(NULL)
    }
    # order() sorts a classed vector through xtfrm(), which bit64 does not
    # define, so an integer64 would be ordered by its raw bits: -3 after
    # -9007199254740993 in a descending sort. A double keeps its order
    # (distinct values past 2^53 may tie, which only loosens the sort). A
    # factor would sort by level order; Iceberg stores, and sorts, its labels.
    if (inherits(v, "integer64")) {
      # bit64 warns that precision is lost past 2^53; only the order is
      # wanted here, and that survives.
      v <- suppressWarnings(as.double(v))
    } else if (is.factor(v)) {
      v <- as.character(v)
    }
    v
  })
  if (any(vapply(keys, is.null, logical(1)))) {
    return(data)
  }
  descending <- order_spec$direction == "desc"
  # na.last applies to the whole call, so NULLs-first on one key and last on
  # another are honoured by ranking each key's NAs explicitly.
  ranked <- Map(function(v, desc, nulls) {
    na_key <- is.na(v)
    first <- nulls == "first"
    list(if (first) !na_key else na_key, v)
  }, keys, descending, order_spec$null_order)
  args <- unlist(ranked, recursive = FALSE)
  decreasing <- as.vector(rbind(FALSE, descending))
  idx <- do.call(order, c(args, list(method = "radix", decreasing = decreasing, na.last = TRUE)))
  out <- data[idx, , drop = FALSE]
  rownames(out) <- NULL
  out
}

#' The installed version of this package, as a string
#' @noRd
package_version_string <- function() {
  as.character(utils::packageVersion("icebergr"))
}

# The local metadata directory and version of a handle's metadata file, or NULL
# when it is not a local `<...>/metadata/<file>` the checks below can list.
#' @noRd
local_metadata <- function(tbl) {
  location <- tbl$metadata_location
  if (is.null(location) || !is_local_dir(location)) {
    return(NULL)
  }
  dir <- dirname(location)
  version <- metadata_file_version(location)
  if (is.na(version) || !dir.exists(dir)) {
    return(NULL)
  }
  list(dir = dir, version = version, file = location)
}

# Refuse an append through a memory catalog when another process has already
# committed a newer version than the catalog knows about: committing anyway
# writes a second file for the same version, and one of the two commits is
# lost from the table's history.
#' @noRd
check_no_newer_metadata <- function(tbl, call = rlang::caller_env()) {
  local <- local_metadata(tbl)
  if (is.null(local)) {
    return(invisible(NULL))
  }
  found <- metadata_files(local$dir)
  if (any(found$versions > local$version)) {
    newest <- max(found$versions)
    abort(
      c(
        paste0(
          "Another writer has committed version ", format(newest, scientific = FALSE),
          " of this table since this catalog loaded version ",
          format(local$version, scientific = FALSE), "."
        ),
        i = "Appending now would fork the table and lose one of the two commits.",
        i = paste(
          "Re-register the table's directory with icebergr_register_table() and",
          "append again, or use a `directory` catalog, which commits atomically."
        )
      ),
      class = "icebergr_concurrent_commit",
      call = call
    )
  }
  invisible(NULL)
}

# After a memory-catalog append: if another process committed the same version
# at the same time, the table has forked, and the user has to hear about it now.
#' @noRd
check_no_fork <- function(tbl, call = rlang::caller_env()) {
  local <- local_metadata(tbl)
  if (is.null(local)) {
    return(invisible(NULL))
  }
  found <- metadata_files(local$dir)
  same <- found$files[found$versions == local$version]
  if (length(same) > 1L) {
    abort(
      c(
        paste0(
          "This append committed version ", format(local$version, scientific = FALSE),
          ", and so did another writer at the same time: the table has forked."
        ),
        i = paste0("Files: ", paste(basename(same), collapse = ", "), "."),
        i = paste(
          "Each file holds only its own writer's rows. Decide which to keep,",
          "move the other out of the metadata directory, and re-run its append.",
          "A `directory` catalog commits atomically and prevents this."
        )
      ),
      class = "icebergr_concurrent_commit",
      call = call
    )
  }
  invisible(NULL)
}

#' Create a table, append to one, or both
#'
#' One call for the common case of "put this data frame in that table": the
#' table is created from `data` when it does not exist, and `data` is appended.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table A table identifier, `"namespace.table"`. A missing namespace is
#'   created.
#' @param data The rows to write: a data frame, or anything
#'   [icebergr_append()] accepts.
#' @param mode `"auto"` (the default) creates the table when it does not exist
#'   and appends either way; `"create"` requires that it does not exist yet;
#'   `"append"` requires that it does.
#' @param ... Passed to [icebergr_create_table()] when the table is created:
#'   `partition_by`, `sort_by`, `properties`, `types`, `required`, `doc`,
#'   `format_version` and `location`. Ignored, with a warning, when it already
#'   exists.
#' @param compression,snapshot_properties,evolve Passed to [icebergr_append()]
#'   as `compression`, `properties` and `evolve`.
#'
#' @return An `icebergr_table` handle that sees the new rows.
#'
#' @details
#' Creating and appending are two commits, so a table created here has two
#' snapshots: the empty table, and the append.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#'
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3, day = Sys.Date()),
#'   partition_by = "day"
#' )
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 4:5, day = Sys.Date()))
#' icebergr_count(tbl)
#' @export
icebergr_write <- function(catalog, table, data, mode = c("auto", "create", "append"),
                           ..., compression = NULL, snapshot_properties = NULL,
                           evolve = FALSE) {
  catalog <- live_catalog(catalog)
  mode <- match.arg(mode)
  ident <- parse_identifier(table)
  exists <- rs_table_exists(catalog$ptr, ident$namespace, ident$name)
  create_args <- list(...)

  if (exists && mode == "create") {
    abort(c(
      paste0("Table ", table, " already exists."),
      i = "Use mode = \"append\" or \"auto\" to add rows to it."
    ))
  }
  if (!exists && mode == "append") {
    abort(c(
      paste0("Table ", table, " does not exist."),
      i = "Use mode = \"create\" or \"auto\" to create it."
    ))
  }

  if (exists) {
    if (length(create_args)) {
      warn(paste0(
        "Table ", table, " already exists, so ",
        paste0("`", names(create_args), "`", collapse = ", "), " had no effect."
      ))
    }
    tbl <- icebergr_table(catalog, table)
  } else {
    if (!rs_namespace_exists(catalog$ptr, ident$namespace)) {
      icebergr_create_namespace(catalog, ident$namespace)
    }
    prototype <- if (is.data.frame(data)) data[0, , drop = FALSE] else nanoarrow::infer_nanoarrow_schema(data)
    tbl <- do.call(icebergr_create_table, c(list(catalog, table, prototype), create_args))
  }

  icebergr_append(
    tbl, data,
    compression = compression,
    properties = snapshot_properties,
    evolve = evolve
  )
}
