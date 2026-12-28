# Bringing a table into existence, and appending to it. What changes rows that are there is in
# rewrite.R.

#' Create a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace to create: `"db"`, or `"a.b"` or `c("a", "b")` for `b` in
#'   `a`. A name that has a dot in it is one of a vector of several, or stands in [I()]:
#'   `I("a.b")`.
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
    ensure_namespace(catalog, levels[seq_len(i)])
  }

  rs_create_namespace(catalog$ptr, levels, names(props), unname(props))
  invisible(catalog)
}

#' Make a namespace that something else needs, unless it is there
#'
#' Several processes may write their first tables at the same moment, and then only one of
#' them makes the namespace, which is all that the others want.
#' @noRd
ensure_namespace <- function(catalog, levels) {
  if (!rs_namespace_exists(catalog$ptr, levels)) {
    tryCatch(
      icebergr_create_namespace(catalog, I(levels)),
      icebergr_already_exists = function(e) NULL
    )
  }
  invisible()
}

#' Drop a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace to drop. Accepts `"db"`, `"a.b"` or `c("a", "b")`.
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
      paste0("Namespace ", name_label(levels), " is not empty."),
      i = if (length(tables)) paste0("Tables: ", paste(tables, collapse = ", "), "."),
      i = if (length(children)) paste0("Namespaces: ", paste(children, collapse = ", "), "."),
      i = "Drop them first with icebergr_drop_table() and icebergr_drop_namespace()."
    ))
  }
  looking_for(namespace, rs_drop_namespace(catalog$ptr, levels), table = FALSE)
  invisible(catalog)
}

#' The properties of a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace. Accepts `"db"`, `"a.b"` or `c("a", "b")`.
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
  levels <- as_namespace(namespace)
  raw <- looking_for(namespace, rs_namespace_properties(catalog$ptr, levels), table = FALSE)
  as_result_tbl(raw)
}

#' Set and remove namespace properties
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace. Accepts `"db"`, `"a.b"` or `c("a", "b")`.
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
  levels <- as_namespace(namespace)
  looking_for(
    namespace, rs_update_namespace(catalog$ptr, levels, names(set), unname(set), unset),
    table = FALSE
  )
  invisible(catalog)
}

#' Create an Iceberg table
#'
#' The table's schema is taken from `data`, so an existing data frame is enough
#' to define one. Iceberg field ids are assigned automatically, since a data
#' frame has no concept of them.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table The table's name, `"namespace.table"` or `c("namespace", "table")`. The
#'   namespace must already exist; see [icebergr_create_namespace()].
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
#'   unless the element is named: `c(signup = "day(created_at)")`. Inside a
#'   transform, a column name that is not valid R goes in backticks:
#'   ``"day(`event-time`)"``.
#' @param sort_by The table's sort order, as a character vector of columns,
#'   each optionally wrapped as `"desc(col)"` or `"asc(col)"`, with
#'   `nulls = "first"` or `"last"` inside to override the default (first for
#'   ascending, last for descending): `c("day", "desc(amount, nulls = 'first')")`.
#' @param properties A named character vector of table properties, such as
#'   `c("write.parquet.compression-codec" = "snappy")`.
#' @param types A named character vector of Iceberg types for columns whose type
#'   R cannot express, overriding what is inferred from `data`:
#'   `c(id = "uuid", amount = "decimal(38, 2)", hash = "fixed[16]")`. `variant`, `geometry`,
#'   `geography`, `unknown`, `timestamp_ns` and `timestamptz_ns` take `format_version = 3`. A
#'   field inside a column is named with the column:
#'   `"place.lat"` in a struct, `"tags.element"` in a list, `"scores.key"` and
#'   `"scores.value"` in a map.
#' @param required Names of columns, or of fields inside them, that may never be
#'   `NA`. An append with an `NA` there is refused before anything is written.
#' @param doc A named character vector of documentation for columns, or for fields
#'   inside them.
#' @param format_version The Iceberg table format version: `2` (the default), `1` for older
#'   readers, or `3` for defaults of columns, more types and rows that keep a number of their
#'   own. [icebergr_upgrade_format()] says more, and upgrades a table later.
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

  if (!is.data.frame(data)) {
    data <- as_arrow_schema(data)
    if (is.null(data)) {
      abort("`data` must be a data frame, or an Arrow schema.")
    }
  }
  if (!is.numeric(format_version) || length(format_version) != 1L ||
    !format_version %in% 1:3) {
    abort("`format_version` must be 1, 2 or 3.")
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
    if (is_local_dir(location) && !startsWith(location, "file:")) {
      location <- absolute_path(location)
    }
    location <- as_iceberg_location(location)
  }

  columns <- if (is.data.frame(data)) in_utf8(names(data)) else names(data$children)
  if (!length(columns)) {
    abort("`data` has no columns, and a table needs at least one.")
  }
  partition_json <- partition_spec_json(partition_by, columns = columns)
  sort_json <- sort_order_json(sort_by, columns = columns)
  props <- check_named_chr(properties, "properties")
  check_table_properties(names(props), "properties")
  note_others_properties(names(props))
  if (identical(catalog$type, "rest")) {
    # A request to create a table has no field for the version, so REST servers take it
    # from this property, which iceberg-rust leaves out: a table asked for in version 1
    # came back in version 2.
    props <- c(props, "format-version" = as.character(as.integer(format_version)))
  }
  overrides_json <- column_overrides_json(types, required, doc)

  # The schema object has to outlive the call: Rust only borrows it.
  holder <- export_schema(data)
  ptr <- looking_for(table, rs_create_table(
    catalog$ptr, ident$namespace, ident$name, holder$addr, location,
    partition_json, sort_json, overrides_json, names(props), unname(props),
    as.integer(format_version)
  ))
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
#' @param table The name to register it under, `"namespace.table"` or
#'   `c("namespace", "table")`.
#' @param metadata_location The table's directory, its `metadata` directory, or
#'   one metadata file in it. Given a directory, the metadata file with the
#'   highest version is used, which is the table's current state. A location in
#'   object storage, such as `"s3://bucket/db/events/metadata/..."`, has to name
#'   the file. A local path has to exist, and may start with `file:`, as Java writes it.
#' @param confine Whether to require `metadata_location` to sit inside the
#'   catalog's own `warehouse`. `TRUE` (the default) refuses anything outside
#'   it; `FALSE` allows any path. Neither says anything about a warehouse that is not a
#'   local directory, such as one that a REST catalog knows by name or one in object
#'   storage. `"strict"` refuses the table if anything that it names is outside; see
#'   below.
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
#' `confine = "strict"` vets those too, for a table from somebody that you have no reason
#' to trust. Before it registers anything it goes through all of the table: its location,
#' the places that its properties give for new files, its earlier metadata files, its
#' files with statistics, and every snapshot's manifests, data files and delete files,
#' those of earlier states included. If one of them is outside the warehouse, with every
#' symbolic link followed, the table is refused, and no file outside is ever opened.
#' It also works for a warehouse in object storage. It reads the table with what
#' [icebergr_catalog()] was given for the storage, since a catalog hands out keys of its
#' own only for tables that it has. It takes longer the more manifests there are, and
#' vouches for the table as it is then.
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
  strict <- identical(confine, "strict")
  if (!strict && !isTRUE(confine) && !isFALSE(confine)) {
    abort("`confine` must be TRUE, FALSE or \"strict\".")
  }
  ident <- parse_identifier(table)

  # Only a local path can be checked for, or resolved, here. An `s3://` location
  # is the catalog's to find, and used to be refused outright as "No metadata
  # file" because file.exists() cannot see into a bucket.
  location <- metadata_location
  if (is_local_dir(metadata_location)) {
    path <- local_path(metadata_location)
    if (!file.exists(path)) {
      abort(paste0(
        "No metadata file at ", encodeString(metadata_location, quote = "\""), "."
      ))
    }
    if (dir.exists(path)) {
      path <- newest_metadata_file(path)
    } else {
      warn_if_not_newest(path)
    }
    # Resolved before the comparison: ".." and a symlink both make a path that
    # looks confined and is not.
    location <- as_iceberg_location(normalizePath(path, mustWork = TRUE))
  }

  # Compared only with a warehouse that is a directory here. A server's can be in object
  # storage, or be a name, which has no scheme either: "analytics" is not the directory of
  # that name that the working directory may have.
  warehouse <- catalog$warehouse
  if (strict) {
    check_all_inside(catalog, location)
    confine <- FALSE
  }
  if (confine && !is.null(warehouse) && is_local_dir(warehouse)) {
    warehouse <- local_path(warehouse)
    confine <- is_absolute(warehouse) && dir.exists(warehouse)
  } else {
    confine <- FALSE
  }
  if (confine) {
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

  scheme <- sub("^(file:(//)?)?.*$", "\\1", metadata_location)
  if (catalog$type %in% c("rest", "glue") && nzchar(scheme)) {
    # Some servers have only locations with a scheme, so one that was given is kept.
    location <- paste0(scheme, if (!startsWith(location, "/")) "/", location)
  }
  ptr <- looking_for(
    table, rs_register_table(catalog$ptr, ident$namespace, ident$name, location)
  )
  new_icebergr_table(ptr, catalog)
}

# Refuse a table that names anything outside the catalog's warehouse.
#' @noRd
check_all_inside <- function(catalog, location, call = rlang::caller_env()) {
  root <- catalog$warehouse
  is_place <- !is.null(root) && (!is_local_dir(root) || is_absolute(local_path(root)))
  if (!is_place) {
    abort(c(
      "`confine = \"strict\"` needs a warehouse to keep the table in.",
      i = if (is.null(root)) {
        "This catalog has no `warehouse`."
      } else {
        paste0(
          "This catalog's is known by its name, ", encodeString(root, quote = "\""),
          ", which does not say where it is."
        )
      }
    ), call = call)
  }
  outside <- rs_outside(catalog$ptr, location, root)
  n <- length(outside$path)
  if (n) {
    first <- lapply(outside, utils::head, n = 3L)
    named <- paste0(
      first$what, ": ", encodeString(first$path, quote = "\""),
      ifelse(nzchar(first$really), paste0(", which a link takes to ", first$really), "")
    )
    abort(c(
      "The table names files outside the catalog's warehouse, so it was not registered.",
      stats::setNames(named, rep("x", length(named))),
      x = if (n > 3L) paste("and", counted(n - 3L), "more"),
      i = paste0("The warehouse is ", encodeString(root, quote = "\""), ".")
    ), call = call)
  }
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
  "deleted-data-files", "deleted-records", "iceberg-version", "removed-delete-files",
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
#'   A stream is written batch by batch, so it need not fit in memory. The rows of a
#'   data frame are put in the table's sort order, and those of a stream stay in
#'   their own.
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
#'   `TRUE`, they join the table as optional columns, in the same commit as the rows.
#'   With `FALSE` (the default), an unknown column is an error.
#' @param cast What becomes of a value that the table's type cannot hold as it is:
#'   `"exact"` (the default) refuses the append, `"lossy"` cuts off what does not
#'   fit. See *Details*.
#' @param branch The branch to write to, by name, instead of the table's current state,
#'   which is the branch `main`. Rows there can be checked before anybody else sees them;
#'   see [icebergr_fast_forward()].
#'
#' @return An updated `icebergr_table` handle that sees the new snapshot. The
#'   handle passed in is unchanged, so reassign it: `tbl <- icebergr_append(tbl, x)`.
#'
#' @details
#' Columns are matched to the table by *name*, not position, so column order in
#' `data` does not matter. Types are cast where they differ from the table's, and
#' a value that the table's type cannot hold as it is, is an error that names its
#' column and row: 1.5 in an `int` column, 1.239 in a `decimal(9, 2)` one, a time of
#' day in a `date` one, 2 in a `boolean` one. Two roundings are not a loss: a double
#' in a `float` column, which is what that type means, and what arithmetic leaves
#' behind, so that `0.1 + 0.2` is 0.3 in a `decimal` column. A column the table
#' does not have is an error rather than being dropped silently.
#'
#' `cast = "lossy"` cuts off what does not fit instead. A number loses its fraction,
#' or is rounded to the places of its `decimal` column; a time loses its time of day;
#' any number but zero is `TRUE`. A value outside the range of its type is still an
#' error, and so is text that does not say what the column holds.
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
#' that does not fit its column or a commit another writer won, removes the files
#' the append had written. Ctrl-C does the same. The one exception is a
#' commit whose outcome the catalog cannot tell; see [icebergr_errors].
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
#' @seealso [icebergr_upsert()] to update rows by their key, [icebergr_overwrite()] to replace
#'   rows and [icebergr_delete()] to delete them.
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
                            evolve = FALSE,
                            cast = c("exact", "lossy"),
                            branch = NULL) {
  tbl <- live_table(tbl)
  cast <- rlang::arg_match(cast)
  check_bool(evolve, "evolve")
  settings <- write_settings(tbl, data, compression, properties, max_partitions, cast, branch)
  data <- rows_to_write(data)

  call <- environment()
  new <- if (evolve) new_columns(data, read_schema(tbl)$name)
  append <- function() {
    # The streams must outlive the call: Rust drains them during the append.
    holder <- export_stream(data, call)
    new_holder <- if (!is.null(new)) export_schema(new, call)
    committed(tbl, rs_table_append(ptr_of(tbl), holder$addr, new_holder$addr, settings), call = call)
  }
  out <- if (is.null(new) || !is.data.frame(data)) {
    append()
  } else {
    again_if_columns_change(append, times = 1L + commit_retries(tbl))
  }
  # Rust says so, and not nrow(data), which only a data frame has: an Arrow stream
  # carrying no batches used to be a silent no-op.
  if (is.null(out)) warn_no_rows(tbl) else out
}

# The rows to write, as what can be handed to Rust: a data frame, or an Arrow stream.
#' @noRd
rows_to_write <- function(data, call = rlang::caller_env()) {
  if (!is.data.frame(data)) {
    return(as_stream(data, call))
  }
  note_row_names(data)
  data
}

# Say that there was nothing to write. Returns `tbl`, the table as it was.
#' @noRd
warn_no_rows <- function(tbl) {
  warn(
    "`data` has no rows; the table is unchanged and no snapshot was committed.",
    class = "icebergr_no_rows"
  )
  tbl
}

# How rows are to be written, or taken out, as JSON for Rust; see `Settings` in write.rs. The
# arguments are those of `icebergr_append()`, and are checked here.
#' @noRd
write_settings <- function(tbl, data = NULL, compression = NULL, properties = NULL,
                           max_partitions = 1000L, cast = "exact", branch = NULL,
                           call = rlang::caller_env()) {
  codecs <- c("zstd", "snappy", "gzip", "lz4", "uncompressed")
  if (!is.null(compression) && !(rlang::is_string(compression) && compression %in% codecs)) {
    abort(
      paste0(
        "`compression` must be NULL, for the table's own setting, or one of ",
        paste(encodeString(codecs, quote = "\""), collapse = ", "), "."
      ),
      call = call
    )
  }
  check_count(max_partitions, "max_partitions", max = .Machine$integer.max, call = call)
  if (is.null(max_partitions) || max_partitions < 1) {
    abort("`max_partitions` must be at least 1.", call = call)
  }
  check_string(branch, "branch", call = call)
  properties <- summary_properties(properties, call = call)

  or_null <- function(x) if (is.null(x)) "null" else json_string(x)
  flag <- function(x) if (x) "true" else "false"
  paste0(
    # Whether the commit derives the next metadata file from the current one,
    # which only some catalogs do; see derives_next_metadata_location().
    '{"catalog_kind":', json_string(own(tbl, "catalog")$type),
    ',"compression":', or_null(compression),
    ',"properties":{', paste0(
      json_string(names(properties)), ":", json_string(properties),
      collapse = ","
    ), "}",
    ',"max_partitions":', format(as.integer(max_partitions), scientific = FALSE),
    ',"lossy":', flag(cast == "lossy"),
    ',"from_r":', flag(is.data.frame(data)),
    # `main` is where the table's current state is, also before anything is in it.
    ',"branch":', or_null(if (!identical(branch, "main")) branch),
    "}"
  )
}

# What goes into the summary of a snapshot: the caller's properties, checked, and which engine
# wrote it, as Spark and PyIceberg record it, unless the caller already said.
#' @noRd
summary_properties <- function(properties, call = rlang::caller_env()) {
  provenance <- c(`engine-name` = "icebergr", `engine-version` = package_version_string())
  if (is.null(properties)) {
    return(provenance)
  }
  # anyNA(names()) as well as anyNA(values): nzchar(NA) is TRUE, so an NA name
  # slipped past the emptiness check and failed inside Rust with a bare
  # "Must not be NA".
  if (!is.character(properties) || is.null(names(properties)) ||
    any(!nzchar(names(properties))) || anyNA(names(properties)) ||
    anyNA(properties)) {
    abort("`properties` must be a fully named character vector without NAs.", call = call)
  }
  # Rust collects these into a map, so a repeated name kept one of its values
  # and dropped the other without saying which.
  repeated <- unique(names(properties)[duplicated(names(properties))])
  if (length(repeated)) {
    abort(
      paste0(
        "`properties` names ", paste(encodeString(repeated, quote = "\""), collapse = ", "),
        " more than once."
      ),
      call = call
    )
  }
  reserved <- names(properties)[is_reserved_summary_key(names(properties))]
  if (length(reserved)) {
    abort(
      c(
        paste0(
          "`properties` cannot set ", paste(encodeString(reserved, quote = "\""), collapse = ", "),
          ": Iceberg writes that key into the snapshot summary itself."
        ),
        i = "Choose another name for provenance, such as \"source\" or \"job-id\"."
      ),
      call = call
    )
  }
  c(properties, provenance[!names(provenance) %in% names(properties)])
}

# Evaluate `append()` again when another writer changed the table's columns while it was
# writing: the files have the new columns under numbers that are taken. A data frame is still
# here to be written once more, which a stream is not.
#' @noRd
again_if_columns_change <- function(append, times) {
  for (i in seq_len(times)) {
    out <- tryCatch(append(), icebergr_concurrent_commit = function(e) e)
    if (!inherits(out, "condition")) {
      return(out)
    }
    if (!grepl("changed the table's columns", conditionMessage(out), fixed = TRUE)) break
  }
  rlang::cnd_signal(out)
}

# The columns of `data`, a data frame or an Arrow stream, that are not among `known`, in
# a form that a table can take them in: as optional ones, since its rows have no values
# for them. `NULL` if there are none.
#' @noRd
new_columns <- function(data, known) {
  if (is.data.frame(data)) {
    new <- !in_utf8(names(data)) %in% known
    return(if (any(new)) data[new])
  }
  columns <- data$get_schema()$children
  columns <- columns[!names(columns) %in% known]
  if (length(columns)) {
    nanoarrow::na_struct(lapply(columns, function(column) {
      # Arrow's ARROW_FLAG_NULLABLE is 2.
      nanoarrow::nanoarrow_schema_modify(column, list(flags = bitwOr(column$flags, 2L)))
    }))
  }
}

# Row names are not a column, and were dropped without a word: `mtcars` lost the names
# of its cars.
#' @noRd
note_row_names <- function(data) {
  if (is.character(attr(data, "row.names")) && !isTRUE(the$row_names_noted)) {
    the$row_names_noted <- TRUE
    rlang::inform(c(
      "Row names are not written, since an Iceberg table has only columns.",
      i = "To keep them, make them one with tibble::rownames_to_column()."
    ))
  }
}

#' The installed version of this package, as a string
#' @noRd
package_version_string <- function() {
  # It has a name before R 4.7.
  unname(getNamespaceVersion("icebergr"))
}

#' Write rows to a table, creating it if there is none
#'
#' One call for the common case of "put this data frame in that table": the
#' table is created from `data` when it does not exist, and `data` is appended.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table The table's name, `"namespace.table"` or `c("namespace", "table")`. A
#'   missing namespace is created.
#' @param data The rows to write: a data frame, or anything
#'   [icebergr_append()] accepts.
#' @param mode `"auto"` (the default) creates the table when it does not exist
#'   and appends either way; `"create"` requires that it does not exist yet;
#'   `"append"` requires that it does; `"overwrite"` creates it as well, and
#'   replaces every row of a table that exists, as [icebergr_overwrite()] does.
#' @param ... Passed to [icebergr_create_table()] when the table is created:
#'   `partition_by`, `sort_by`, `properties`, `types`, `required`, `doc`,
#'   `format_version` and `location`. Ignored, with a warning, when it already
#'   exists.
#' @param compression,snapshot_properties,max_partitions,evolve,cast Passed to
#'   [icebergr_append()] or [icebergr_overwrite()] as `compression`, `properties`,
#'   `max_partitions`, `evolve` and `cast`.
#'
#' @return An `icebergr_table` handle that sees the new rows.
#'
#' @details
#' Creating the table and adding the rows are two commits. If the rows cannot be added, the
#' table is dropped again, so that a failed call leaves no empty table. It stays only if
#' nobody can say whether they were added; see [icebergr_errors].
#'
#' `mode = "overwrite"` leaves the table with the rows of `data` and no others, also if another
#' writer adds some while it runs. The snapshots before still have the old ones.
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
#'
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 6L, day = Sys.Date()),
#'   mode = "overwrite"
#' )
#' icebergr_count(tbl)
#' @export
icebergr_write <- function(catalog, table, data,
                           mode = c("auto", "create", "append", "overwrite"),
                           ..., compression = NULL, snapshot_properties = NULL,
                           max_partitions = 1000L, evolve = FALSE,
                           cast = c("exact", "lossy")) {
  catalog <- live_catalog(catalog)
  mode <- rlang::arg_match(mode)
  cast <- rlang::arg_match(cast)
  ident <- parse_identifier(table)
  label <- name_label(ident)
  exists <- rs_table_exists(catalog$ptr, ident$namespace, ident$name)
  create_args <- list(...)

  if (exists && mode == "create") {
    abort(
      c(
        paste0("Table ", label, " already exists."),
        i = "Use mode = \"append\" or \"auto\" to add rows to it, or \"overwrite\" to replace those it has."
      ),
      class = "icebergr_already_exists"
    )
  }
  if (!exists && mode == "append") {
    abort(
      c(
        paste0("Table ", label, " does not exist."),
        i = "Use mode = \"create\" or \"auto\" to create it.",
        dots_hint(table)
      ),
      class = "icebergr_not_found"
    )
  }

  if (!exists) {
    ensure_namespace(catalog, ident$namespace)
    # All of a data frame, and not its first no rows: what a list holds is seen in it.
    prototype <- data
    if (!is.data.frame(data)) {
      data <- as_stream(data)
      prototype <- data$get_schema()
    }
    tbl <- tryCatch(
      # Not do.call(), which has an error name the whole function, and the data, as its call.
      rlang::inject(icebergr_create_table(catalog, table, prototype, !!!create_args)),
      icebergr_already_exists = function(e) if (mode == "create") rlang::cnd_signal(e)
    )
    # Another process was quicker, and these rows go into the table that it made.
    exists <- is.null(tbl)
  }
  if (exists) {
    if (length(create_args)) {
      warn(paste0(
        "Table ", label, " already exists, so ",
        paste0("`", names(create_args), "`", collapse = ", "), " had no effect."
      ))
    }
    tbl <- icebergr_table(catalog, table)
  }

  if (exists && mode == "overwrite") {
    return(icebergr_overwrite(
      tbl, data,
      compression = compression,
      properties = snapshot_properties,
      max_partitions = max_partitions,
      evolve = evolve,
      cast = cast,
      # Nobody has looked at the rows that go, so it does not matter which these are.
      conflict = if (is.data.frame(data)) "retry" else "error"
    ))
  }
  append <- function() {
    icebergr_append(
      tbl, data,
      compression = compression,
      properties = snapshot_properties,
      max_partitions = max_partitions,
      evolve = evolve,
      cast = cast
    )
  }
  if (exists) {
    return(append())
  }
  finished <- FALSE
  on.exit(if (!finished && rs_undo_create(ptr_of(tbl))) {
    rlang::inform(paste0("Table ", label, " was created for these rows, and is there without them."))
  })
  out <- withCallingHandlers(
    append(),
    # Of a table that was made just now, it is not true that nothing has changed.
    icebergr_no_rows = function(w) rlang::cnd_muffle(w),
    # The table may have them.
    icebergr_commit_unknown = function(e) finished <<- TRUE
  )
  finished <- TRUE
  out
}
