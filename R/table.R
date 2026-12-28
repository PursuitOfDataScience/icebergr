# Table handles and metadata.

#' @noRd
new_icebergr_table <- function(ptr, catalog) {
  # The identifier and metadata location are what a handle restored from disk
  # needs to find the same table, and the same state of it, again.
  ident <- rs_table_identifier(ptr)
  structure(
    list(
      ptr = ptr,
      catalog = catalog,
      ident = ident,
      metadata_location = rs_table_metadata_location(ptr)
    ),
    class = "icebergr_table"
  )
}

# The table to use: `x` itself, or a reopened copy when its pointer did not
# survive serialisation.
#
# A memory catalog keeps no registry, so the table is registered again from the
# metadata file the handle was reading, which is the same state of the table.
# Any other catalog is asked for the table by name; if it has moved on since,
# the handle now reads its current state, and says so once.
#' @noRd
live_table <- function(x, arg = "tbl", call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_table")) {
    abort(
      paste0("`", arg, "` must be a table opened with `icebergr_table()`."),
      call = call
    )
  }
  if (!ptr_is_dead(x$ptr)) {
    return(x)
  }
  if (is.null(x$catalog$recipe) || is.null(x$ident)) {
    check_live_ptr(x$ptr, "table", call = call)
  }
  tryCatch(revive_table(x), error = function(e) {
    check_live_ptr(x$ptr, "table", call = call, why = e)
  })
}

#' @noRd
revive_table <- function(x) {
  catalog <- revive_catalog(x$catalog)
  n <- length(x$ident)
  namespace <- x$ident[-n]
  name <- x$ident[[n]]
  if (identical(catalog$type, "memory") && !is.null(x$metadata_location)) {
    if (!rs_namespace_exists(catalog$ptr, namespace)) {
      icebergr_create_namespace(catalog, namespace)
    }
    ptr <- rs_register_table(catalog$ptr, namespace, name, x$metadata_location)
  } else {
    ptr <- rs_table_open(catalog$ptr, namespace, name)
    now <- rs_table_metadata_location(ptr)
    if (!identical(now, x$metadata_location)) {
      rlang::inform(
        paste0(
          "icebergr: ", paste(x$ident, collapse = "."), " has changed since this ",
          "handle was saved; it now reads the table's current state."
        ),
        .frequency = "once",
        .frequency_id = paste0("icebergr-revived-", paste(x$ident, collapse = "."))
      )
    }
  }
  new_icebergr_table(ptr, catalog)
}

#' Open an Iceberg table
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table The table's name with its namespace, `"namespace.table"`, or
#'   `"a.b.table"` in a nested namespace. A name that has a dot in it is given with
#'   each level by itself: `c("db", "daily.v2")`.
#'
#' @return An `icebergr_table` handle.
#'
#' @details
#' The handle is a snapshot of the table's metadata at the moment it was opened.
#' Appending with [icebergr_append()] returns an updated handle rather than
#' mutating this one, so a handle always reads a consistent view.
#'
#' @examples
#' # A local warehouse, so this runs offline.
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' icebergr_create_table(catalog, "db.events", data.frame(id = integer()))
#'
#' tbl <- icebergr_table(catalog, "db.events")
#' icebergr_schema(tbl)
#'
#' \dontrun{
#' # The same call against a REST catalog, which needs a server.
#' catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
#' tbl <- icebergr_table(catalog, "db.events")
#' }
#' @export
icebergr_table <- function(catalog, table) {
  catalog <- live_catalog(catalog)
  ident <- parse_identifier(table)
  ptr <- looking_for(table, rs_table_open(catalog$ptr, ident$namespace, ident$name))
  new_icebergr_table(ptr, catalog)
}

#' Whether a table exists in a catalog
#'
#' Asks the catalog directly, so an absent table is an answer rather than an
#' error to be caught.
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table The table's name, `"namespace.table"` or `c("namespace", "table")`.
#'
#' @return `TRUE` or `FALSE`.
#'
#' @details
#' A namespace that does not exist gives `FALSE` rather than an error, since it
#' cannot hold the table either way. Any other failure, such as an unreachable
#' catalog or a rejected credential, is still an error, because reporting one of
#' those as "no such table" would be a confident wrong answer.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#'
#' icebergr_table_exists(catalog, "db.events")
#' icebergr_create_table(catalog, "db.events", data.frame(id = integer()))
#' icebergr_table_exists(catalog, "db.events")
#' @export
icebergr_table_exists <- function(catalog, table) {
  catalog <- live_catalog(catalog)
  ident <- parse_identifier(table)
  rs_table_exists(catalog$ptr, ident$namespace, ident$name)
}

#' Re-read a table's metadata from its catalog
#'
#' A table handle is a snapshot of the metadata as it was when the handle was
#' opened, which is what makes a read consistent. That also means a handle never
#' sees a commit made after it: [icebergr_append()] hands back an updated handle
#' for your own writes, but a commit from another session, process or engine is
#' invisible until the metadata is read again. This is how to do that without
#' going back to the catalog by name.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A new `icebergr_table` handle seeing the table's current state. The
#'   handle passed in is unchanged, so reassign it:
#'   `tbl <- icebergr_reload(tbl)`.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' events <- data.frame(id = 1:3L)
#' tbl <- icebergr_create_table(catalog, "db.events", events)
#'
#' # A second handle on the same table, as another session would hold.
#' stale <- icebergr_table(catalog, "db.events")
#' tbl <- icebergr_append(tbl, events)
#'
#' # The second handle still sees the table as it was when it was opened.
#' nrow(icebergr_collect(stale))
#' nrow(icebergr_collect(icebergr_reload(stale)))
#' @export
icebergr_reload <- function(tbl) {
  tbl <- live_table(tbl)
  new_icebergr_table(rs_table_reload(tbl$ptr), tbl$catalog)
}

#' The properties of an Iceberg table
#'
#' Table properties are the free-form key-value settings Iceberg stores in table
#' metadata (write defaults, compaction targets, engine-specific hints), as
#' whichever engine created or last configured the table left them.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A tibble of `name` and `value`, ordered by name. A table with no
#'   properties returns zero rows.
#'
#' @details
#' Set and remove them with [icebergr_update_properties()].
#'
#' Not to be confused with the `properties` argument of [icebergr_append()],
#' which records provenance in a single snapshot's summary rather than on the
#' table.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_properties(tbl)
#' @export
icebergr_properties <- function(tbl) {
  tbl <- live_table(tbl)
  as_result_tbl(rs_table_properties(tbl$ptr))
}

#' The schema of an Iceberg table
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param snapshot_id Report the schema as it was at this snapshot rather than
#'   the current one. A character id from [icebergr_snapshots()].
#'
#' @return A tibble with one row per top-level field: `field_id`, `name`,
#'   `type` (the Iceberg type), `required`, `identifier` (whether it is one of the
#'   columns that identify a row) and `doc`.
#'
#' @details
#' Iceberg records a schema per snapshot, so a table whose columns were changed, by
#' [icebergr_update_schema()] or another engine, has more than one. `snapshot_id` is
#' how the earlier one is read, and it is also what [icebergr_scan()] resolves
#' `filter` and `select` against when it is given a `snapshot_id` or an `as_of`: a
#' column that has since been renamed or dropped is still nameable as of the snapshot
#' that had it.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_schema(tbl)
#'
#' # The schema as of the first snapshot.
#' history <- icebergr_snapshots(tbl)
#' icebergr_schema(tbl, snapshot_id = history$snapshot_id[[1]])
#' @export
icebergr_schema <- function(tbl, snapshot_id = NULL) {
  tbl <- live_table(tbl)
  raw <- rs_table_schema(tbl$ptr, as_snapshot_id(snapshot_id))
  # Rust hands the Iceberg type over as `field_type`, because `type` is a
  # keyword there and cannot name a `list!` argument. The column is `type`.
  tibble::tibble(
    field_id = raw$field_id,
    name = raw$name,
    type = raw$field_type,
    required = raw$required,
    identifier = raw$identifier,
    doc = raw$doc
  )
}

#' The partition specification of an Iceberg table
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param all Report every partitioning the table has had, not only the current one,
#'   with the number of data files that each still has. Files keep the partitioning they
#'   were written with when it changes.
#'
#' @return A tibble with one row per partition field: `spec_id`, `field_id`,
#'   `name`, `transform`, `source_id`, `source_name` and `is_default`. With `all = TRUE`
#'   also `data_files`, which counts those of the whole spec. A partitioning without
#'   fields has no row, so an unpartitioned table returns zero rows.
#'
#' @seealso [icebergr_create_table()]'s `partition_by` to create a partitioned
#'   table, and [icebergr_update_partitions()] to change what it is partitioned by.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(
#'   catalog, "db.events",
#'   data.frame(id = integer(), day = as.Date(character())),
#'   partition_by = c("day(day)", "bucket(4, id)")
#' )
#' icebergr_partitions(tbl)
#' @export
icebergr_partitions <- function(tbl, all = FALSE) {
  tbl <- live_table(tbl)
  check_bool(all, "all")
  out <- as_result_tbl(rs_table_partitions(tbl$ptr, all))
  if (all) {
    files <- rs_table_spec_files(tbl$ptr)
    out$data_files <- files$data_files[match(out$spec_id, files$spec_id)]
    out$data_files[is.na(out$data_files)] <- 0
  }
  out
}

#' The fields of each partitioning as `partition_by` takes them, by the id of its spec
#'
#' A `void` field is what a table of format version 1 keeps of one that was dropped.
#' @noRd
partitionings <- function(partitions) {
  live <- partitions$transform != "void"
  # Iceberg writes `bucket[16]` and `truncate[4]`.
  number <- sub("^.*\\[(.*)\\]$", "\\1, ", partitions$transform)
  number[!grepl("[", partitions$transform, fixed = TRUE)] <- ""
  fields <- paste0(sub("\\[.*$", "", partitions$transform), "(", number, partitions$source_name, ")")
  split(fields[live], partitions$spec_id[live])
}

#' The data files with another partitioning than the table has now, a line for each
#'
#' The manifest list is read only if the table has had more than one.
#' @noRd
older_partitionings <- function(tbl) {
  partitions <- rs_table_partitions(tbl$ptr, TRUE)
  if (all(partitions$is_default & partitions$spec_id == 0L)) {
    return(character())
  }
  # The table prints whether its storage answers or not.
  files <- tryCatch(rs_table_spec_files(tbl$ptr), error = function(e) NULL)
  by <- partitionings(partitions)
  vapply(which(!files$is_default), function(i) {
    n <- files$data_files[[i]]
    fields <- by[[as.character(files$spec_id[[i]])]]
    paste(
      format(n, big.mark = ",", decimal.mark = ".", scientific = FALSE),
      if (n == 1) "file is" else "files are",
      if (is.null(fields)) "unpartitioned" else paste("by", paste(fields, collapse = ", "))
    )
  }, "")
}

#' The sort order of an Iceberg table
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A tibble with one row per sort field, in sort order: `order_id`,
#'   `source_name`, `transform`, `direction` (`"asc"` or `"desc"`) and
#'   `null_order` (`"first"` or `"last"`). An unsorted table returns zero rows.
#'
#' @details
#' A sort order describes how the table's data is meant to be ordered within
#' each file; engines use it to plan merges and to write sorted files.
#' icebergr records one with `sort_by` in [icebergr_create_table()] or
#' [icebergr_update_sort_order()], and sorts each file it writes by it.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(
#'   catalog, "db.events", data.frame(id = integer(), at = Sys.time()[0]),
#'   sort_by = c("at", "desc(id)")
#' )
#' icebergr_sort_order(tbl)
#' @export
icebergr_sort_order <- function(tbl) {
  tbl <- live_table(tbl)
  as_result_tbl(rs_table_sort_order(tbl$ptr))
}

#' Branches and tags of an Iceberg table
#'
#' Iceberg tables carry named references to snapshots: branches, which move as
#' commits land on them, and tags, which name one snapshot for good. Every
#' table has a `main` branch once it has a snapshot.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A tibble with one row per reference: `name`, `type` (`"branch"` or
#'   `"tag"`), `snapshot_id`, and the retention settings
#'   `min_snapshots_to_keep`, `max_snapshot_age_ms` and `max_ref_age_ms` (`NA`
#'   where the table's defaults apply).
#'
#' @details
#' Read any reference with `icebergr_scan(tbl, ref = "name")`. [icebergr_create_tag()] and
#' [icebergr_create_branch()] make them, [icebergr_drop_ref()] drops them, and
#' [icebergr_rollback()] moves `main`.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_refs(tbl)
#' @export
icebergr_refs <- function(tbl) {
  tbl <- live_table(tbl)
  raw <- rs_table_refs(tbl$ptr)
  tibble::tibble(
    name = raw$name,
    type = raw$type_,
    snapshot_id = raw$snapshot_id,
    min_snapshots_to_keep = raw$min_snapshots_to_keep,
    max_snapshot_age_ms = raw$max_snapshot_age_ms,
    max_ref_age_ms = raw$max_ref_age_ms
  )
}

#' The metadata file history of an Iceberg table
#'
#' Every commit writes a new metadata file, and each one records the files
#' before it. This lists them, which is how to find the file a table was at a
#' given moment, and how to see where two writers forked a table.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A tibble of `metadata_file` and `timestamp`, oldest first, ending
#'   with the file the handle is reading. Older entries may have been pruned by
#'   the table's `write.metadata.previous-versions-max`.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_metadata_log(tbl)
#' @export
icebergr_metadata_log <- function(tbl) {
  tbl <- live_table(tbl)
  raw <- rs_table_metadata_log(tbl$ptr)
  tibble::tibble(
    metadata_file = raw$metadata_file,
    timestamp = as.POSIXct(raw$timestamp_ms / 1000, origin = "1970-01-01", tz = "UTC")
  )
}

#' The data and delete files of an Iceberg table
#'
#' Lists every live file of a snapshot from its manifests, without opening any
#' of them. This is what explains a table's layout: how many files there are,
#' how big, how they are partitioned, and the per-column statistics a filter
#' prunes on.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param snapshot_id The snapshot to list, as a character id from
#'   [icebergr_snapshots()]. `NULL` for the current one.
#'
#' @return A tibble with one row per file: `content` (`"data"`,
#'   `"position_deletes"` or `"equality_deletes"`), `file_path`, `file_format`,
#'   `spec_id`, `partition` (the partition values as a path, `NA` when
#'   unpartitioned), `record_count`, `file_size_in_bytes`, `sequence_number`,
#'   `added_snapshot_id`, `sort_order_id`, and `column_stats`, a list of tibbles
#'   with one row per column: `column`, `column_size`, `value_count`,
#'   `null_count`, `nan_count`, `lower_bound` and `upper_bound` (bounds as
#'   text).
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' files <- icebergr_files(tbl)
#' files[, c("content", "record_count", "file_size_in_bytes")]
#'
#' # Why `id > 1000` can skip the first file: its upper bound is below 1000.
#' files$column_stats[[1]]
#' @export
icebergr_files <- function(tbl, snapshot_id = NULL) {
  tbl <- live_table(tbl)
  raw <- rs_table_files(tbl$ptr, as_snapshot_id(snapshot_id))
  files <- as_result_tbl(raw$files)
  stats <- tibble::as_tibble(raw$stats)
  by_row <- split(stats[setdiff(names(stats), "row")], factor(stats$row, levels = seq_len(nrow(files))))
  files$column_stats <- unname(lapply(by_row, tibble::as_tibble))
  files
}

#' The manifests of an Iceberg table
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param snapshot_id The snapshot whose manifest list to read, as a character id
#'   from [icebergr_snapshots()]. `NULL` for the current one.
#'
#' @return A tibble with one row per manifest: `manifest_path`,
#'   `manifest_length`, `spec_id`, `content` (`"data"` or `"deletes"`),
#'   `sequence_number`, `added_snapshot_id`, and the added, existing and deleted
#'   file and row counts.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_manifests(tbl)
#' @export
icebergr_manifests <- function(tbl, snapshot_id = NULL) {
  tbl <- live_table(tbl)
  as_result_tbl(rs_table_manifests(tbl$ptr, as_snapshot_id(snapshot_id)))
}

#' Drop a table from its catalog
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param table The table's name, `"namespace.table"` or `c("namespace", "table")`.
#' @param purge Also delete the table's data and metadata files. Irreversible.
#'
#' @return `catalog`, invisibly.
#'
#' @details
#' Without `purge`, the table is removed from the catalog and its files stay
#' where they are; a REST or Glue catalog decides for itself what else to do.
#' With `purge = TRUE`, every data, delete, manifest and metadata file the table
#' references is deleted. Data files are kept when the table's `gc.enabled`
#' property is `false`, which is how a table that shares files with another
#' says so.
#'
#' A `memory` catalog only forgets the registration. A `directory` catalog has
#' no registration to forget, since the table is its directory, so it needs
#' `purge = TRUE`. It then also deletes the files that expired snapshots and failed
#' writes have left in the directory, and names whatever is not Iceberg's and stays.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' icebergr_create_table(catalog, "db.scratch", data.frame(id = 1:3))
#' icebergr_drop_table(catalog, "db.scratch", purge = TRUE)
#' icebergr_table_exists(catalog, "db.scratch")
#' @export
icebergr_drop_table <- function(catalog, table, purge = FALSE) {
  catalog <- live_catalog(catalog)
  check_bool(purge, "purge")
  ident <- parse_identifier(table)
  left <- looking_for(
    table, rs_drop_table(catalog$ptr, ident$namespace, ident$name, purge)
  )
  if (length(left)) {
    shown <- utils::head(left, 5L)
    rlang::inform(c(
      paste0(
        "Table ", name_label(ident), " is gone, and ", length(left), " file(s) in its directory are not: ",
        paste(encodeString(shown, quote = "\""), collapse = ", "),
        if (length(left) > length(shown)) paste(" and", length(left) - length(shown), "more"), "."
      ),
      i = paste(
        "They are not Iceberg's, or its data, which `gc.enabled = false` keeps. A new table can",
        "have this name once they are moved or deleted."
      )
    ))
  }
  invisible(catalog)
}

#' Rename a table
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param from,to The table's name now and then, each `"namespace.table"` or
#'   `c("namespace", "table")`. `to` may name a different namespace if the catalog
#'   allows moving tables between them.
#'
#' @return `catalog`, invisibly.
#'
#' @details
#' A rename changes the catalog entry, not the files, so it is supported by
#' REST, Glue and `memory` catalogs. A `directory` catalog refuses: its tables
#' record their files by absolute path, so moving the directory would break
#' every one of those references.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' icebergr_create_table(catalog, "db.draft", data.frame(id = 1:3))
#' icebergr_rename_table(catalog, "db.draft", "db.final")
#' icebergr_list_tables(catalog, "db")
#' @export
icebergr_rename_table <- function(catalog, from, to) {
  catalog <- live_catalog(catalog)
  a <- parse_identifier(from, "from")
  b <- parse_identifier(to, "to")
  looking_for(from, rs_rename_table(catalog$ptr, a$namespace, a$name, b$namespace, b$name))
  invisible(catalog)
}

#' Count the rows of a table or scan
#'
#' An unfiltered count of a table comes straight from its snapshot summary,
#' without reading any data, whenever that is exact: when the snapshot carries
#' no delete files. Anything else, a filtered scan or a table with deletes, is
#' counted by scanning, reading only as many columns as the count needs.
#'
#' @param x An `icebergr_table` or an `icebergr_scan`.
#'
#' @return A single number.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_count(tbl)
#' icebergr_count(icebergr_scan(tbl, filter = id > 1000))
#' @export
icebergr_count <- function(x) {
  if (inherits(x, "icebergr_table")) {
    tbl <- live_table(x, arg = "x")
    rs_check_unrestricted(tbl$ptr)
    current <- rs_table_current_snapshot(tbl$ptr)
    if (is.null(current)) {
      return(0)
    }
    snaps <- rs_table_snapshots(tbl$ptr)
    summary <- snaps$summary[match(current, snaps$snapshot_id)]
    total <- summary_number(summary, "total-records")
    deletes <- summary_number(summary, "total-delete-files")
    if (!is.na(total) && (is.na(deletes) || deletes == 0)) {
      return(total)
    }
    x <- icebergr_scan(tbl)
  }
  if (!inherits(x, "icebergr_scan")) {
    abort("`x` must be an icebergr_table or an icebergr_scan.")
  }
  count_scan(x)
}

#' @noRd
count_scan <- function(scan) {
  # One column is enough to count rows, and the narrowest one the scan already
  # needs is cheapest. A filter's own columns are read anyway.
  if (is.null(scan$select) && is.null(scan$limit)) {
    cols <- scan_schema(scan)$name
    if (length(cols)) scan$select <- cols[[1L]]
  }
  stream <- scan_stream(scan, for_r = FALSE)
  n <- 0
  repeat {
    array <- next_batch(stream)
    if (is.null(array)) break
    n <- n + array$length
    if (!is.null(scan$limit) && n >= scan$limit) {
      return(as.numeric(scan$limit))
    }
  }
  n
}

#' @export
print.icebergr_table <- function(x, ...) {
  x <- live_table(x, arg = "x")
  ident <- rs_table_identifier(x$ptr)
  schema <- icebergr_schema(x)
  snapshot <- rs_table_current_snapshot(x$ptr)
  partitions <- rs_table_partitions(x$ptr, FALSE)
  sort <- rs_table_sort_order(x$ptr)

  cat("<icebergr_table>\n")
  cat("  table:    ", paste(ident, collapse = "."), "\n", sep = "")
  cat("  location: ", rs_table_location(x$ptr), "\n", sep = "")
  cat("  format:   v", rs_table_format_version(x$ptr), "\n", sep = "")
  cat("  snapshot: ", if (is.null(snapshot)) "<none>" else snapshot, "\n", sep = "")

  cat("  columns:  ", length(schema$name), "\n", sep = "")
  n_show <- min(length(schema$name), 10L)
  if (n_show > 0L) {
    for (i in seq_len(n_show)) {
      cat("    ", schema$name[[i]], " <", schema$type[[i]], ">",
        if (schema$required[[i]]) " [required]" else "", "\n",
        sep = ""
      )
    }
    if (length(schema$name) > n_show) {
      cat("    ... and ", length(schema$name) - n_show, " more\n", sep = "")
    }
  }

  by <- unlist(partitionings(partitions))
  older <- older_partitionings(x)
  if (length(by) || length(older)) {
    cat("  partitioned by: ", if (length(by)) paste(by, collapse = ", ") else "<unpartitioned>", "\n", sep = "")
    cat(sprintf("    %s\n", older), sep = "")
  }
  if (length(sort$source_name)) {
    cat("  sorted by: ",
      paste0(sort$source_name, " ", sort$direction, collapse = ", "),
      "\n",
      sep = ""
    )
  }

  invisible(x)
}

#' Summarise an Iceberg table from its metadata
#'
#' Everything here comes from the table's metadata and its current snapshot's
#' summary, so it costs no scan, however large the table.
#'
#' @param object An `icebergr_table`.
#' @param ... Unused.
#'
#' @return An `icebergr_table_summary`, a list printed as a short report:
#'   `table`, `location`, `format_version`, `snapshot_id`, `snapshots`,
#'   `total_records`, `data_files`, `delete_files`, `total_size_bytes`,
#'   `partitioned_by`, `sorted_by`, `properties` and `last_updated`, the time of the
#'   last commit of any kind.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' summary(tbl)
#' @export
summary.icebergr_table <- function(object, ...) {
  tbl <- live_table(object, arg = "object")
  snaps <- rs_table_snapshots(tbl$ptr)
  current <- rs_table_current_snapshot(tbl$ptr)
  summary <- if (is.null(current)) "{}" else snaps$summary[match(current, snaps$snapshot_id)]
  partitions <- rs_table_partitions(tbl$ptr, FALSE)
  sort <- rs_table_sort_order(tbl$ptr)
  # Not the last snapshot, which a change of properties or columns does not make.
  updated <- rs_table_metadata_log(tbl$ptr)$timestamp_ms
  structure(
    list(
      table = paste(rs_table_identifier(tbl$ptr), collapse = "."),
      location = rs_table_location(tbl$ptr),
      format_version = rs_table_format_version(tbl$ptr),
      snapshot_id = current,
      snapshots = length(snaps$snapshot_id),
      total_records = summary_number(summary, "total-records"),
      data_files = summary_number(summary, "total-data-files"),
      delete_files = summary_number(summary, "total-delete-files"),
      total_size_bytes = summary_number(summary, "total-files-size"),
      partitioned_by = as.character(unlist(partitionings(partitions))),
      sorted_by = if (length(sort$source_name)) paste(sort$source_name, sort$direction) else character(),
      properties = length(rs_table_properties(tbl$ptr)$name),
      last_updated = as.POSIXct(updated[[length(updated)]] / 1000, origin = "1970-01-01", tz = "UTC")
    ),
    class = "icebergr_table_summary"
  )
}

#' @export
print.icebergr_table_summary <- function(x, ...) {
  num <- function(v) {
    if (is.null(v) || is.na(v)) {
      return("unknown")
    }
    format(v, big.mark = ",", decimal.mark = ".", scientific = FALSE)
  }
  cat("<icebergr_table_summary> ", x$table, "\n", sep = "")
  cat("  location:       ", x$location, "\n", sep = "")
  cat("  format:         v", x$format_version, "\n", sep = "")
  cat("  snapshot:       ", if (is.null(x$snapshot_id)) "<none>" else x$snapshot_id,
    " (", x$snapshots, " in history)\n",
    sep = ""
  )
  cat("  records:        ", num(x$total_records), "\n", sep = "")
  cat("  data files:     ", num(x$data_files), "\n", sep = "")
  cat("  delete files:   ", num(x$delete_files), "\n", sep = "")
  cat("  size:           ", num(x$total_size_bytes), " bytes\n", sep = "")
  cat("  partitioned by: ", if (length(x$partitioned_by)) paste(x$partitioned_by, collapse = ", ") else "<unpartitioned>", "\n", sep = "")
  cat("  sorted by:      ", if (length(x$sorted_by)) paste(x$sorted_by, collapse = ", ") else "<unsorted>", "\n", sep = "")
  cat("  properties:     ", x$properties, "\n", sep = "")
  cat("  last commit:    ", format(x$last_updated, "%Y-%m-%d %H:%M:%S UTC", tz = "UTC"), "\n", sep = "")
  invisible(x)
}
