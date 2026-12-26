# Metadata-only table changes. Each is one commit, and each returns a new handle
# that sees it, leaving the handle passed in as it was, the way an append does.

#' Set and remove table properties
#'
#' Table properties configure how engines write and maintain a table: the
#' Parquet codec, target file sizes, snapshot retention, commit retries, and
#' engine-specific settings.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param set A named character vector of properties to set. `TRUE`/`FALSE`
#'   and numbers are accepted and written the way Iceberg spells them.
#' @param unset A character vector of property names to remove.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' The keys Iceberg reserves for its own metadata, such as `format-version` and
#' `current-snapshot-id`, are refused; use [icebergr_upgrade_format()] for the
#' format version.
#'
#' A property that icebergr does not act on is stored all the same, for the engines that
#' do, and a message says so once in a session.
#'
#' `write.metadata.compression-codec = "gzip"` makes the metadata files of a table with
#' many snapshots or columns several times smaller. DuckDB has to be told of them:
#' `iceberg_scan(path, metadata_compression_codec = 'gzip')`.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = integer()))
#'
#' tbl <- icebergr_update_properties(tbl, set = c(
#'   "write.parquet.compression-codec" = "snappy",
#'   "history.expire.min-snapshots-to-keep" = "5"
#' ))
#' icebergr_properties(tbl)
#' @export
icebergr_update_properties <- function(tbl, set = NULL, unset = NULL) {
  tbl <- live_table(tbl)
  if (is.atomic(set) && !is.character(set) && !is.null(names(set)) && !anyNA(set)) {
    set <- vapply(as.list(set), property_value, "")
  }
  set <- check_named_chr(set, "set")
  unset <- check_names_chr(unset, "unset")
  check_table_properties(c(names(set), unset), if (length(set)) "set" else "unset")
  both <- intersect(names(set), unset)
  if (length(both)) {
    abort(paste0(
      "`set` and `unset` both name ", paste(encodeString(both, quote = "\""), collapse = ", "), "."
    ))
  }
  if (!length(set) && !length(unset)) {
    return(tbl)
  }
  note_others_properties(names(set))
  committed(tbl, rs_update_properties(tbl$ptr, names(set), unname(set), unset))
}

#' Add and drop columns
#'
#' Evolves the table's schema in one commit. Iceberg tracks columns by id, not
#' by name or position, so existing data files need no rewriting: rows written
#' before a column was added read it as `NA`, and a dropped column simply stops
#' being read.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param add A data frame whose columns are the columns to add; only their
#'   names and types are used, exactly as [icebergr_create_table()] uses them.
#'   A zero-row data frame is the usual way to say it:
#'   `data.frame(score = double())`.
#' @param drop A character vector of column names to drop.
#' @param types,doc Iceberg types and documentation for the added columns, as in
#'   [icebergr_create_table()].
#' @param parent The name of a struct column to add the new columns inside,
#'   rather than at the top level.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Added columns are optional. A required column would need a value for every
#' row already in the table, which Iceberg allows only through initial defaults
#' in format version 3.
#'
#' Renaming a column, widening its type and reordering columns are also schema
#' changes Iceberg supports, but `iceberg-rust`'s schema action adds and drops
#' only; tables another engine changed that way read normally.
#'
#' A read of the table as it is now uses its current columns, so an added
#' column is there at once, `NA` in every row written before it. A read of an
#' older snapshot shows the columns the table had then; see [icebergr_scan()].
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:2, legacy = c("a", "b")))
#'
#' tbl <- icebergr_update_schema(tbl, add = data.frame(score = double()), drop = "legacy")
#' icebergr_schema(tbl)
#' tbl <- icebergr_append(tbl, data.frame(id = 3L, score = 9.5))
#' icebergr_collect(tbl)
#' @export
icebergr_update_schema <- function(tbl, add = NULL, drop = NULL, types = NULL,
                                   doc = NULL, parent = NULL) {
  tbl <- live_table(tbl)
  check_string(parent, "parent")
  drop <- check_names_chr(drop, "drop")
  if (!is.null(add) && !is.data.frame(add) && !inherits(add, "nanoarrow_schema")) {
    abort("`add` must be a data frame, or an Arrow schema, of the columns to add.")
  }
  if (is.data.frame(add) && !ncol(add)) {
    add <- NULL
  }
  if (is.null(add) && !length(drop)) {
    return(tbl)
  }
  if (is.data.frame(add)) {
    existing <- if (is.null(parent)) rs_table_schema(tbl$ptr, NULL)$name else character()
    clash <- intersect(names(add), setdiff(existing, drop))
    if (length(clash)) {
      abort(c(
        paste0("The table already has ", paste(encodeString(clash, quote = "`"), collapse = ", "), "."),
        i = "Drop it in the same call, or give the new column another name."
      ))
    }
  }
  overrides <- column_overrides_json(types = types, doc = doc)
  holder <- if (!is.null(add)) export_schema(add)
  committed(tbl, rs_update_schema(tbl$ptr, holder$addr, overrides, parent, drop))
}

#' Expire old snapshots
#'
#' Removes snapshots from the table's metadata, so time travel to them stops
#' working and the metadata stops growing with every commit. This is the
#' routine maintenance every Iceberg table needs once it is written to
#' regularly.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param older_than Expire snapshots committed before this time, a `POSIXct`
#'   or `Date`. `"table"` uses the table's `history.expire.max-snapshot-age-ms`
#'   (five days unless set). `NULL` (the default) expires by age only when
#'   `snapshot_ids` is also `NULL`, using the table's setting.
#' @param retain_last Always keep at least this many of the most recent
#'   snapshots of each branch, however old. `NULL` uses the table's
#'   `history.expire.min-snapshots-to-keep` (one unless set).
#' @param snapshot_ids Character ids of particular snapshots to expire, from
#'   [icebergr_snapshots()].
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Three things to know:
#'
#' * Only metadata changes. The data and manifest files of expired snapshots
#'   stay on disk; deleting the ones no remaining snapshot needs is orphan-file
#'   cleanup, a separate step.
#' * The current snapshot and the head of every branch and tag are never
#'   expired; naming one in `snapshot_ids` is an error.
#' * Naming `snapshot_ids` alone expires exactly those. Age-based expiry runs
#'   only when `older_than` says so, or when nothing is named at all.
#'
#' A table with `gc.enabled = false` refuses, as it does in every engine.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' history <- icebergr_snapshots(tbl)
#' nrow(history)
#'
#' # Expire the first snapshot by id; the current one is kept.
#' tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = history$snapshot_id[[1]])
#' nrow(icebergr_snapshots(tbl))
#' @export
icebergr_expire_snapshots <- function(tbl, older_than = NULL, retain_last = NULL,
                                      snapshot_ids = NULL) {
  tbl <- live_table(tbl)
  check_count(retain_last, "retain_last", max = .Machine$integer.max)
  if (!is.null(retain_last) && retain_last < 1) {
    abort("`retain_last` must be at least 1: the current snapshot is always kept.")
  }
  ids <- if (is.null(snapshot_ids)) {
    character()
  } else {
    vapply(as.list(snapshot_ids), as_snapshot_id, "", arg = "snapshot_ids")
  }

  table_default <- FALSE
  older_ms <- NULL
  if (is.null(older_than)) {
    table_default <- !length(ids)
  } else if (identical(older_than, "table")) {
    table_default <- TRUE
  } else {
    if (!inherits(older_than, c("POSIXt", "Date")) || length(older_than) != 1L || is.na(older_than)) {
      abort("`older_than` must be a single POSIXct or Date, \"table\", or NULL.")
    }
    when <- if (inherits(older_than, "Date")) as.POSIXct(older_than, tz = "UTC") else as.POSIXct(older_than)
    older_ms <- round(as.numeric(when) * 1000)
  }

  committed(tbl, rs_expire_snapshots(
    tbl$ptr,
    older_than_ms = older_ms,
    table_default = table_default,
    retain_last = if (is.null(retain_last)) NULL else as.integer(retain_last),
    snapshot_ids = ids
  ))
}

#' Upgrade a table's format version
#'
#' Moves a format version 1 table to version 2, which every current engine
#' reads and which row-level deletes and sequence numbers need.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param version The format version to upgrade to. Only `2` is supported:
#'   `iceberg-rust` cannot write version 3 tables yet, and a downgrade is not an
#'   Iceberg operation.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(catalog, "db.old", data.frame(id = 1L), format_version = 1)
#' tbl <- icebergr_upgrade_format(tbl, 2)
#' tbl
#' @export
icebergr_upgrade_format <- function(tbl, version = 2L) {
  tbl <- live_table(tbl)
  if (!is.numeric(version) || length(version) != 1L || !identical(as.numeric(version), 2)) {
    abort("`version` must be 2.")
  }
  current <- rs_table_format_version(tbl$ptr)
  if (current >= version) {
    if (current > version) {
      abort(paste0("The table is already format version ", current, "; versions cannot go down."))
    }
    return(tbl)
  }
  committed(tbl, rs_upgrade_format(tbl$ptr, as.integer(version)))
}

#' Replace a table's sort order
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param by The new sort order, as a character vector of columns, each
#'   optionally `"desc(col)"` or `"asc(col)"` with `nulls = "first"` or
#'   `"last"`, as for `sort_by` in [icebergr_create_table()]. `NULL` or an empty
#'   vector makes the table unsorted.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Files already written keep whatever order they have; the new order applies
#' to files written from now on, which icebergr sorts by it.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = integer(), at = Sys.time()[0]))
#' tbl <- icebergr_update_sort_order(tbl, c("at", "desc(id)"))
#' icebergr_sort_order(tbl)
#' @export
icebergr_update_sort_order <- function(tbl, by) {
  tbl <- live_table(tbl)
  json <- sort_order_json(by, arg = "by", columns = rs_table_schema(tbl$ptr, NULL)$name)
  committed(tbl, rs_replace_sort_order(tbl$ptr, json))
}
