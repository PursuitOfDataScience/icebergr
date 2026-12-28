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
  committed(tbl, rs_update_properties(ptr_of(tbl), names(set), unname(set), unset))
}

#' Change a table's columns
#'
#' Adds, drops, renames, widens, moves and documents columns, in one commit. Iceberg
#' tells columns apart by an id and not by name or position, so no data file is written
#' again: rows from before a column was added have `NA` in it, and a renamed column keeps
#' its values.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param add A data frame whose columns are the columns to add; only their
#'   names and types are used, exactly as [icebergr_create_table()] uses them.
#'   A zero-row data frame is the usual way to say it:
#'   `data.frame(score = double())`.
#' @param drop A character vector of column names to drop.
#' @param types A named character vector of Iceberg types. For a new column, any type, as in
#'   [icebergr_create_table()]. For a column that the table has, a wider one: an `int` can
#'   become a `long`, a `float` a `double`, and a `decimal` one with more digits and as many
#'   decimal places.
#' @param doc A named character vector of documentation. `NA` removes it.
#' @param parent The name of a struct column to add the new columns inside,
#'   rather than at the top level. A list or a map that holds structs works too.
#' @param rename A named character vector of columns to rename, as `c(new = "old")`, the
#'   way `dplyr::rename()` takes them.
#' @param move A named character vector that says where to put columns: `"first"`,
#'   `"last"`, `"before:x"` or `"after:x"`, as in `c(id = "first", note = "after:id")`.
#'   They are moved in this order.
#' @param optional Names of `required` columns that may have `NA` from now on.
#' @param identifier Names of the columns that together identify a row, instead of the ones
#'   that do now, or `character()` for none. They have to be `required`, and floating-point
#'   numbers cannot be among them. Iceberg records them and leaves it to writers to keep
#'   them unique.
#' @param default What columns hold where nobody says, as a named list with a single value for
#'   each: `list(status = "new", score = 0)`. It takes a table of format version 3; see
#'   [icebergr_upgrade_format()]. For a column of `add` it is what every row has that is in the
#'   table. For any column it is what rows get that are added from now on by data without that
#'   column. `NA` takes a default away.
#' @param required Names of columns of `add` that are never `NA`. The rows that are in the table
#'   need a value too, so each of them needs a `default`.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Dropping and renaming come first and go by the names that the columns have now, so two
#' columns can swap their names. New columns come next. Everything else goes by the names
#' that the columns have after that.
#'
#' A field inside a column has the name of the column in front of its own: `"place.lat"` in a
#' struct, `"tags.element"` in a list, `"scores.value"` in a map. In `rename`, the new name
#' can be given with it or without: `c("place.latitude" = "place.lat")`.
#'
#' Added columns are optional unless they are `required`. A `default` is a note in the table's
#' metadata, so it costs nothing, however many rows there are. What rows from before the column
#' have stays what it was when the default changes later, and an `NA` in the data stays `NA`.
#'
#' A column that the table is partitioned or sorted by, or that identifies its rows, can be
#' dropped once it is not: see [icebergr_update_partitions()], [icebergr_update_sort_order()]
#' and `identifier`.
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
#' tbl <- icebergr_write(catalog, "db.events", data.frame(cust = 1:2, legacy = c("a", "b")))
#'
#' tbl <- icebergr_update_schema(
#'   tbl,
#'   add = data.frame(score = double()),
#'   drop = "legacy",
#'   rename = c(customer = "cust"),
#'   types = c(customer = "long"),
#'   doc = c(customer = "Number in the shop's register")
#' )
#' icebergr_schema(tbl)
#' tbl <- icebergr_append(tbl, data.frame(customer = 3, score = 9.5))
#' icebergr_collect(tbl)
#'
#' # A column that every row has a value in, those from before too.
#' tbl <- icebergr_upgrade_format(tbl, version = 3)
#' tbl <- icebergr_update_schema(
#'   tbl,
#'   add = data.frame(status = character()),
#'   required = "status",
#'   default = list(status = "new")
#' )
#' icebergr_collect(tbl)
#' @export
icebergr_update_schema <- function(tbl, add = NULL, drop = NULL, types = NULL,
                                   doc = NULL, parent = NULL, rename = NULL,
                                   move = NULL, optional = NULL, identifier = NULL,
                                   default = NULL, required = NULL) {
  tbl <- live_table(tbl)
  check_string(parent, "parent")
  drop <- check_names_chr(drop, "drop")
  rename <- check_named_chr(rename, "rename")
  types <- check_named_chr(types, "types")
  doc <- check_named_chr(doc, "doc", na = TRUE)
  move <- parse_moves(move)
  optional <- check_names_chr(optional, "optional")
  if (!is.null(identifier)) identifier <- check_names_chr(identifier, "identifier")
  default <- check_defaults(default)
  required <- check_names_chr(required, "required")
  if (!is.null(add) && !is.data.frame(add) && !inherits(add, "nanoarrow_schema")) {
    abort("`add` must be a data frame, or an Arrow schema, of the columns to add.")
  }
  if (is.data.frame(add) && !ncol(add)) {
    add <- NULL
  }
  if (is.null(add) && !is.null(parent)) {
    abort("`parent` is where to put the columns of `add`, which has none.")
  }

  # `types` and `doc` are for the new columns, by their own names or with that of the parent
  # in front, and for those that the table has.
  new <- if (is.data.frame(add)) names(add) else names(add$children)
  own <- function(nm) {
    if (is.null(parent)) {
      return(nm)
    }
    before <- paste0(parent, ".")
    ifelse(startsWith(nm, before), substring(nm, nchar(before) + 1L), nm)
  }
  is_new <- function(nm) {
    nm <- own(nm)
    nm %in% new | vapply(nm, function(x) any(startsWith(x, paste0(new, "."))), NA, USE.NAMES = FALSE)
  }
  of_new <- function(x) {
    x <- x[is_new(names(x)) & !is.na(x)]
    stats::setNames(x, own(names(x)))
  }
  if (length(old <- required[!is_new(required)])) {
    abort(c(
      paste0("`required` names what is not in `add`: ", paste(encodeString(old, quote = "\""), collapse = ", "), "."),
      i = "A column that the table has cannot become required: a row may have `NA` in it."
    ))
  }
  overrides <- column_overrides_json(
    types = of_new(types), required = own(required), doc = of_new(doc)
  )
  types <- types[!is_new(names(types))]
  doc <- doc[!is_new(names(doc))]

  if (is.null(add) && is.null(identifier) &&
    !sum(lengths(list(drop, rename, types, doc, move$column, optional, default)))) {
    return(tbl)
  }
  changes <- paste0("{", paste(c(
    if (!is.null(parent)) paste0('"parent":', json_string(parent)),
    paste0('"drop":', json_array(json_strings(drop))),
    paste0('"rename":', json_tuples(rename, names(rename))),
    paste0('"types":', json_tuples(names(types), types)),
    paste0('"doc":', json_tuples(names(doc), doc)),
    paste0('"optional":', json_array(json_strings(optional))),
    if (!is.null(identifier)) paste0('"identifier":', json_array(json_strings(identifier))),
    paste0('"move":', json_tuples(move$column, move$place, move$other))
  ), collapse = ","), "}")
  holder <- if (!is.null(add)) export_schema(add)
  row <- if (length(default)) export_stream(default, environment())
  committed(tbl, rs_update_schema(ptr_of(tbl), holder$addr, overrides, changes, row$addr))
}

#' `default`, a value for each of some columns, as a data frame with one row
#' @noRd
check_defaults <- function(x, call = rlang::caller_env()) {
  if (is.null(x)) {
    return(NULL)
  }
  x <- as.list(x)
  if (length(x) && (is.null(names(x)) || !all(nzchar(names(x))) || anyNA(names(x)) || anyDuplicated(names(x)))) {
    abort(
      c("`default` must name each column once.", i = "As in `default = list(status = \"new\", score = 0)`."),
      call = call
    )
  }
  x <- lapply(x, function(value) {
    # A raw vector is a single value of a column of bytes.
    if (is.null(value)) NA else if (is.raw(value)) list(value) else value
  })
  many <- names(x)[lengths(x) != 1L | vapply(x, is.data.frame, NA)]
  if (length(many)) {
    abort(
      paste0("`default` must have a single value for ", encodeString(many[[1L]], quote = "\""), "."),
      call = call
    )
  }
  structure(x, class = "data.frame", row.names = 1L)
}

#' `move`, taken apart: each column, where it goes, and what it is to be beside
#' @noRd
parse_moves <- function(x, call = rlang::caller_env()) {
  x <- check_named_chr(x, "move", call = call)
  place <- sub(":.*$", "", x)
  other <- ifelse(grepl(":", x, fixed = TRUE), sub("^[^:]*:", "", x), NA_character_)
  ok <- ifelse(is.na(other), place %in% c("first", "last"), place %in% c("before", "after") & nzchar(other))
  if (!all(ok)) {
    abort(
      c(
        paste0("Cannot read ", encodeString(x[!ok][[1L]], quote = "\""), " in `move`."),
        i = "A place is \"first\", \"last\", \"before:x\" or \"after:x\", where x is a column."
      ),
      call = call
    )
  }
  list(column = names(x), place = unname(place), other = unname(other))
}

#' Change what a table is partitioned by
#'
#' Adds and drops partition fields. Files that are there stay as they are, under the
#' partitioning they were written with, and files written from now on have the new one. A
#' filter skips what it can in both.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param add Partition fields to add, as in `partition_by` of [icebergr_create_table()]:
#'   `"month(day)"`, or `c(by_month = "month(day)")` to give the field a name.
#' @param drop Partition fields to drop, by their names in [icebergr_partitions()] or as they
#'   are written in `add`.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Repartitioning is one commit that changes metadata only, whatever the size of the table.
#' [icebergr_partitions()] with `all = TRUE` shows how many data files each partitioning
#' still has.
#'
#' A field is named as Java names it: `day_month` for `"month(day)"`, `id_bucket_16` for
#' `"bucket(16, id)"`, with the number in it, since the same column can be put in other
#' buckets later. A field that an earlier partitioning of the table had is that field again.
#'
#' In a table of format version 1, a field that is dropped stays in the partitioning with the
#' transform `void`, which is `NA` for every file: that version tells fields apart by their
#' position.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' days <- as.Date("2026-12-01") + 0:59
#' tbl <- icebergr_write(
#'   catalog, "db.visits", data.frame(day = days, n = 1:60),
#'   partition_by = "day(day)"
#' )
#'
#' # A file per day is too many. A file per month will do from now on.
#' tbl <- icebergr_update_partitions(tbl, add = "month(day)", drop = "day(day)")
#' tbl <- icebergr_append(tbl, data.frame(day = days + 60, n = 1:60))
#' icebergr_partitions(tbl, all = TRUE)
#' @export
icebergr_update_partitions <- function(tbl, add = NULL, drop = NULL) {
  tbl <- live_table(tbl)
  columns <- rs_table_schema(ptr_of(tbl), NULL)$name
  add <- partition_spec_json(add, arg = "add", columns = columns, later = TRUE)
  drop <- check_names_chr(drop, "drop")
  if (identical(add, "[]") && !length(drop)) {
    return(tbl)
  }
  current <- rs_table_partitions(ptr_of(tbl), FALSE)
  frame <- environment()
  drop <- vapply(drop, function(text) {
    if (text %in% current$name) {
      return(text)
    }
    field <- parse_partition_field(text, "", "drop", columns, call = frame)
    at <- which(current$source_name == field$source & current$transform == field$transform)
    if (length(at)) current$name[[at[[1L]]]] else text
  }, "", USE.NAMES = FALSE)
  changes <- paste0('{"add":', add, ',"drop":', json_array(json_strings(drop)), "}")
  committed(tbl, rs_update_partitions(ptr_of(tbl), changes))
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
#' @param delete_files Whether to delete the files that only the expired snapshots needed. This
#'   is what frees space, and it cannot be undone. With `FALSE`, the default, only metadata
#'   changes, and [icebergr_remove_orphans()] can delete the files later.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#'   With `delete_files`, a message of class `icebergr_files_deleted` says what was deleted, and
#'   its condition has the numbers as `snapshots`, `files` and `bytes`. A file that could not be
#'   deleted is a warning of class `icebergr_files_left`, since the snapshots are expired by
#'   then.
#'
#' @details
#' Some things to know:
#'
#' * With `delete_files`, a file goes only if no remaining snapshot, branch or tag needs it.
#'   A read of an expired snapshot that is still under way, here or on another computer, fails
#'   then. Files that [icebergr_add_files()] made part of the table are deleted like all others.
#'   Do not use it for a table that is registered in two catalogs, of which each has its own
#'   snapshots.
#' * The current snapshot and the head of every branch and tag are never
#'   expired; naming one in `snapshot_ids` is an error.
#' * Naming `snapshot_ids` alone expires exactly those. Age-based expiry runs
#'   only when `older_than` says so, or when nothing is named at all.
#' * A tag or branch that another writer puts on an old snapshot in the very
#'   moment in which it is expired can be lost with it if the catalog is a REST
#'   server, since Iceberg's protocol has no check for that.
#'
#' A table with `gc.enabled = false` refuses, as it does in every engine.
#'
#' @seealso [icebergr_remove_orphans()] for files that are left over from anything else.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' history <- icebergr_snapshots(tbl)
#' nrow(history)
#'
#' # Expire the first snapshot by id; the current one is kept.
#' tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = history$snapshot_id[[1]])
#' nrow(icebergr_snapshots(tbl))
#'
#' # Keep the last month, and free the space that everything before it took.
#' month_ago <- Sys.time() - as.difftime(30, units = "days")
#' tbl <- icebergr_expire_snapshots(tbl, older_than = month_ago, delete_files = TRUE)
#' @export
icebergr_expire_snapshots <- function(tbl, older_than = NULL, retain_last = NULL,
                                      snapshot_ids = NULL, delete_files = FALSE) {
  tbl <- live_table(tbl)
  check_bool(delete_files, "delete_files")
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
    older_ms <- round(as.numeric(instant(older_than, "older_than", "\"table\", or NULL")) * 1000)
  }

  done <- NULL
  out <- committed(tbl, (done <- rs_expire_snapshots(
    ptr_of(tbl),
    older_than_ms = older_ms,
    table_default = table_default,
    retain_last = if (is.null(retain_last)) NULL else as.integer(retain_last),
    snapshot_ids = ids,
    delete_files = delete_files
  ))$ptr)
  if (delete_files) tell_expired(done)
  out
}

#' Upgrade a table's format version
#'
#' Iceberg has three versions of its table format. A later one can hold more, and is read by
#' fewer engines. This is a change of the table's metadata only, and there is no way back.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param version The format version to upgrade to, `2` (the default) or `3`.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' **Version 2** is what every current engine reads, and what new tables have. Rows can be
#' deleted from it with delete files, as other engines do.
#'
#' **Version 3** gives each row a number that it keeps for as long as it is in the table, also
#' when an update or a compaction moves it to another file. `select = c("id", "_row_id",
#' "_last_updated_sequence_number")` in [icebergr_scan()] reads it, and with it the number of the
#' commit that last changed the row. Rows that were there before the upgrade get theirs with the
#' next commit that adds or removes rows.
#'
#' In version 3 columns can have a default; see [icebergr_update_schema()]. It also has types
#' for values of any shape (`variant`), for places (`geometry` and `geography`), for times to
#' the nanosecond (`timestamp_ns` and `timestamptz_ns`), and for a column that has no values yet
#' (`unknown`); see `vignette("types", package = "icebergr")`.
#'
#' Make sure first that whatever else reads the table knows version 3.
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
  if (!is.numeric(version) || length(version) != 1L || !version %in% c(2, 3)) {
    abort("`version` must be 2 or 3.")
  }
  current <- rs_table_format_version(ptr_of(tbl))
  if (current >= version) {
    if (current > version) {
      abort(paste0("The table is already format version ", current, "; versions cannot go down."))
    }
    return(tbl)
  }
  committed(tbl, rs_upgrade_format(ptr_of(tbl), as.integer(version)))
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
  json <- sort_order_json(by, arg = "by", columns = rs_table_schema(ptr_of(tbl), NULL)$name)
  committed(tbl, rs_replace_sort_order(ptr_of(tbl), json))
}
