# Changing rows that are there: deletes, overwrites and upserts.

#' Delete rows from an Iceberg table
#'
#' Deletes the rows for which `where` is `TRUE`, as `DELETE` does in SQL. Rows for which it is
#' `NA` stay. Keeping the others with `dplyr::filter(data, !(amount < 0))` is not the same: that
#' drops the rows without an amount as well.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param where Which rows to delete: a condition on the table's columns, which can say what
#'   `filter` can in [icebergr_scan()]. `TRUE` deletes every row. There is no default.
#' @param compression,properties The Parquet compression of the files that are written again,
#'   and what to record in the new snapshot's summary, both as in [icebergr_append()].
#' @param conflict What to do if another writer has changed such rows, or added some, since
#'   `tbl` was opened. `"error"` (the default) changes nothing, and is an error of class
#'   `icebergr_concurrent_commit`. `"retry"` makes the change to the table as it is by then, as
#'   often as it takes, for half an hour at most or what the table's
#'   `commit.retry.total-timeout-ms` says.
#' @param branch The branch to change, by name, instead of the table's current state, which is
#'   the branch `main`. See [icebergr_fast_forward()].
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it: `tbl <- icebergr_delete(tbl, amount < 0)`.
#'
#'   What was done is said in a message of class `icebergr_rows_changed`. A program finds the
#'   numbers in the condition's fields: `deleted`, `files_rewritten` and `files_removed`. If no
#'   row matches, nothing is committed and `tbl` comes back as it was.
#'
#' @details
#' A data file is never changed. One with rows that go is written again without them, and one
#' in which all rows go is taken out of the table, unread if its partition says so. One commit
#' puts the new files in the place of the old, so a reader sees all of the change or none of
#' it. Files that cannot have such rows, by their partition or by the smallest and largest
#' values recorded for them, are left alone. Deleting what the table is partitioned by is
#' therefore quick, and deleting a few rows of every file writes the whole table again.
#'
#' Nothing is gone from the storage yet. The earlier snapshots still have the rows, and
#' [icebergr_rollback()] brings them back. They are deleted for good when
#' [icebergr_expire_snapshots()] has removed those snapshots together with their files.
#'
#' Other writers can go on while this runs. What they change elsewhere in the table, such as rows
#' that they add to another partition, is kept. See `conflict` for the rest.
#'
#' @seealso [icebergr_overwrite()] to put others in their place, [icebergr_upsert()] to update
#'   rows by their key.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_count(tbl)
#' tbl <- icebergr_delete(tbl, id <= 3)
#' icebergr_count(tbl)
#'
#' # The snapshot before still has them.
#' before <- icebergr_snapshots(tbl)$snapshot_id[[2]]
#' icebergr_count(icebergr_scan(tbl, snapshot_id = before))
#' @export
icebergr_delete <- function(tbl, where, compression = NULL, properties = NULL,
                            conflict = c("error", "retry"), branch = NULL) {
  tbl <- live_table(tbl)
  where <- rlang::enquo(where)
  if (rlang::quo_is_missing(where) || rlang::quo_is_null(where)) {
    abort(c(
      "Say which rows to delete, with `where`.",
      i = "`where = TRUE` deletes every row."
    ))
  }
  conflict <- rlang::arg_match(conflict)
  settings <- write_settings(tbl, NULL, compression, properties, branch = branch)
  where <- where_json(where, tbl)

  change_rows(tbl, conflict, function(tbl, ...) rs_table_delete(ptr_of(tbl), settings, where), function(done) {
    if (is.na(done$deleted)) {
      "Deleted the rows. How many is not known, because a file of them could not be read."
    } else if (done$deleted > 0) {
      paste0("Deleted ", counted(done$deleted, "row"), ".")
    } else {
      "No row matches `where`, so nothing was changed."
    }
  })
}

#' Replace rows of an Iceberg table
#'
#' Takes rows out of a table and puts others in, in one commit. Which ones go is up to you:
#' every row, those that a condition is `TRUE` for, or the partitions that the new rows are in.
#'
#' @inheritParams icebergr_append
#' @inheritParams icebergr_delete
#' @param where Which rows to replace: a condition on the table's columns, as in
#'   [icebergr_delete()]. Every row, unless this or `partitions` is given. The rows of `data`
#'   need not fit the condition.
#' @param partitions `"dynamic"` replaces each partition that `data` has rows for, whole, and
#'   leaves the others alone. That is what a job wants which computes a day again.
#' @param conflict What to do if another writer has changed the rows to replace, or added some,
#'   since `tbl` was opened. `"error"` (the default) changes nothing, and is an error of class
#'   `icebergr_concurrent_commit`. `"retry"` makes the change to the table as it is by then, as
#'   often as it takes, for half an hour at most or what the table's
#'   `commit.retry.total-timeout-ms` says. An Arrow stream can be read only once, so it needs
#'   `"error"`.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it: `tbl <- icebergr_overwrite(tbl, x)`.
#'
#'   What was done is said in a message of class `icebergr_rows_changed`. A program finds the
#'   numbers in the condition's fields: `deleted`, `added`, `files_rewritten` and
#'   `files_removed`.
#'
#' @details
#' The new rows are written as [icebergr_append()] writes them, with the same rules for columns
#' and types. The old ones go as with [icebergr_delete()]: files that have rows to keep are
#' written again, the snapshots before still have the old rows, and what other writers do
#' elsewhere in the table is kept.
#'
#' If `data` has no rows, the rows to replace are deleted and none are added. With
#' `partitions = "dynamic"` nothing changes then, since no partition is named.
#'
#' `partitions = "dynamic"` needs a table that is partitioned, and all files of it to have the
#' partitioning that it has now; see [icebergr_partitions()].
#'
#' @seealso [icebergr_write()] with `mode = "overwrite"`, which creates the table if there is
#'   none.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' sales <- data.frame(day = as.Date("2026-12-01") + c(0, 0, 1), amount = c(10, 20, 30))
#' tbl <- icebergr_write(catalog, "shop.sales", sales, partition_by = "day")
#'
#' # One day, computed again.
#' again <- data.frame(day = as.Date("2026-12-01"), amount = 31)
#' tbl <- icebergr_overwrite(tbl, again, partitions = "dynamic")
#' icebergr_collect(tbl)
#'
#' # The rows that a condition is TRUE for.
#' tbl <- icebergr_overwrite(tbl, data.frame(day = as.Date("2026-12-02"), amount = 29),
#'   where = amount == 30
#' )
#'
#' # Everything.
#' tbl <- icebergr_overwrite(tbl, sales)
#' icebergr_collect(tbl)
#' @export
icebergr_overwrite <- function(tbl, data, where = NULL, partitions = NULL,
                               compression = NULL, properties = NULL,
                               max_partitions = 1000L, evolve = FALSE,
                               cast = c("exact", "lossy"), conflict = c("error", "retry"),
                               branch = NULL) {
  tbl <- live_table(tbl)
  where <- rlang::enquo(where)
  cast <- rlang::arg_match(cast)
  conflict <- rlang::arg_match(conflict)
  check_bool(evolve, "evolve")
  if (!is.null(partitions) && !identical(partitions, "dynamic")) {
    abort("`partitions` must be \"dynamic\", or NULL.")
  }
  if (!is.null(partitions) && !rlang::quo_is_null(where)) {
    abort("Use either `where` or `partitions` to say which rows to replace, not both.")
  }
  settings <- write_settings(tbl, data, compression, properties, max_partitions, cast, branch)
  where <- if (!rlang::quo_is_null(where)) where_json(where, tbl)
  data <- rows_to_write(data)
  check_rereadable(data, conflict)

  overwrite <- with_rows(data, evolve, fill = TRUE, function(tbl, rows, new) {
    rs_table_overwrite(ptr_of(tbl), rows, new, settings, where, dynamic = !is.null(partitions))
  })
  change_rows(tbl, conflict, overwrite, function(done) {
    if (done$added == 0 && done$dynamic) {
      return(NULL)
    }
    if (is.na(done$deleted)) {
      return(paste0(
        "Added ", counted(done$added, "row"), ". How many they replace is not known, because a ",
        "file of the old ones could not be read."
      ))
    }
    if (done$added == 0 && done$deleted == 0) {
      return("`data` has no rows, and there was none to replace, so nothing was changed.")
    }
    if (done$added == 0) {
      return(paste0("Deleted ", counted(done$deleted, "row"), ", and `data` has none to add."))
    }
    if (done$deleted == 0) {
      return(paste0("Added ", counted(done$added, "row"), ". There was none to replace."))
    }
    paste0("Replaced ", counted(done$deleted, "row"), " with ", counted(done$added), ".")
  }, list(dynamic = !is.null(partitions)))
}

#' Update rows by their key, and add new ones
#'
#' For each row of `data`, the row of the table that has the same key makes way for it. If
#' there is none, the row is added. All of that is one commit.
#'
#' @inheritParams icebergr_overwrite
#' @param by The columns of the key, which tells rows apart: `"id"`, or `c("site", "day")`.
#'   The table's identifier columns unless given; [icebergr_schema()] shows whether it has any,
#'   and [icebergr_update_schema()] sets them.
#' @param update,insert Whether to replace the rows whose key the table has, and to add those
#'   whose key it does not have. With one of them `FALSE`, such rows of `data` are left out.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it: `tbl <- icebergr_upsert(tbl, x, by = "id")`.
#'
#'   What was done is said in a message of class `icebergr_rows_changed`. A program finds the
#'   numbers in the condition's fields: `added`, `updated`, `unchanged`, `left_out`, `deleted`,
#'   `files_rewritten` and `files_removed`.
#'
#' @details
#' A row that the table has exactly as it is in `data` is left alone. So the same call made
#' again changes nothing, and a job that failed can simply be run once more.
#'
#' `data` needs the columns of the key, and may lack others. Those keep their value in the rows
#' that are updated, and are `NA` in the ones that are added. So a data frame with the key and one
#' more column, and `insert = FALSE`, changes that column alone.
#'
#' Every row of `data` needs a value in the key's columns, and no two rows may have the same
#' key. If several rows of the table have it, the one from `data` takes the place of them all,
#' for which it needs every column.
#'
#' `data` is kept in memory while the table is searched. Only files that may have one of the keys,
#' by the smallest and largest values recorded for them, are read, and only those with rows
#' that change are written again. So this is quickest if the table is partitioned or sorted by a
#' column of the key.
#'
#' The snapshots before still have the old rows; see [icebergr_delete()].
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' tbl <- icebergr_write(catalog, "shop.stock", data.frame(item = c("pen", "ink"), n = c(5L, 2L)))
#'
#' delivery <- data.frame(item = c("ink", "nib"), n = c(9L, 40L))
#' tbl <- icebergr_upsert(tbl, delivery, by = "item")
#' icebergr_collect(tbl)
#' tbl <- icebergr_upsert(tbl, delivery, by = "item")
#'
#' # A new column, for the rows that it is known for.
#' places <- data.frame(item = c("pen", "ink"), shelf = c("A1", "B7"))
#' tbl <- icebergr_upsert(tbl, places, by = "item", evolve = TRUE)
#' icebergr_collect(tbl)
#' @export
icebergr_upsert <- function(tbl, data, by = NULL, update = TRUE, insert = TRUE,
                            compression = NULL, properties = NULL,
                            max_partitions = 1000L, evolve = FALSE,
                            cast = c("exact", "lossy"), conflict = c("error", "retry"),
                            branch = NULL) {
  tbl <- live_table(tbl)
  cast <- rlang::arg_match(cast)
  conflict <- rlang::arg_match(conflict)
  check_bool(update, "update")
  check_bool(insert, "insert")
  check_bool(evolve, "evolve")
  if (!update && !insert) {
    abort("One of `update` and `insert` must be TRUE, or there is nothing to do.")
  }
  by <- key_columns(tbl, by)
  settings <- write_settings(tbl, data, compression, properties, max_partitions, cast, branch)
  data <- rows_to_write(data)
  check_rereadable(data, conflict)

  upsert <- with_rows(data, evolve, function(tbl, rows, new) {
    rs_table_upsert(ptr_of(tbl), rows, new, settings, by, update, insert)
  })
  change_rows(tbl, conflict, upsert, function(done) {
    # Rust stops there if there are no rows.
    if (is.null(done$added)) {
      return(NULL)
    }
    did <- c(
      if (done$added) paste("added", counted(done$added, "row")),
      if (done$updated) paste("updated", if (done$added) counted(done$updated) else counted(done$updated, "row"))
    )
    if (!length(did)) did <- "nothing to change"
    c(
      paste0(sentence_case(paste(did, collapse = " and ")), "."),
      i = if (done$unchanged) {
        paste0("The table already has ", counted(done$unchanged, "row"), " of `data`.")
      },
      i = if (done$left_out) {
        paste0(
          counted(done$left_out, "row"), " left out, since the table ",
          if (update) "does not have the key and `insert` is FALSE." else "has the key and `update` is FALSE."
        )
      }
    )
  })
}

# A condition on the columns of `tbl`, captured with enquo(), as JSON for Rust.
#' @noRd
where_json <- function(where, tbl, call = rlang::caller_env()) {
  of <- filter_columns(
    filter_schema(tbl),
    otherwise = paste(
      "To choose rows by anything else, name them by their keys, as in `where = id %in% ids`.",
      "icebergr_scan(unsupported = \"local\") finds those."
    ),
    call = call
  )
  filter_to_json(translate_filter(where, of, rlang::quo_get_env(where)))
}

# The columns that tell rows apart: `by`, checked, or the table's identifier.
#' @noRd
key_columns <- function(tbl, by, call = rlang::caller_env()) {
  schema <- rs_table_schema(ptr_of(tbl), NULL)
  if (is.null(by)) {
    by <- schema$name[schema$identifier]
    if (!length(by)) {
      abort(
        c(
          "Say which columns tell the rows apart, with `by`.",
          i = paste(
            "The table has no identifier columns, which it is otherwise done by.",
            "icebergr_update_schema(tbl, identifier = \"id\") sets them."
          )
        ),
        call = call
      )
    }
  }
  if (!is.character(by) || !length(by) || anyNA(by) || !is.null(names(by))) {
    abort("`by` must name columns, as in \"id\" or c(\"site\", \"day\").", call = call)
  }
  by <- text_for_rust(by)
  quoted <- function(x) paste(encodeString(unique(x), quote = "\""), collapse = ", ")
  if (anyDuplicated(by)) {
    abort(paste0("`by` names ", quoted(by[duplicated(by)]), " more than once."), call = call)
  }
  if (length(missing <- setdiff(by, schema$name))) {
    abort(
      c(
        paste0("`by` names what is not a column of the table: ", quoted(missing), "."),
        i = paste0("The table has: ", paste(schema$name, collapse = ", "), ".")
      ),
      call = call
    )
  }
  type <- sub("<.*$", "", schema$field_type[match(by, schema$name)])
  # The same variant can be written in more than one way, and what has no type has no values.
  unfit <- type %in% c("struct", "list", "map", "variant", "unknown")
  if (any(unfit)) {
    abort(
      paste0(
        "Rows cannot be told apart by ", quoted(by[unfit]), ", which ",
        if (type[unfit][[1L]] == "unknown") "has no values yet" else paste("is a", type[unfit][[1L]]), "."
      ),
      call = call
    )
  }
  by
}

#' @noRd
check_rereadable <- function(data, conflict, call = rlang::caller_env()) {
  if (conflict == "retry" && !is.data.frame(data)) {
    abort(
      c(
        "`conflict = \"retry\"` may have to write `data` more than once, and a stream can be read only once.",
        i = "Collect it into a data frame first."
      ),
      call = call
    )
  }
}

# A function of a table that hands `data` to `write(tbl, rows, new)`, with the addresses of a
# stream of its rows and of the schema of the columns that the table does not have. `gained` are
# columns that the table has by now and did not have when it was opened: with `fill`, they are
# NA in the rows, as in an append.
#' @noRd
with_rows <- function(data, evolve, write, fill = FALSE, call = rlang::caller_env()) {
  force(call)
  function(tbl, gained = character()) {
    if (fill && length(gained)) data[setdiff(gained, in_utf8(names(data)))] <- NA
    new <- if (evolve) new_columns(data, read_schema(tbl)$name)
    # Both must outlive the call, which reads from them.
    rows <- export_stream(data, call)
    new <- if (!is.null(new)) export_schema(new, call)
    write(tbl, rows$addr, new$addr)
  }
}

# Change rows that are there. `change(tbl)` does it, through one of the bindings in rewrite.rs
# and upsert.rs, and `say(done)` words what came of it; `NULL` is for nothing to write.
#' @noRd
change_rows <- function(tbl, conflict, change, say, more = list(), call = rlang::caller_env()) {
  make <- function() if (conflict == "retry") again_if_in_the_way(tbl, change) else change(tbl)
  # committed() evaluates this where it can tell what a failure means.
  out <- committed(tbl, (done <- make())$ptr, call = call)
  if (is.null(out)) out <- tbl

  fields <- c(deleted = "deleted", rewritten = "files_rewritten", dropped = "files_removed", ignored = "left_out")
  done <- done[names(done) != "ptr"]
  known <- names(done) %in% names(fields)
  names(done)[known] <- fields[names(done)[known]]
  done$deleted[is.nan(done$deleted)] <- NA_real_
  said <- say(c(done, more))
  if (is.null(said)) {
    return(warn_no_rows(out))
  }
  files <- c(
    if (done$files_rewritten) paste(counted(done$files_rewritten, "file"), "written again"),
    if (done$files_removed) paste(counted(done$files_removed, "file"), "removed")
  )
  if (length(files)) said <- c(said, i = paste0(paste(files, collapse = ", "), "."))
  rlang::inject(rlang::inform(said, class = "icebergr_rows_changed", !!!done))
  out
}

# Evaluate `change(tbl, gained)` until no other writer's commit is in the way of it, each time
# on the table as it is by then. That one was means that it made progress, so this ends.
#' @noRd
again_if_in_the_way <- function(tbl, change) {
  half_an_hour <- 30 * 60 * 1000
  until <- Sys.time() + commit_setting(tbl, "commit.retry.total-timeout-ms", half_an_hour) / 1000
  columns <- function(tbl) with(rs_table_schema(ptr_of(tbl), NULL), stats::setNames(field_id, name))
  opened <- columns(tbl)
  gained <- character()
  repeat {
    out <- tryCatch(change(tbl, gained), icebergr_concurrent_commit = function(e) e)
    if (!inherits(out, "condition")) {
      return(out)
    }
    tbl <- new_icebergr_table(rs_same_table(ptr_of(tbl)), own(tbl, "catalog"))
    now <- columns(tbl)
    # A name that means another column by now is not what the caller wrote.
    if (Sys.time() > until || !identical(now[names(opened)], opened)) rlang::cnd_signal(out)
    gained <- setdiff(names(now), names(opened))
  }
}

# "1 row", "1,234 rows", or without `what` the number alone.
#' @noRd
counted <- function(n, what = NULL) {
  number <- format(n, big.mark = ",", decimal.mark = ".", scientific = FALSE)
  if (is.null(what)) number else paste0(number, " ", what, if (n != 1) "s")
}
