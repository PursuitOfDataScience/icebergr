# Looking after a table: putting small files together, and deleting those that nothing needs
# any more.

#' Put small files of an Iceberg table together
#'
#' Each append adds at least one file, and a table of many small files is slow to read. This
#' writes the rows of such files again, in files of the size that the table asks for. The rows
#' themselves do not change.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param where Only files that may have rows for which this condition is `TRUE`, by their
#'   partition and by the smallest and largest values recorded for them. It is a condition on the
#'   table's columns, as in [icebergr_delete()]. So `where = day >= "2026-12-01"` leaves the days
#'   before alone.
#' @param files The files to write again, whatever their size, by their `file_path` in
#'   [icebergr_files()]. A delete file stands for the data files that it deletes rows of.
#' @param target_file_size How many bytes each file should have, such as `128 * 1024^2`. `NULL`
#'   (the default) goes by the table's `write.target-file-size-bytes`, which is 512 MB unless the
#'   table says otherwise.
#' @param dry_run With `TRUE`, the default, nothing is changed, and you see what would be done.
#' @param compression The Parquet compression of the new files, as in [icebergr_append()].
#' @param properties What to record in the new snapshot's summary, as in [icebergr_append()].
#' @param max_partitions The most partitions to write to at the same time, for files from before
#'   the table was partitioned as it is now. See [icebergr_append()].
#' @param conflict What to do if another writer has removed one of these files, or deleted rows
#'   of it, since `tbl` was opened. `"error"` (the default) changes nothing, and is an error of
#'   class `icebergr_concurrent_commit`. `"retry"` begins again with the table as it is by then,
#'   as often as it takes, for half an hour at most or what the table's
#'   `commit.retry.total-timeout-ms` says. Rows that others append are never in the way.
#' @param branch The branch to compact, by name, instead of the table's current state, which is
#'   the branch `main`.
#'
#' @return With `dry_run = TRUE`, a tibble with one row for each partition that has files to
#'   write again: `partition`, `data_files`, `delete_files`, `record_count` and
#'   `file_size_in_bytes`, and in `new_files` how many files they would become. `partition` is
#'   `NA` if the table has no partitions, and for files from before it was partitioned as it is
#'   now. These go to the partitions of today, and into how many files is not known before.
#'
#'   With `dry_run = FALSE`, an updated `icebergr_table` handle. The handle passed in is unchanged,
#'   so reassign it: `tbl <- icebergr_compact(tbl, dry_run = FALSE)`. If there was nothing to do,
#'   `tbl` comes back as it was.
#'
#'   What was found or done is said in a message as well, of class `icebergr_dry_run` or
#'   `icebergr_compacted`. A program finds the numbers in the condition's fields: `files` and
#'   `bytes`, `new_files` and `new_bytes`, and `delete_files`.
#'
#' @details
#' Files count as too small below three quarters of the size they should have, and as too large
#' above nine fifths. A partition is worth the work if it has five such files, or two that
#' together have more than one file should, or one that is too large. Spark's
#' `rewrite_data_files` goes by the same sizes. A file with rows that a delete file has deleted
#' is always written again, without them, and delete files that then apply to nothing are taken
#' out of the table. Other engines write those, and not every reader knows them.
#'
#' If the table has a sort order, each new file is sorted by it, for which the rows of a whole
#' file have to fit in memory. Otherwise the rows stay in the order of the files they come from.
#'
#' The new snapshot has the operation `replace`, which tells whoever follows the changes of the
#' table that no row is new and none is gone. Everything that was there is still in the snapshots
#' before, so the table takes more space at first. [icebergr_expire_snapshots()] with
#' `delete_files = TRUE` gives it back.
#'
#' To write every file again, for a new sort order, partitioning or compression, name them all:
#' `files = icebergr_files(tbl)$file_path`.
#'
#' @seealso [icebergr_files()] for the files that a table has, `vignette("upkeep")` for what else
#'   keeps a table quick.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
#' for (i in 2:6) tbl <- icebergr_append(tbl, data.frame(id = i * 10L + 1:3))
#'
#' icebergr_compact(tbl)
#' tbl <- icebergr_compact(tbl, dry_run = FALSE)
#' icebergr_files(tbl)$record_count
#'
#' # The six files from before go with their snapshots.
#' tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time(), delete_files = TRUE)
#' @export
icebergr_compact <- function(tbl, where = NULL, files = NULL, target_file_size = NULL,
                             dry_run = TRUE, compression = NULL, properties = NULL,
                             max_partitions = 1000L, conflict = c("error", "retry"),
                             branch = NULL) {
  tbl <- live_table(tbl)
  where <- rlang::enquo(where)
  check_bool(dry_run, "dry_run")
  conflict <- rlang::arg_match(conflict)
  if (!is.null(files) && !rlang::quo_is_null(where)) {
    abort("Use either `where` or `files` to say which files to compact, not both.")
  }
  if (!is.null(files) && (!is.character(files) || anyNA(files))) {
    abort("`files` must be paths of the table's files, as icebergr_files() has them in `file_path`.")
  }
  target_file_size <- check_file_size(target_file_size)
  settings <- write_settings(tbl, NULL, compression, properties, max_partitions, branch = branch)
  where <- if (!rlang::quo_is_null(where)) where_json(where, tbl)

  tried <- FALSE
  compact <- function(tbl, ...) {
    # When this is tried again, another writer may have replaced one of `files`.
    lenient <- tried
    tried <<- TRUE
    rs_table_compact(ptr_of(tbl), settings, where, files, lenient, target_file_size, dry_run)
  }
  if (dry_run) {
    done <- with_progress(compact(tbl))
  } else {
    make <- function() if (conflict == "retry") again_if_in_the_way(tbl, compact) else compact(tbl)
    # committed() evaluates this where it can tell what a failure means.
    out <- committed(tbl, (done <- make())$ptr)
  }

  plan <- as_result_tbl(done$plan)
  numbers <- list(
    files = sum(plan$data_files), bytes = sum(plan$file_size_in_bytes),
    new_files = if (dry_run) sum(plan$new_files) else done$new_files,
    new_bytes = if (dry_run) NA_real_ else done$new_bytes,
    delete_files = done$deletes
  )
  class <- if (dry_run) "icebergr_dry_run" else "icebergr_compacted"
  rlang::inject(rlang::inform(say_compacted(done, numbers, dry_run), class = class, !!!numbers))
  if (dry_run) plan else if (is.null(out)) tbl else out
}

# What a compaction did, or would do, in words. `done` is what rs_table_compact() returns.
#' @noRd
say_compacted <- function(done, numbers, dry_run) {
  if (!numbers$files && !numbers$delete_files) {
    size <- done$file_size
    return(c(
      if (done$there) paste0("Nothing to compact in ", counted(done$there, "file"), ".") else "Nothing to compact.",
      i = paste0(
        "Files from ", size_label(0.75 * size), " to ", size_label(1.8 * size),
        " have the right size, and a few smaller ones are not worth the work."
      )
    ))
  }
  deletes <- counted(numbers$delete_files, "delete file")
  apply <- if (numbers$delete_files == 1) "applies" else "apply"
  if (!numbers$files) {
    did <- if (dry_run) "Compacting would take " else "Took "
    said <- paste0(did, deletes, " out of the table, which ", apply, " to nothing.")
  } else {
    old <- paste0(counted(numbers$files, "file"), " (", size_label(numbers$bytes), ")")
    said <- if (dry_run && is.na(numbers$new_files)) {
      paste0("Compacting would write ", old, " again, each row to the partition where it belongs now.")
    } else if (dry_run) {
      paste0("Compacting would write ", old, " again, as ", counted(numbers$new_files), ".")
    } else if (numbers$new_files) {
      paste0(
        "Wrote ", old, " again, as ", counted(numbers$new_files), " (", size_label(numbers$new_bytes), ")."
      )
    } else {
      paste0("Took ", old, " out of the table, which had no row left.")
    }
    if (numbers$delete_files) {
      said <- c(said, i = paste0(
        deletes, if (dry_run) " would go, which " else " went, which ", apply, " to nothing then."
      ))
    }
  }
  c(said, i = if (dry_run) {
    "Nothing was changed. `dry_run = FALSE` does it."
  } else {
    "What was there before stays until its snapshots expire; see icebergr_expire_snapshots()."
  })
}

# `target_file_size`, in bytes. People think of it in megabytes, and as many files as a number of
# those would make have no end.
#' @noRd
check_file_size <- function(x, call = rlang::caller_env()) {
  if (is.null(x)) {
    return(NULL)
  }
  if (!is.numeric(x) || length(x) != 1L || is.na(x) || !is.finite(x) || x < 1e6) {
    abort(
      c(
        "`target_file_size` must be a number of bytes, a million or more.",
        i = "128 MB are `128 * 1024^2`."
      ),
      call = call
    )
  }
  as.numeric(x)
}

#' Delete files that no snapshot needs
#'
#' A write that failed half way, a process that died, and snapshots that were expired without
#' their files each leave files in a table's directory that nothing refers to. This finds them,
#' and deletes them if you say so.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param older_than Only files that are there since before this time, a `POSIXct` or `Date`.
#'   `NULL` (the default) stands for three days ago. A file that another writer is about to
#'   commit looks like one that nobody needs, so leave more time than any write takes.
#' @param dry_run With `TRUE`, the default, the files are listed and none is deleted.
#' @param force `TRUE` allows an `older_than` of less than a day ago when files are deleted.
#'   Use it only when nobody else writes to the table.
#'
#' @return A tibble with one row per file: `file_path`, `file_size_in_bytes`, `last_modified`
#'   and `deleted`. What was found or deleted is said in a message as well, of class
#'   `icebergr_dry_run` or `icebergr_files_deleted`, whose condition has the numbers as `files`
#'   and `bytes`.
#'
#' @details
#' What is deleted cannot be brought back, so everything stays that is not known for certain to
#' be left over:
#'
#' * Every file that any snapshot, branch or tag needs stays, and so do the table's statistics
#'   and the metadata files that its log names ([icebergr_metadata_log()]).
#' * Only the table's own location is looked at. Files that a property such as
#'   `write.data.path` keeps elsewhere are not.
#' * Only files that are named as Iceberg's writers name them are looked at, and none in a
#'   directory whose name starts with `_` or `.`.
#' * It is an error, and nothing is deleted, if a file of the table cannot be read, if another
#'   table has files in the same directory, if the table names files elsewhere that are called
#'   like the ones here, or if the table has the property `gc.enabled = false`.
#'
#' Most of what it finds in a table with many commits are old metadata files. A table keeps the
#' last 100 in its log, or as many as `write.metadata.previous-versions-max` says, and nothing
#' reads the ones before. With the property `write.metadata.delete-after-commit.enabled = true`
#' each commit deletes those that have left the log. In a `directory` catalog they stay ten
#' minutes longer, for whoever has just looked up which version is the newest.
#'
#' Do not use it for a table that is registered in two catalogs. Each of them has its own
#' snapshots, and the files of one look left over to the other.
#'
#' @seealso [icebergr_expire_snapshots()], whose `delete_files = TRUE` leaves nothing behind for
#'   this to find, and [icebergr_check()] for files that are missing.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
#' tbl <- icebergr_append(tbl, data.frame(id = 4:6))
#'
#' # The first snapshot goes, and its files stay.
#' tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time())
#' icebergr_remove_orphans(tbl, older_than = Sys.time())
#'
#' # Nobody else writes to this table.
#' icebergr_remove_orphans(tbl, older_than = Sys.time(), dry_run = FALSE, force = TRUE)
#' @export
icebergr_remove_orphans <- function(tbl, older_than = NULL, dry_run = TRUE, force = FALSE) {
  tbl <- live_table(tbl)
  check_bool(dry_run, "dry_run")
  check_bool(force, "force")
  day <- 24 * 60 * 60
  now <- Sys.time()
  before <- if (is.null(older_than)) now - 3 * day else instant(older_than, "older_than", "or NULL")
  if (!dry_run && !force && before > now - day) {
    abort(c(
      "`older_than` is less than a day ago, which takes `force = TRUE`.",
      i = paste(
        "A file that another writer has not committed yet looks like one that nobody needs.",
        "Use `force` only when nobody else writes to the table."
      )
    ))
  }
  if (identical(own(tbl, "catalog")$type, "memory")) {
    # Another catalog's snapshots would look as if nobody needed their files.
    check_no_newer_metadata(new_icebergr_table(rs_table_reload(ptr_of(tbl)), own(tbl, "catalog")))
  }

  found <- with_progress(rs_remove_orphans(ptr_of(tbl), as.numeric(before) * 1000, !dry_run))
  counts <- found$deleted | dry_run
  n <- sum(counts)
  bytes <- sum(found$file_size_in_bytes[counts])
  when <- paste(format(before, "%Y-%m-%d %H:%M", tz = "UTC"), "UTC")
  files <- if (n) paste0(counted(n, "file"), " (", size_label(bytes), ")")
  said <- if (!length(counts)) {
    paste0("No file from before ", when, " is left over: a snapshot needs each of them.")
  } else if (!dry_run) {
    if (n) paste0("Deleted ", files, " that no snapshot needs.") else "No file was deleted."
  } else {
    c(
      paste0("No snapshot needs ", files, " from before ", when, "."),
      i = "Nothing was deleted. `dry_run = FALSE` deletes them."
    )
  }
  if (found$young) {
    said <- c(said, i = paste0(
      counted(found$young, "file"), " (", size_label(found$young_bytes), ") that came later ",
      if (found$young == 1) "stays" else "stay", ": a write that is under way may need ",
      if (found$young == 1) "it." else "them."
    ))
  }
  rlang::inform(
    said,
    class = if (dry_run) "icebergr_dry_run" else "icebergr_files_deleted",
    files = n, bytes = bytes
  )
  if (!dry_run) warn_left(found$file_path[!counts], found$why[!counts])
  as_result_tbl(list(
    file_path = found$file_path,
    file_size_in_bytes = found$file_size_in_bytes,
    last_modified = as.POSIXct(found$last_modified_ms / 1000, origin = "1970-01-01", tz = "UTC"),
    deleted = found$deleted
  ))
}

# Say what an expiry has deleted; see `Expired` in src/rust/src/files.rs. The snapshots are gone
# in any case, so what went wrong after that is a warning.
#' @noRd
tell_expired <- function(done, call = rlang::caller_env()) {
  if (!is.null(done$failed)) {
    lines <- strsplit(done$failed, "\n", fixed = TRUE)[[1L]]
    rlang::warn(
      c(
        sentence_case(lines[[1L]]),
        rlang::set_names(trimws(lines[-1L]), rep("i", length(lines) - 1L)),
        i = "icebergr_remove_orphans() deletes them once that is put right."
      ),
      class = "icebergr_files_left", files = character(), call = call
    )
    return(invisible(NULL))
  }
  deleted <- done$deleted
  said <- if (!deleted$snapshots) {
    "No snapshot was to expire, so no file was deleted."
  } else {
    paste0(
      "Expired ", counted(deleted$snapshots, "snapshot"), " and deleted ",
      counted(deleted$files, "file"), " (", size_label(deleted$bytes), ") that ",
      if (deleted$snapshots == 1) "only it needed." else "only they needed."
    )
  }
  rlang::inform(
    said,
    class = "icebergr_files_deleted",
    snapshots = deleted$snapshots, files = deleted$files, bytes = deleted$bytes
  )
  if (n <- length(deleted$lost)) {
    rlang::warn(
      c(
        paste0(
          counted(n, "file"), " that ", if (n == 1) "lists" else "list",
          " what the expired snapshots had cannot be read: ", some_of(deleted$lost), "."
        ),
        i = "icebergr_remove_orphans() finds the files that are left."
      ),
      class = "icebergr_files_left", files = deleted$lost, call = call
    )
  }
  warn_left(deleted$left, deleted$why, call = call)
}

# Warn of files that could not be deleted.
#' @noRd
warn_left <- function(files, why, call = rlang::caller_env()) {
  if (!length(files)) {
    return(invisible(NULL))
  }
  rlang::warn(
    c(
      paste0(counted(length(files), "file"), " could not be deleted: ", some_of(files), "."),
      x = why[[1L]],
      i = "icebergr_remove_orphans() finds what is left, once it can be deleted."
    ),
    class = "icebergr_files_left", files = files, call = call
  )
}

# The first few of `x`, for a message.
#' @noRd
some_of <- function(x, most = 3L) {
  more <- length(x) - most
  paste0(
    paste(utils::head(x, most), collapse = ", "),
    if (more > 0) paste(" and", counted(more), "more")
  )
}

# A number of bytes as a person says it, "1.2 MB".
#' @noRd
size_label <- function(bytes) {
  units <- c("bytes", "kB", "MB", "GB", "TB", "PB")
  at <- min(max(floor(log(max(bytes, 1), 1000)), 0), length(units) - 1)
  number <- bytes / 1000^at
  number <- if (at) sprintf("%.1f", number) else sprintf("%.0f", number)
  if (bytes == 1) "1 byte" else paste(number, units[[at + 1]])
}

# A time that the user gives, as a POSIXct. A Date is that day's midnight in UTC.
#' @noRd
instant <- function(x, arg, or, call = rlang::caller_env()) {
  if (!inherits(x, c("POSIXt", "Date")) || length(x) != 1L || is.na(x)) {
    abort(paste0("`", arg, "` must be a single POSIXct or Date, ", or, "."), call = call)
  }
  if (inherits(x, "Date")) as.POSIXct(x, tz = "UTC") else as.POSIXct(x)
}
