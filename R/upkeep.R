# Looking after a table: deleting the files that nothing needs any more.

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
#' each commit deletes the one that leaves the log.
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
  if (identical(tbl$catalog$type, "memory")) {
    # Another catalog's snapshots would look as if nobody needed their files.
    check_no_newer_metadata(new_icebergr_table(rs_table_reload(tbl$ptr), tbl$catalog))
  }

  found <- rs_remove_orphans(tbl$ptr, as.numeric(before) * 1000, !dry_run)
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
