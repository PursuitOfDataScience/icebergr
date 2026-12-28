# Branches and tags, and going back to an earlier state.

#' Name a snapshot with a tag or a branch
#'
#' A tag names one snapshot for good, so an analysis can say which data it used and read it
#' again years later. A branch is a line of changes of its own beside `main`. Both keep their
#' snapshot from being expired.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param name The name of the tag or branch, such as `"paper-v1"`.
#' @param snapshot_id,as_of,ref The snapshot to name: by its id, by a time at which it was the
#'   table's current one, or by a branch or tag that is at it, as in [icebergr_scan()]. The
#'   one that `tbl` reads unless one of them is given.
#' @param keep_for How long to keep the tag or branch, as a `difftime` such as
#'   `as.difftime(3650, units = "days")`, counted from the time of the snapshot it names.
#'   After that, [icebergr_expire_snapshots()] removes it. `NULL` leaves that to the
#'   table's `history.expire.max-ref-age-ms`, which is for ever unless it is set.
#' @param keep_snapshots,keep_snapshots_for How many of the branch's snapshots expiry keeps at
#'   least, and up to which age it keeps all of them, as a `difftime`. `NULL` leaves it to
#'   the table's settings.
#' @param replace Whether to move a tag or branch of that name if there is one. How long it is
#'   kept stays as it is unless it is given.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @seealso [icebergr_refs()] for the tags and branches a table has, and `ref` in
#'   [icebergr_scan()] to read one.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#'
#' # The data as the paper has them, whatever happens to the table.
#' tbl <- icebergr_create_tag(tbl, "paper-v1", keep_for = as.difftime(3650, units = "days"))
#' tbl <- icebergr_append(tbl, icebergr_collect(tbl))
#' icebergr_count(tbl)
#' icebergr_count(icebergr_scan(tbl, ref = "paper-v1"))
#'
#' tbl <- icebergr_create_branch(tbl, "audit")
#' icebergr_refs(tbl)
#' tbl <- icebergr_drop_ref(tbl, "audit")
#' @export
icebergr_create_tag <- function(tbl, name, snapshot_id = NULL, as_of = NULL, ref = NULL,
                                keep_for = NULL, replace = FALSE) {
  set_ref(tbl, name, "tag", snapshot_id, as_of, ref, keep_for = keep_for, replace = replace)
}

#' @rdname icebergr_create_tag
#' @export
icebergr_create_branch <- function(tbl, name, snapshot_id = NULL, as_of = NULL, ref = NULL,
                                   keep_for = NULL, keep_snapshots = NULL,
                                   keep_snapshots_for = NULL, replace = FALSE) {
  set_ref(tbl, name, "branch", snapshot_id, as_of, ref,
    keep_for = keep_for, keep_snapshots = keep_snapshots,
    keep_snapshots_for = keep_snapshots_for, replace = replace
  )
}

#' @noRd
set_ref <- function(tbl, name, kind, snapshot_id, as_of, ref, keep_for = NULL,
                    keep_snapshots = NULL, keep_snapshots_for = NULL, replace = FALSE,
                    call = rlang::caller_env()) {
  tbl <- live_table(tbl, call = call)
  check_ref_name(name, call = call)
  check_bool(replace, "replace", call = call)
  keep_for <- as_milliseconds(keep_for, "keep_for", call = call)
  keep_snapshots_for <- as_milliseconds(keep_snapshots_for, "keep_snapshots_for", call = call)
  check_count(keep_snapshots, "keep_snapshots", max = .Machine$integer.max, call = call)
  if (!is.null(keep_snapshots) && keep_snapshots < 1) {
    abort("`keep_snapshots` must be at least 1.", call = call)
  }
  at <- snapshot_named(tbl, snapshot_id, as_of, ref, call = call)$snapshot
  if (is.null(at)) at <- rs_table_current_snapshot(ptr_of(tbl))
  if (is.null(at)) {
    abort(
      c(
        paste0("The table has no snapshot that a ", kind, " could name."),
        i = "It gets its first one when something is written to it."
      ),
      call = call
    )
  }
  committed(tbl, rs_set_ref(
    ptr_of(tbl), name, kind, at, keep_for, keep_snapshots_for,
    if (!is.null(keep_snapshots)) as.integer(keep_snapshots), replace
  ), call = call)
}

#' Drop a tag or a branch
#'
#' Only the name goes. The snapshots it kept stay until [icebergr_expire_snapshots()] finds
#' that nothing else keeps them.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param name The name of the tag or branch. `main` stays, since it is what the table is read
#'   from and written to.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' tbl <- icebergr_create_tag(tbl, "draft")
#' tbl <- icebergr_drop_ref(tbl, "draft")
#' icebergr_refs(tbl)
#' @export
icebergr_drop_ref <- function(tbl, name) {
  tbl <- live_table(tbl)
  check_ref_name(name)
  committed(tbl, rs_drop_ref(ptr_of(tbl), name))
}

#' Bring a branch up to date with another
#'
#' Moves a branch to where another branch or a tag is, so that it has what that one has. This
#' is how rows are published that were written to a branch and checked there: whoever reads the
#' table sees all of them or none, and never rows that failed the check.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param name The branch to move, such as `"main"`, which is the table's current state.
#' @param to The branch or tag to move it to.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' Only a branch that has nothing of its own can be moved forward. If `main` has changed since
#' the other branch was made from it, that change would be lost, so it is an error of class
#' `icebergr_concurrent_commit`. Make a new branch from `main` as it is then, and write the rows
#' to that.
#'
#' No file is read or written, however much is published. The other branch stays;
#' [icebergr_drop_ref()] drops it.
#'
#' A branch has rows of its own and not columns: those that an append with `evolve = TRUE` or
#' [icebergr_update_schema()] adds are in the whole table at once.
#'
#' @seealso `branch` in [icebergr_append()], [icebergr_overwrite()], [icebergr_upsert()] and
#'   [icebergr_delete()], and `ref` in [icebergr_scan()].
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' new_rows <- icebergr_collect(icebergr_scan(tbl, limit = 5))
#'
#' # Write, check, publish.
#' tbl <- icebergr_create_branch(tbl, "audit")
#' tbl <- icebergr_append(tbl, new_rows, branch = "audit")
#' stopifnot(icebergr_count(icebergr_scan(tbl, ref = "audit", filter = is.na(id))) == 0)
#' icebergr_count(tbl)
#' tbl <- icebergr_fast_forward(tbl, "main", to = "audit")
#' icebergr_count(tbl)
#' tbl <- icebergr_drop_ref(tbl, "audit")
#' @export
icebergr_fast_forward <- function(tbl, name, to) {
  tbl <- live_table(tbl)
  check_ref_name(name)
  check_ref_name(to, "to")
  committed(tbl, rs_fast_forward(ptr_of(tbl), name, to))
}

#' Go back to an earlier state of a table
#'
#' Makes an earlier snapshot the table's current one. Everything that reads the table then
#' sees that state, and the next change builds on it. No snapshot and no file is deleted, so
#' this can be undone.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param snapshot_id The snapshot to go back to, as an id from [icebergr_snapshots()].
#' @param as_of Or a time, as a `POSIXct` or `Date`: the snapshot that was the current one then.
#' @param any Whether to go to any snapshot of the table, also one that did not lead to its
#'   current state. That is the way back from a rollback, since the snapshot before it is
#'   not on that line any more.
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it.
#'
#' @details
#' The columns, the partitioning and the properties stay as they are now. A column that was
#' added since is `NA` in every row.
#'
#' The table has to be in the state that `tbl` has. If another writer has changed it since, that
#' change would be undone as well, unseen, so it is an error of class
#' `icebergr_concurrent_commit`. [icebergr_reload()] shows what the table is now.
#'
#' The snapshots after the one gone back to can be expired like any other. A tag keeps one that
#' is still of use; see [icebergr_create_tag()].
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' before <- icebergr_snapshots(tbl)$snapshot_id[[1]]
#' now <- icebergr_snapshots(tbl)$snapshot_id[[2]]
#'
#' tbl <- icebergr_rollback(tbl, before)
#' icebergr_count(tbl)
#'
#' # And back again.
#' tbl <- icebergr_rollback(tbl, now, any = TRUE)
#' icebergr_count(tbl)
#' @export
icebergr_rollback <- function(tbl, snapshot_id = NULL, as_of = NULL, any = FALSE) {
  tbl <- live_table(tbl)
  check_bool(any, "any")
  if (is.null(snapshot_id) && is.null(as_of)) {
    abort("Say where to go back to, with `snapshot_id` or `as_of`.")
  }
  at <- snapshot_named(tbl, snapshot_id, as_of, NULL)$snapshot
  committed(tbl, rs_rollback(ptr_of(tbl), at, any))
}

#' @noRd
check_ref_name <- function(name, arg = "name", call = rlang::caller_env()) {
  check_string(name, arg, allow_null = FALSE, call = call)
  if (!nzchar(trimws(name))) {
    abort(paste0("`", arg, "` must not be empty."), call = call)
  }
}

#' A length of time in milliseconds, which is what Iceberg counts in
#' @noRd
as_milliseconds <- function(x, arg, call = rlang::caller_env()) {
  if (is.null(x)) {
    return(NULL)
  }
  if (!inherits(x, "difftime") || length(x) != 1L || is.na(x) || x <= 0) {
    abort(
      c(
        paste0("`", arg, "` must be a length of time."),
        i = "For example as.difftime(365, units = \"days\")."
      ),
      call = call
    )
  }
  ms <- as.numeric(x, units = "secs") * 1000
  # What Iceberg has for "for ever", and what a double holds exactly.
  min(ceiling(ms), 2^53)
}
