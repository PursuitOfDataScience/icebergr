# Snapshot history and time travel.

#' Snapshot history of an Iceberg table
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#'
#' @return A tibble of snapshots, oldest first, with columns:
#'   \describe{
#'     \item{`snapshot_id`}{Character. See the note on ids below.}
#'     \item{`parent_snapshot_id`}{Character, `NA` for the first snapshot.}
#'     \item{`sequence_number`}{Numeric.}
#'     \item{`timestamp`}{`POSIXct` in UTC, when the snapshot was committed.}
#'     \item{`operation`}{`"append"`, `"overwrite"`, `"replace"` or `"delete"`.}
#'     \item{`schema_id`}{Integer, the schema in force for that snapshot.}
#'     \item{`added_records`, `deleted_records`, `total_records`}{Numeric, from the
#'       snapshot summary, `NA` when the writer did not record them. Data files are never
#'       changed, only replaced: a delete that takes some rows out of a file counts all the
#'       rows of that file as deleted, and those that stay as added.}
#'     \item{`summary`}{The full snapshot summary as a JSON string.}
#'     \item{`manifest_list`}{Path to the snapshot's manifest list.}
#'   }
#'
#' @section Snapshot ids are character:
#' Iceberg assigns snapshot ids as random 64-bit integers, and R's numeric type
#' holds only 53 bits of integer precision. A large id passed through a double
#' would come back subtly altered and then silently select the wrong snapshot, so
#' ids are character throughout, and [icebergr_scan()] accepts them as such.
#'
#' @section Every snapshot, not only the current line:
#' This is the table's snapshot *list*: every snapshot the metadata still
#' carries, ordered by commit time. That is not always the same as the states the
#' table passed through. A rollback leaves the snapshot it abandoned in the list,
#' and a snapshot committed to another branch appears here too, in both cases
#' with a timestamp at which it was never the table's current state. Reading with
#' `icebergr_scan(as_of = )` follows Iceberg's snapshot log instead, so it is not
#' misled by either; any id listed here can still be read directly with
#' `icebergr_scan(snapshot_id = )`.
#'
#' @examples
#' # Two appends, so there is history to travel through.
#' tbl <- icebergr_example_table(rows = 10)
#'
#' history <- icebergr_snapshots(tbl)
#' history[, c("snapshot_id", "operation", "added_records", "deleted_records", "total_records")]
#'
#' # Read the table as it was at its first snapshot.
#' icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]]))
#' @export
icebergr_snapshots <- function(tbl) {
  tbl <- live_table(tbl)
  raw <- rs_table_snapshots(ptr_of(tbl))
  total <- summary_number(raw$summary, "total-records")
  # Every writer leaves a count of zero out, so where there are counts a missing one is zero.
  count <- function(key) {
    n <- summary_number(raw$summary, key)
    n[is.na(n) & !is.na(total)] <- 0
    n
  }

  tibble::tibble(
    snapshot_id = raw$snapshot_id,
    parent_snapshot_id = raw$parent_snapshot_id,
    sequence_number = raw$sequence_number,
    timestamp = as.POSIXct(raw$timestamp_ms / 1000, origin = "1970-01-01", tz = "UTC"),
    operation = raw$operation,
    schema_id = raw$schema_id,
    added_records = count("added-records"),
    deleted_records = count("deleted-records"),
    total_records = total,
    summary = raw$summary,
    manifest_list = raw$manifest_list
  )
}

# The snapshot summary is free-form, so the two counts worth surfacing are
# pulled out with a targeted match rather than by parsing the whole thing.
#' @noRd
summary_number <- function(summaries, key) {
  find <- paste0('"', key, '"\\s*:\\s*"?([0-9]+)"?')
  out <- rep(NA_real_, length(summaries))

  # Two vectorised passes rather than a regexec() per snapshot. A table accrues
  # one snapshot per commit and keeps them until they are expired, so this runs
  # over the whole history every time icebergr_snapshots() is called: measured
  # 27x faster over 5000 summaries, for identical output.
  hit <- grepl(find, summaries)
  if (any(hit)) {
    # `^.*?` and perl = TRUE together are what keep this equivalent to regexec:
    # lazily, so a key whose name merely ends with ours -- "x-added-records"
    # before "added-records" -- does not shadow the real one by matching last.
    out[hit] <- as.numeric(sub(
      paste0("^.*?", find, ".*$"), "\\1", summaries[hit],
      perl = TRUE
    ))
  }
  out
}

#' The snapshot that `snapshot_id`, `as_of` and `ref` name together
#'
#' `snapshot` is its id, or `NULL` when none of them is given. `branch` is the name of the
#' branch if the head of one is meant. That is a state that moves, so it is read with the
#' table's current schema, as the table itself is; a tag is a fixed snapshot, read with its
#' own.
#'
#' Checked here rather than left to scan planning, since a mistake is in the call and is best
#' reported there.
#' @noRd
snapshot_named <- function(tbl, snapshot_id, as_of, ref, call = rlang::caller_env()) {
  check_string(ref, "ref", call = call)
  if (!is.null(snapshot_id) && !is.null(as_of)) {
    abort(
      c(
        "`snapshot_id` and `as_of` cannot both be given.",
        i = "They are two ways of naming the same thing; pick one."
      ),
      call = call
    )
  }
  if (!is.null(snapshot_id) && !is.null(ref)) {
    abort(
      c(
        "`snapshot_id` and `ref` cannot both be given.",
        i = "A reference names a snapshot; pick one."
      ),
      call = call
    )
  }

  if (!is.null(ref)) {
    refs <- rs_table_refs(ptr_of(tbl))
    at <- match(ref, refs$name)
    if (is.na(at)) {
      abort(
        c(
          paste0("The table has no branch or tag named ", encodeString(ref, quote = "\""), "."),
          i = if (length(refs$name)) {
            paste0("References: ", paste(refs$name, collapse = ", "), ".")
          } else {
            "It has none yet: a table gets its `main` branch with its first snapshot."
          }
        ),
        call = call
      )
    }
    head <- refs$snapshot_id[[at]]
    if (!is.null(as_of)) {
      return(list(snapshot = snapshot_as_of_on(tbl, head, as_of, call = call)))
    }
    return(list(snapshot = head, branch = if (refs$type_[[at]] == "branch") ref))
  }
  if (!is.null(as_of)) {
    return(list(snapshot = snapshot_as_of(tbl, as_of, call = call)))
  }

  snapshot <- as_snapshot_id(snapshot_id, call = call)
  if (!is.null(snapshot)) {
    # The raw ids, not icebergr_snapshots(): that builds the whole tibble, which
    # means converting every timestamp and running two regular expressions over
    # every snapshot summary to pull out row counts nothing here looks at. Same
    # ids, measured 43x cheaper on a 60-snapshot table, and the cost of the
    # discarded work grows with the history.
    known <- rs_table_snapshots(ptr_of(tbl))$snapshot_id
    if (!snapshot %in% known) {
      abort(
        c(
          paste0("Snapshot ", snapshot, " is not in this table's history."),
          i = if (length(known)) {
            paste0("Available: ", paste(known, collapse = ", "), ".")
          } else {
            "This table has no snapshots yet."
          }
        ),
        call = call
      )
    }
  }
  list(snapshot = snapshot)
}

#' Resolve a timestamp to the snapshot that was current at that moment
#'
#' Iceberg's scan API takes a snapshot id, not a timestamp, so `as_of` is
#' resolved here: the last entry of the table's *snapshot log* committed at or
#' before `as_of`.
#'
#' The snapshot log, not the snapshot list. The two differ, and only the log
#' answers the question `as_of` asks. A rollback appends a log entry pointing
#' back at an earlier snapshot while leaving the snapshot it abandoned in the
#' list with its own, later, timestamp; a branch puts snapshots in the list that
#' were never on the main line at all. Resolved against the list, a read of a
#' rolled-back table as of *now* returned the abandoned snapshot -- the one state
#' the table demonstrably was not in.
#' @noRd
snapshot_as_of <- function(tbl, as_of, call = rlang::caller_env()) {
  if (!inherits(as_of, "POSIXt") && !inherits(as_of, "Date")) {
    abort("`as_of` must be a POSIXct or Date.", call = call)
  }
  if (length(as_of) != 1L || is.na(as_of)) {
    abort("`as_of` must be a single non-missing time.", call = call)
  }

  log <- rs_table_history(ptr_of(tbl))
  committed <- as.POSIXct(log$timestamp_ms / 1000, origin = "1970-01-01", tz = "UTC")

  if (!length(committed)) {
    abort(
      c(
        "This table has no snapshots, so it cannot be read as of a past time.",
        i = "A table has no snapshots until something has been written to it."
      ),
      call = call
    )
  }

  # A Date is that day's midnight UTC, as in Iceberg's `AS OF TIMESTAMP`. A
  # date-time goes through as.POSIXct() with no `tz`, because given one it
  # reads a POSIXlt's wall-clock fields *in* that zone rather than in the
  # POSIXlt's own, which moved `strptime(..., tz = "America/New_York")` by
  # several hours and resolved the wrong snapshot.
  target <- if (inherits(as_of, "Date")) {
    as.POSIXct(as_of, tz = "UTC")
  } else {
    as.POSIXct(as_of)
  }
  # Labelled the way `committed` is, which moves no instant and keeps the
  # comparison below from warning that the two zones differ.
  attr(target, "tzone") <- "UTC"
  eligible <- which(committed <= target)

  if (!length(eligible)) {
    abort(
      c(
        paste0(
          "The table has no snapshot at or before ",
          format(target, "%Y-%m-%d %H:%M:%S", tz = "UTC"), " UTC."
        ),
        i = paste0(
          "Its earliest snapshot is ",
          format(min(committed), "%Y-%m-%d %H:%M:%S", tz = "UTC"), " UTC."
        )
      ),
      call = call
    )
  }

  # The latest eligible entry in *log* order, which is commit order. Iceberg
  # requires the log to be chronological only within a clock-skew tolerance, and
  # where the timestamps and the order disagree it is the order that says which
  # snapshot superseded which.
  log$snapshot_id[[eligible[[length(eligible)]]]]
}

#' The snapshot a branch was at, at a given time
#'
#' A branch other than `main` has no snapshot log of its own; its history is
#' the chain of parents from its head. So the answer is the newest ancestor of
#' `head` committed at or before `as_of`.
#' @noRd
snapshot_as_of_on <- function(tbl, head, as_of, call = rlang::caller_env()) {
  if (!inherits(as_of, "POSIXt") && !inherits(as_of, "Date")) {
    abort("`as_of` must be a POSIXct or Date.", call = call)
  }
  if (length(as_of) != 1L || is.na(as_of)) {
    abort("`as_of` must be a single non-missing time.", call = call)
  }
  target <- if (inherits(as_of, "Date")) as.POSIXct(as_of, tz = "UTC") else as.POSIXct(as_of)
  target_ms <- as.numeric(target) * 1000
  raw <- rs_table_snapshots(ptr_of(tbl))
  at <- head
  while (!is.na(at)) {
    i <- match(at, raw$snapshot_id)
    if (is.na(i)) break
    if (raw$timestamp_ms[[i]] <= target_ms) {
      return(at)
    }
    at <- raw$parent_snapshot_id[[i]]
  }
  abort(
    paste0(
      "That reference has no snapshot at or before ",
      format(target, "%Y-%m-%d %H:%M:%S", tz = "UTC"), " UTC."
    ),
    call = call
  )
}
