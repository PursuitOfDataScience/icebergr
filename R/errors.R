# Raising what went wrong, in Rust above all.
#
# A binding returns an error instead of raising one: an R error raised inside Rust
# would jump over the Rust frames in between. Every binding in R/extendr-wrappers.R
# goes through `rust()`, which raises the condition here. Its message is for a
# person, and its class for a program. The classes are documented below, so renaming
# one breaks scripts.

#' Errors that icebergr raises
#'
#' @description
#' An error about a catalog, a table, a commit or a server has a class that says
#' what happened, so a script can act on it without reading the message. An error
#' about an argument, found before anything was done, is a plain one.
#'
#' @details
#' Every class here comes with `icebergr_error`, which catches them all.
#'
#' * `icebergr_not_found`: the namespace or the table is not there.
#' * `icebergr_already_exists`: it is there already.
#' * `icebergr_concurrent_commit`: another writer changed the table first, or it was
#'   dropped and created again, and this change was not made. Reload the table and
#'   try again.
#' * `icebergr_commit_unknown`: nobody can say whether the change was made; see below.
#' * `icebergr_not_incremental`: more has happened to a table since a snapshot than that rows
#'   were appended, so `icebergr_scan(after = )` cannot read what is new.
#' * `icebergr_restricted`: the catalog lets this account see only a part of a table, and
#'   wants the reader to leave out the rest or to mask it. icebergr does not do that yet, so it
#'   shows none of the table's rows, files or bounds and changes no row that is there. Its
#'   metadata can be looked at, and rows can be appended.
#' * `icebergr_timeout`: the catalog or the storage took longer than
#'   `ICEBERGR_TIMEOUT_SECONDS`, which is 300 unless it is set.
#' * `icebergr_http_error`: a server refused a request. The condition has the `status`
#'   as a number, and the server's `headers` and whole `response` as text, without
#'   any credential that is recognised in them.
#' * `icebergr_dead_handle`: a handle that came back from [saveRDS()] or from another
#'   process, and that cannot be opened again by itself.
#' * `icebergr_unsupported_filter`: a filter that cannot be pushed down, or a condition that
#'   R cannot evaluate a batch of rows at a time.
#' * `icebergr_ambiguous_column`: a name that fits two columns.
#'
#' Pressing Ctrl-C raises an ordinary interrupt.
#'
#' @section When the answer to a commit is lost:
#' A catalog can make a change and lose the answer: a server or a proxy fails once
#' the work is done, or the connection drops. So before a function that changes a
#' table reports a failure, it looks at the table. If the change is there, the
#' function succeeds. If the catalog refused it, the function raises an error and
#' removes the data files it had written.
#'
#' If neither is certain, it raises `icebergr_commit_unknown` and keeps the data files,
#' because the table needs them if the change arrives after all. They are named in the
#' condition's `files`. Look at the table again a little later, with
#' [icebergr_reload()]. Only if the change is still missing is it safe to repeat it and
#' to delete those files.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#'
#' tryCatch(
#'   icebergr_table(catalog, "db.events"),
#'   icebergr_not_found = function(e) "nobody has written it yet"
#' )
#' @name icebergr_errors
NULL

#' A binding's result, or the error it returned
#' @noRd
rust <- function(value) {
  # The call itself, in which Rust may have asked R for something that has warnings.
  force(value)
  if (!is.null(the$warnings_kept)) {
    give_warnings()
  }
  if (inherits(value, "extendr_error")) {
    raise(value$value)
  }
  value
}

#' Raise an error that Rust described
#'
#' @param e A list with `message`, `kind`, `answer` (what the server said, or
#'   `NULL`) and `files`; see `RError` in src/rust/src/errors.rs.
#' @noRd
raise <- function(e, call = user_call()) {
  if (identical(e$kind, "interrupted")) {
    # Said only when there is more to say than that.
    if (!identical(e$message, "interrupted")) message(sentence_case(e$message))
    rlang::interrupt()
  }
  raise_failed_condition(e$message, call)

  answer <- e$answer
  class <- c(
    switch(e$kind,
      not_found = "icebergr_not_found",
      already_exists = "icebergr_already_exists",
      conflict = "icebergr_concurrent_commit",
      unknown = "icebergr_commit_unknown",
      not_incremental = "icebergr_not_incremental",
      restricted = "icebergr_restricted",
      timed_out = "icebergr_timeout"
    ),
    if (!is.null(answer)) "icebergr_http_error",
    "icebergr_error"
  )

  lines <- strsplit(e$message, "\n", fixed = TRUE)[[1L]]
  lines <- lines[nzchar(trimws(lines))]
  more <- lines[-1L]
  # A line that is indented is a command to copy, not a remark.
  names(more) <- ifelse(startsWith(more, " "), " ", "i")
  if (!is.null(answer) && !answer$said && nzchar(answer$body)) {
    more <- c(more, i = "The whole answer is in `rlang::last_error()$response`.")
  }

  abort(
    c(sentence_case(lines[[1L]]), trimws(more)),
    class = class,
    status = answer$status,
    headers = answer$headers,
    # Not `body`, which rlang takes for more lines of the message.
    response = answer$body,
    files = e$files,
    call = call
  )
}

#' Start a message with a capital, unless it starts with a name or with code
#' @noRd
sentence_case <- function(x) {
  if (grepl("^[a-z]+ ", x)) {
    substr(x, 1L, 1L) <- toupper(substr(x, 1L, 1L))
  }
  x
}

#' The call to report an error for
#'
#' The innermost function of this package that a user can call, since the binding
#' that failed means nothing to them.
#' @noRd
user_call <- function() {
  exported <- getNamespaceExports(topenv())
  for (call in rev(sys.calls())) {
    fn <- call[[1L]]
    # icebergr::icebergr_append(...)
    if (is.call(fn) && length(fn) == 3L) fn <- fn[[3L]]
    if (is.symbol(fn) && as.character(fn) %in% exported) {
      return(call)
    }
  }
  NULL
}

#' Evaluate `code`, which pulls batches from a scan
#'
#' An Arrow stream can only pass on an error's text, and nanoarrow raises that as an
#' error of its own. The one behind it is kept in Rust for this.
#' @noRd
read_batches <- function(code) {
  tryCatch(code, error = function(e) {
    # What was found before is for nobody now.
    rs_read_as_na()
    kept <- rs_last_read_error()
    # nanoarrow has errors of its own too, and the one that is kept may be of a
    # stream that something else was reading.
    if (!is.null(kept) &&
      grepl(substr(kept$message, 1L, 100L), conditionMessage(e), fixed = TRUE)) {
      raise(kept)
    }
    stop(e)
  })
}
