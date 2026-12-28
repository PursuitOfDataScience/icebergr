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
#' Every error of this package has the class `icebergr_error`. One about a catalog, a table,
#' a commit or a server has another as well, which says what happened, so a script can act on
#' it without reading the message.
#'
#' @details
#' * `icebergr_not_found`: the namespace or the table is not there.
#' * `icebergr_already_exists`: it is there already.
#' * `icebergr_concurrent_commit`: another writer changed the table first, or it was
#'   dropped and created again, and this change was not made. Reload the table and
#'   try again.
#' * `icebergr_commit_unknown`: nobody can say whether the change was made; see below.
#' * `icebergr_permission`: the catalog, the storage or the file system does not allow it, or
#'   does not know who asks, because a token or a key is missing, wrong or expired.
#' * `icebergr_unsupported`: icebergr cannot do this with the table, the catalog or the
#'   storage, and another engine may. [icebergr_spec_support()] lists what it can do.
#' * `icebergr_not_incremental`: more has happened to a table since a snapshot than that rows
#'   were appended, so `icebergr_scan(after = )` cannot read what is new.
#' * `icebergr_restricted`: the catalog lets this account see only a part of a table, and
#'   wants the reader to leave out the rest or to mask it. icebergr does not do that yet, so it
#'   shows none of the table's rows, files or bounds and changes no row that is there. Its
#'   metadata can be looked at, and rows can be appended.
#' * `icebergr_timeout`: the catalog or the storage took longer than
#'   `ICEBERGR_TIMEOUT_SECONDS`, which is 300 unless it is set.
#' * `icebergr_http_error`: a server answered a request with an error. Others of these
#'   classes can come with it.
#' * `icebergr_dead_handle`: a handle that came back from [saveRDS()] or from another
#'   process, and that cannot be opened again by itself.
#' * `icebergr_unsupported_filter`: a filter that cannot be pushed down, or a condition that
#'   R cannot evaluate a batch of rows at a time.
#' * `icebergr_ambiguous_column`: a name that fits two columns.
#' * `icebergr_not_as_cited`: [icebergr_verify()] found other rows than those that were cited.
#'
#' Pressing Ctrl-C raises an ordinary interrupt.
#'
#' @section What an error knows beside its message:
#' These are fields of the condition, such as `e$table`, and `NULL` where there is nothing to say.
#'
#' * `table`: the name of the table, such as `"db.events"`.
#' * `snapshot`: the id of the snapshot that was read, or that a change was based on.
#' * `status`, `headers` and `response`: what a server answered, as a number and as text. Any
#'   credential that is recognised in it has been taken out.
#' * `files`: data files that were written and are still there; see below.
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
#'   icebergr_not_found = function(e) paste("nobody has written", e$table, "yet")
#' )
#' @name icebergr_errors
NULL

#' Raise an error of this package
#'
#' rlang's own abort(), with the class that all of them have and with what the call that the
#' user made was about.
#' @noRd
abort <- function(message, class = NULL, ..., call = rlang::caller_env(), .frame = rlang::caller_env()) {
  of <- about(user_frame())
  rlang::abort(
    message,
    class = c(class, "icebergr_error"), table = of$table, snapshot = of$snapshot, ...,
    call = call, .frame = .frame
  )
}

#' A binding's result, or the error it returned
#'
#' `value` is the call, in a function whose arguments are those of the binding. Rust takes the
#' bytes of a text to be UTF-8, whatever R knows about them.
#' @noRd
rust <- function(value) {
  given <- parent.frame()
  for (arg in setdiff(names(given), "...")) {
    x <- given[[arg]]
    if (is.character(x)) given[[arg]] <- text_for_rust(x)
  }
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
      not_allowed = "icebergr_permission",
      unsupported = "icebergr_unsupported",
      timed_out = "icebergr_timeout"
    ),
    if (!is.null(answer)) "icebergr_http_error"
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
    files = if (length(e$files)) e$files,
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

#' The call to report an error for, which is the one that the user made
#' @noRd
user_call <- function() {
  call <- sys.call(user_frame())
  fn <- call[[1L]]
  # icebergr::icebergr_append(...)
  if (is.call(fn) && length(fn) == 3L) fn <- fn[[3L]]
  # do.call() can give a function without a name, and lapply() one that says nothing.
  if (!is.symbol(fn) || identical(fn, quote(FUN))) {
    return(NULL)
  }
  # R gives the call of a method the method's name.
  generic <- sub("[.]icebergr_[a-z_]+$", "", as.character(fn))
  if (generic != as.character(fn)) call[[1L]] <- as.name(generic)
  call
}

#' The number of that call's frame
#'
#' It is looked for from callee to caller, and not down the stack: in
#' `icebergr_append(icebergr_table(catalog, "db.gone"), rows)` the user called both, and it is
#' icebergr_table() that fails. A function of ours that another one of ours called means nothing
#' to them.
#' @noRd
user_frame <- function() {
  home <- topenv()
  callers <- sys.parents()
  at <- found <- sys.nframe()
  while (at > 0L) {
    env <- environment(sys.function(at))
    if (identical(env, home)) {
      found <- at
    } else if (!identical(topenv(env), home) && !environmentName(topenv(env)) %in% c("base", "rlang")) {
      # What tryCatch() and lapply() are between is passed over, as are functions in functions.
      break
    }
    # R names the frame itself where that of the caller has ended.
    at <- if (callers[[at]] < at) callers[[at]] else 0L
  }
  found
}

#' The table and the snapshot that a call is about, as its arguments and variables tell
#' @param n The number of its frame.
#' @noRd
about <- function(n) {
  frame <- sys.frame(n)
  # An argument can be missing, or be what failed.
  value <- function(name) tryCatch(get0(name, frame, inherits = FALSE), error = function(e) NULL)
  for (name in c("tbl", "x", "scan", ".data", "object")) {
    x <- value(name)
    scan <- NULL
    # Inside of this package a scan is a plain list.
    if (inherits(x, "icebergr_scan") || (is.list(x) && !is.object(x))) {
      scan <- unclass(x)
      x <- scan[["tbl"]]
    }
    if (inherits(x, "icebergr_table")) {
      snapshots <- list(value("snapshot_id"), scan$snapshot_id, own(x, "state")$snapshot_id)
      known <- vapply(snapshots, function(id) is.character(id) && length(id) == 1L && !is.na(id), NA)
      return(list(
        table = name_label(own(x, "ident")),
        snapshot = if (any(known)) snapshots[[which(known)[[1L]]]]
      ))
    }
  }
  table <- if (is.null(value("table"))) value("from") else value("table")
  list(table = if (is.character(table)) name_label(table))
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
