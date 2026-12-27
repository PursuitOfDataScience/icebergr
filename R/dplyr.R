# dplyr verbs for tables and scans.
#
# dplyr is not a dependency, so these are registered at load time when it is
# installed (see zzz.R). Each builds a scan, lazily: nothing is read until
# collect(), and a filter or a select is pushed down exactly as the same
# arguments to icebergr_scan() would be. Verbs Iceberg cannot push down are not
# registered, so dplyr refuses them with its own "no applicable method" rather
# than icebergr collecting the whole table behind the caller's back.

#' @noRd
as_lazy_scan <- function(x, call = rlang::caller_env()) {
  if (inherits(x, "icebergr_table")) {
    return(icebergr_scan(x))
  }
  check_scan(x, call = call)
}

#' The columns a scan would return
#' @noRd
scan_vars <- function(scan) {
  if (!is.null(scan$select)) scan$select else scan_schema(scan)$name
}

#' @noRd
dplyr_tbl_vars <- function(x) {
  scan_vars(as_lazy_scan(x))
}

#' @noRd
dplyr_filter <- function(.data, ..., .by = NULL, .preserve = FALSE) {
  scan <- as_lazy_scan(.data)
  refuse_groups(rlang::enquo(.by), "filter", ".by")
  filter_by(scan, rlang::enquos(...), "filter")
}

#' @noRd
dplyr_filter_out <- function(.data, ..., .by = NULL, .preserve = FALSE) {
  scan <- as_lazy_scan(.data)
  refuse_groups(rlang::enquo(.by), "filter_out", ".by")
  # Which leaves the rows where the conditions are NA, unlike filter() with a `!`.
  filter_by(scan, rlang::enquos(...), "filter_out", function(all) call("!", call("%in%", all, TRUE)))
}

#' @noRd
filter_by <- function(scan, dots, verb, which = identity, call = rlang::caller_env()) {
  if (!length(dots)) {
    return(scan)
  }
  if (any(nzchar(names(dots)))) {
    abort(paste0("`", verb, "()` takes conditions, not named arguments; did you mean `==`?"), call = call)
  }
  if (!is.null(scan$limit)) {
    abort(
      c(
        paste0("`", verb, "()` after `slice_head()` cannot be pushed down: it would filter before the limit."),
        i = "Filter first, or collect() before filtering."
      ),
      call = call
    )
  }
  all <- Reduce(function(a, b) call("&", a, b), unname(dots))
  schema <- filter_schema(scan$tbl, scan$snapshot_id, scan$branch, scan$select)
  add_filter(scan, rlang::new_quosure(which(all), call), schema, call = call)
}

#' @noRd
dplyr_select <- function(.data, ...) {
  scan <- as_lazy_scan(.data)
  # Without rows, but with the classes that the columns are collected as: where() asks
  # for those, and given logicals throughout it chose the wrong columns.
  ptype <- scan_prototype(scan)
  vars <- names(ptype)
  chosen <- tidyselect::eval_select(rlang::expr(c(...)), data = ptype)
  if (!length(chosen)) {
    abort("`select()` chose no columns, and Iceberg cannot read zero columns.")
  }
  if (any(names(chosen) != vars[chosen])) {
    abort(c(
      "`select()` cannot rename columns in a lazy Iceberg scan.",
      i = "Rename after collect()."
    ))
  }
  scan$select <- vars[chosen]
  scan
}

#' @noRd
dplyr_slice_head <- function(.data, ..., n, prop, by = NULL) {
  scan <- as_lazy_scan(.data)
  rlang::check_dots_empty()
  refuse_groups(rlang::enquo(by), "slice_head", "by")
  if (!missing(prop)) {
    abort("`slice_head(prop = )` needs the row count in advance; use `n`.")
  }
  if (missing(n)) n <- 1L
  check_count(n, "n")
  scan$limit <- if (is.null(scan$limit)) n else min(scan$limit, n)
  scan
}

#' Iceberg reads rows and not groups of them, so the first rows of each group, or the rows
#' that stand out in theirs, are for dplyr to find
#' @noRd
refuse_groups <- function(by, verb, arg, call = rlang::caller_env()) {
  if (!rlang::quo_is_null(by)) {
    abort(
      c(
        paste0("`", verb, "(", arg, " = )` needs all the rows of each group, which a lazy scan does not have."),
        i = paste0("Read them first: collect(x) |> ", verb, "(..., ", arg, " = ", rlang::as_label(by), ").")
      ),
      call = call
    )
  }
}

#' @noRd
dplyr_pull <- function(.data, var = -1, name = NULL, ...) {
  scan <- as_lazy_scan(.data)
  vars <- scan_vars(scan)
  col <- tidyselect::vars_pull(vars, !!rlang::enquo(var))
  name <- rlang::enquo(name)
  name <- if (!rlang::quo_is_null(name)) tidyselect::vars_pull(vars, !!name)
  # Both in one read: the rows of two can come in different orders.
  scan$select <- unique(c(col, name))
  data <- icebergr_collect(scan)
  out <- data[[col]]
  if (!is.null(name)) names(out) <- data[[name]]
  out
}

#' @noRd
dplyr_count <- function(x, ..., wt = NULL, sort = FALSE, name = NULL) {
  scan <- as_lazy_scan(x)
  dots <- rlang::enquos(...)
  wt <- rlang::enquo(wt)
  if (!length(dots) && rlang::quo_is_null(wt)) {
    out <- tibble::tibble(n = icebergr_count(scan))
    if (!is.null(name)) names(out) <- name
    return(out)
  }
  # Grouped counts need the grouping columns themselves, so read just those and
  # let dplyr count them.
  cols <- vapply(dots, function(q) {
    e <- rlang::quo_squash(q)
    if (!is.symbol(e)) {
      abort(c(
        "A lazy `count()` groups by columns only.",
        i = "Compute the expression after collect()."
      ))
    }
    as.character(e)
  }, "")
  vars <- scan_vars(scan)
  weight <- rlang::quo_squash(wt)
  # A weight that is worked out can name what is no column, which is then the caller's.
  weights <- if (is.symbol(weight)) as.character(weight) else value_columns(weight, filter_columns(vars), rlang::quo_get_env(wt))
  needed <- unique(c(cols, weights))
  absent <- setdiff(needed, vars)
  if (length(absent)) {
    abort(c(
      paste0("`count()` found no column named ", paste(encodeString(absent, quote = "`"), collapse = ", "), "."),
      i = paste0("Columns are: ", paste(vars, collapse = ", "), ".")
    ))
  }
  scan$select <- needed
  data <- icebergr_collect(scan)
  dplyr::count(data, ..., wt = !!wt, sort = sort, name = name)
}

#' The first rows of a table or scan
#'
#' Sets the scan's row limit, lazily; nothing is read until it is collected.
#'
#' @param x An `icebergr_table` or an `icebergr_scan`.
#' @param n The number of rows.
#' @param ... Unused.
#'
#' @return An `icebergr_scan`.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' icebergr_collect(head(tbl, 3))
#' @name head.icebergr_scan
#' @export
head.icebergr_scan <- function(x, n = 6L, ...) {
  scan <- check_scan(x)
  check_count(n, "n")
  scan$limit <- if (is.null(scan$limit)) n else min(scan$limit, n)
  scan
}

#' @rdname head.icebergr_scan
#' @export
head.icebergr_table <- function(x, n = 6L, ...) {
  head.icebergr_scan(icebergr_scan(x), n = n)
}
