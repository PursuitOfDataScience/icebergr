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
  if (!is.null(scan$select)) scan$select else snapshot_schema(scan$tbl, scan$snapshot_id)$name
}

#' @noRd
dplyr_tbl_vars <- function(x) {
  scan_vars(as_lazy_scan(x))
}

#' @noRd
dplyr_filter <- function(.data, ..., .by = NULL, .preserve = FALSE) {
  scan <- as_lazy_scan(.data)
  dots <- rlang::enquos(...)
  if (!length(dots)) {
    return(scan)
  }
  if (any(nzchar(names(dots)))) {
    abort("`filter()` takes conditions, not named arguments; did you mean `==`?")
  }
  if (!is.null(scan$limit)) {
    abort(c(
      "`filter()` after `slice_head()` cannot be pushed down: it would filter before the limit.",
      i = "Filter first, or collect() before filtering."
    ))
  }
  schema <- snapshot_schema(scan$tbl, scan$snapshot_id)
  booleans <- schema$name[schema$field_type == "boolean"]
  trees <- lapply(dots, function(q) {
    translate_filter(q, schema$name, rlang::quo_get_env(q),
      case_sensitive = scan$case_sensitive, booleans = booleans
    )
  })
  for (tree in trees) check_filter_types(tree, schema)
  and <- function(a, b) list(op = "and", args = list(a, b))
  combined <- Reduce(and, c(if (!is.null(scan$filter_tree)) list(scan$filter_tree), unname(trees)))
  exprs <- c(
    if (!is.null(scan$filter_expr)) list(scan$filter_expr),
    lapply(unname(dots), rlang::quo_get_expr)
  )
  combined_expr <- Reduce(function(a, b) call("&", a, b), exprs)
  new_scan(
    tbl = scan$tbl, select = scan$select, filter_tree = combined,
    filter_expr = combined_expr, snapshot_id = scan$snapshot_id, ref = scan$ref,
    limit = scan$limit, batch_size = scan$batch_size,
    case_sensitive = scan$case_sensitive, concurrency = scan$concurrency
  )
}

#' @noRd
dplyr_select <- function(.data, ...) {
  scan <- as_lazy_scan(.data)
  vars <- scan_vars(scan)
  # A zero-row data frame is all tidyselect needs to resolve names, helpers
  # such as starts_with(), and positions.
  ptype <- structure(
    rep(list(logical()), length(vars)),
    names = vars, class = "data.frame", row.names = integer()
  )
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
  if (!missing(prop)) {
    abort("`slice_head(prop = )` needs the row count in advance; use `n`.")
  }
  if (missing(n)) n <- 1L
  check_count(n, "n")
  scan$limit <- if (is.null(scan$limit)) n else min(scan$limit, n)
  scan
}

#' @noRd
dplyr_pull <- function(.data, var = -1, name = NULL, ...) {
  scan <- as_lazy_scan(.data)
  vars <- scan_vars(scan)
  col <- tidyselect::vars_pull(vars, !!rlang::enquo(var))
  scan$select <- col
  out <- icebergr_collect(scan)[[col]]
  if (!is.null(name)) {
    nm <- tidyselect::vars_pull(vars, !!rlang::enquo(name))
    scan$select <- nm
    names(out) <- icebergr_collect(scan)[[nm]]
  }
  out
}

#' @noRd
dplyr_count <- function(x, ..., wt = NULL, sort = FALSE, name = NULL) {
  scan <- as_lazy_scan(x)
  dots <- rlang::enquos(...)
  if (!length(dots) && rlang::quo_is_null(rlang::enquo(wt))) {
    out <- tibble::tibble(n = icebergr_count(scan))
    if (!is.null(name)) names(out) <- name
    return(out)
  }
  # Grouped counts need the grouping columns themselves, so read just those and
  # let dplyr count them.
  cols <- vapply(dots, function(q) {
    e <- rlang::quo_get_expr(q)
    if (!is.symbol(e)) {
      abort(c(
        "A lazy `count()` groups by columns only.",
        i = "Compute the expression after collect()."
      ))
    }
    as.character(e)
  }, "")
  wt_expr <- rlang::quo_get_expr(rlang::enquo(wt))
  needed <- unique(c(cols, if (is.symbol(wt_expr)) as.character(wt_expr)))
  scan$select <- needed
  data <- icebergr_collect(scan)
  dplyr::count(data, ..., wt = {{ wt }}, sort = sort, name = name)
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
