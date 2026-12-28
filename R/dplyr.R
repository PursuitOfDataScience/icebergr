# dplyr verbs for tables and scans.
#
# dplyr is not a dependency, so these are registered at load time when it is installed (see
# zzz.R). Those that Iceberg can do build a scan, lazily: nothing is read until collect(), and
# a filter or a select is pushed down exactly as the same arguments to icebergr_scan() would
# be. The others are errors that say how to go on, rather than reading the whole table behind
# the caller's back.

#' dplyr verbs on a table
#'
#' With dplyr installed, its verbs work on a table from [icebergr_table()] and on a scan from
#' [icebergr_scan()]. What Iceberg can do itself stays lazy, and nothing is read before
#' `collect()`.
#'
#' @section Verbs that read nothing:
#' * `filter()` and `filter_out()` skip the files that cannot have a matching row. They take what
#'   the `filter` of [icebergr_scan()] takes, and with
#'   `options(icebergr.unsupported = "local")` any other condition as well.
#' * `select()`, `rename()`, `rename_with()` and `relocate()` read only the columns that are
#'   left. They only change what is returned, and not the table.
#' * `slice_head()` stops reading once there are enough rows.
#'
#' `tbl |> rename(when = recorded_at) |> filter(when > start)` finds its files as well as the
#' table's own names would.
#'
#' Iceberg's metadata columns, which [icebergr_scan()] lists, are not the table's, so
#' `everything()` does not bring them. A verb that names one gets it: ``select(tbl, id, `_file`)``,
#' or ``count(tbl, `_file`)`` for the rows in each file.
#'
#' @section Verbs that read what they need:
#' `count()`, `tally()`, `distinct()` and `pull()` return their result at once. They read the
#' columns that they are about, and no others. A `count()` of all rows reads nothing.
#'
#' @section All other verbs:
#' `mutate()`, `arrange()`, `summarise()`, `group_by()`, joins and the like are errors that name
#' two ways to go on:
#' * `collect()` first, once a filter and a selection have left what fits into memory.
#' * [icebergr_to_duckdb()], and then the same verbs on `dplyr::tbl(con, name)`. DuckDB does the
#'   work there, and R gets the result only.
#'
#' To keep the rows of which another table has the key, a filter does better than a join:
#' `filter(tbl, id %in% other$id)` skips files.
#'
#' `rows_append()` and its relatives are errors that name the function which changes a table:
#' [icebergr_append()], [icebergr_upsert()] or [icebergr_delete()].
#'
#' @seealso `vignette("pushdown", package = "icebergr")`
#'
#' @examplesIf requireNamespace("dplyr", quietly = TRUE) && requireNamespace("tidyselect", quietly = TRUE)
#' tbl <- icebergr_example_table(rows = 100)
#' library(dplyr, warn.conflicts = FALSE)
#'
#' scan <- tbl |>
#'   filter(id > 1000, amount > 900) |>
#'   select(id, value = amount)
#' scan
#' collect(scan)
#'
#' count(tbl, event)
#' distinct(tbl, event)
#' @name icebergr_dplyr
NULL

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
    return(new_scan(scan))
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
  new_scan(add_filter(scan, rlang::new_quosure(which(all), call), named_by_filters(scan), call = call))
}

#' What a filter can name of a scan
#'
#' The columns that it returns, by the names that they have there, and then the table's others,
#' since a condition may be about a column that nobody wants to see.
#' @noRd
named_by_filters <- function(scan) {
  schema <- filter_schema(scan$tbl, scan$snapshot_id, scan$branch, scan$select, scan$names)
  if (is.null(scan$names)) {
    return(schema)
  }
  shown <- match(scan$select, schema$name)
  # A metadata column is not in the schema, and no filter can ask for one.
  known <- !is.na(shown)
  others <- setdiff(seq_along(schema$name), shown)
  others <- others[!schema$name[others] %in% scan$names]
  at <- c(shown[known], others)
  schema$real <- schema$name[at]
  schema$field_type <- schema$field_type[at]
  schema$name <- c(scan$names[known], schema$name[others])
  schema
}

#' @noRd
dplyr_collect <- function(x, ...) icebergr_collect(x, ...)

#' @noRd
dplyr_select <- function(.data, ...) {
  scan <- as_lazy_scan(.data)
  call <- rlang::current_env()
  # Without rows, but with the classes that the columns are collected as: where() asks
  # for those, and given logicals throughout it chose the wrong columns.
  choose <- function(scan) {
    tidyselect::eval_select(rlang::expr(c(...)), data = scan_prototype(scan), error_call = call)
  }
  scan <- with_asked_metadata(scan, choose)
  chosen <- choose(scan)
  if (!length(chosen)) {
    abort("`select()` chose no columns, and Iceberg cannot read zero columns.")
  }
  new_scan(choose_columns(scan, chosen, names(chosen)))
}

#' The scan with those of `named` too that are Iceberg's metadata columns
#'
#' They are not the table's, so `everything()` does not bring them.
#' @noRd
with_metadata <- function(scan, named) {
  columns <- scan_columns(scan)
  more <- setdiff(intersect(named, metadata_columns), c(columns$real, columns$name))
  if (length(more)) {
    scan$select <- c(columns$real, more)
    if (!is.null(scan$names)) scan$names <- c(scan$names, more)
  }
  scan
}

#' The scan with the metadata columns that `choose()`, which chooses columns of a scan, asks for
#' @noRd
with_asked_metadata <- function(scan, choose) {
  repeat {
    lacks <- tryCatch(
      {
        choose(scan)
        NULL
      },
      error = function(e) {
        # all_of() has an error of its own around the one that says which.
        while (!is.null(e) && !inherits(e, "vctrs_error_subscript_oob")) e <- e$parent
        e$i
      }
    )
    more <- with_metadata(scan, lacks)
    if (identical(more$select, scan$select)) {
      return(scan)
    }
    scan <- more
  }
}

#' @noRd
dplyr_rename <- function(.data, ...) {
  scan <- as_lazy_scan(.data)
  renamed <- tidyselect::eval_rename(rlang::expr(c(...)), data = scan_prototype(scan))
  names <- scan_vars(scan)
  names[renamed] <- names(renamed)
  new_scan(choose_columns(scan, seq_along(names), names))
}

#' @noRd
dplyr_rename_with <- function(.data, .fn, .cols = tidyselect::everything(), ...) {
  scan <- as_lazy_scan(.data)
  # No row is needed to say what it does to the names.
  names <- names(dplyr::rename_with(scan_prototype(scan), .fn, {{ .cols }}, ...))
  new_scan(choose_columns(scan, seq_along(names), names))
}

#' @noRd
dplyr_relocate <- function(.data, ..., .before = NULL, .after = NULL) {
  scan <- as_lazy_scan(.data)
  rlang::check_installed("tidyselect", reason = "to move columns.", version = "1.2.1")
  moved <- tidyselect::eval_relocate(
    rlang::expr(c(...)),
    data = scan_prototype(scan), before = rlang::enquo(.before), after = rlang::enquo(.after),
    before_arg = ".before", after_arg = ".after"
  )
  new_scan(choose_columns(scan, moved, names(moved)))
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
  new_scan(at_most(scan, n))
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
  call <- rlang::current_env()
  find <- function(which) {
    # A bare name is only looked up: the error does not say which one is missing.
    if (rlang::quo_is_symbol(which)) scan <<- with_metadata(scan, rlang::as_name(which))
    choose <- function(scan) tidyselect::vars_pull(scan_vars(scan), !!which, error_call = call)
    scan <<- with_asked_metadata(scan, choose)
    choose(scan)
  }
  col <- find(rlang::enquo(var))
  name <- rlang::enquo(name)
  name <- if (!rlang::quo_is_null(name)) find(name)
  # Both in one read: the rows of two can come in different orders.
  scan <- choose_columns(scan, match(unique(c(col, name)), scan_vars(scan)))
  data <- icebergr_collect(new_scan(scan))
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
    out <- tibble::tibble(n = count_scan(scan))
    if (!is.null(name)) names(out) <- name
    return(out)
  }
  # dplyr counts, given no more columns than that takes.
  data <- icebergr_collect(new_scan(read_by(scan, c(dots, if (!rlang::quo_is_null(wt)) list(wt)), "count")))
  dplyr::count(data, ..., wt = !!wt, sort = sort, name = name)
}

#' @noRd
dplyr_tally <- function(x, wt = NULL, sort = FALSE, name = NULL) {
  dplyr_count(x, wt = {{ wt }}, sort = sort, name = name)
}

#' @noRd
dplyr_distinct <- function(.data, ..., .keep_all = FALSE) {
  scan <- as_lazy_scan(.data)
  dots <- rlang::enquos(...)
  check_bool(.keep_all, ".keep_all")
  needed <- read_by(scan, dots, "distinct")
  if (length(dots) && !.keep_all) scan <- needed
  dplyr::distinct(icebergr_collect(new_scan(scan)), ..., .keep_all = .keep_all)
}

# Functions that can look at columns without a name for each in the call.
choosing_functions <- c("across", "c_across", "cur_data", "cur_data_all", "if_all", "if_any", "pick")

#' The scan with only the columns that some expressions read
#' @noRd
read_by <- function(scan, expressions, verb, call = rlang::caller_env()) {
  of <- filter_columns(union(scan_vars(scan), metadata_columns))
  chooses <- function(e) {
    is.call(e) && (called(e) %in% choosing_functions || any(vapply(as.list(e)[-1L], chooses, NA)))
  }
  all <- FALSE
  needed <- character()
  for (quo in expressions) {
    e <- rlang::quo_squash(quo)
    all <- all || chooses(e)
    # A name that is worked with can be the caller's, and one alone is a column.
    needed <- c(needed, if (is.symbol(e)) as.character(e) else value_columns(e, of, rlang::quo_get_env(quo)))
  }
  needed <- unique(needed)
  scan <- with_metadata(scan, needed)
  vars <- scan_vars(scan)
  at <- match(needed, vars)
  if (anyNA(at)) {
    abort(
      c(
        paste0("`", verb, "()` found no column named ", paste(encodeString(needed[is.na(at)], quote = "`"), collapse = ", "), "."),
        i = paste0("Columns are: ", paste(vars, collapse = ", "), ".")
      ),
      call = call
    )
  }
  if (all) {
    return(scan)
  }
  # Without any, it is the number of rows that counts.
  choose_columns(scan, if (length(at)) at else 1L)
}

# ---- the verbs that need the rows --------------------------------------------

# What needs all rows, or a place to put the result, and what changes a table instead.
refused_verbs <- c(
  "add_count", "add_tally", "anti_join", "arrange", "cross_join", "full_join", "group_by", "inner_join",
  "left_join", "mutate", "nest_by", "nest_join", "reframe", "right_join", "rowwise", "semi_join", "slice",
  "slice_max", "slice_min", "slice_sample", "slice_tail", "summarise", "transmute", "union_all"
)
changing_verbs <- c(
  rows_append = "icebergr_append", rows_insert = "icebergr_append", rows_update = "icebergr_upsert",
  rows_patch = "icebergr_upsert", rows_upsert = "icebergr_upsert", rows_delete = "icebergr_delete"
)

#' @noRd
refuse_verb <- function(verb) {
  force(verb)
  function(...) {
    abort(
      c(
        paste0("`", verb, "()` needs rows, and a table is not read before `collect()`."),
        i = paste0("In R, once it is small enough: collect(x) |> ", verb, "(...)."),
        i = paste0("In DuckDB: icebergr_to_duckdb(x, con, \"t\"), then dplyr::tbl(con, \"t\") |> ", verb, "(...).")
      ),
      call = environment()
    )
  }
}

#' @noRd
refuse_change <- function(verb, instead) {
  force(verb)
  force(instead)
  function(...) {
    abort(
      c(
        paste0("`", verb, "()` does not change an Iceberg table."),
        i = paste0("Use ", instead, "().")
      ),
      call = environment()
    )
  }
}

#' Every method for dplyr's generics
#' @noRd
dplyr_methods <- function() {
  c(
    list(
      collect = dplyr_collect,
      count = dplyr_count,
      distinct = dplyr_distinct,
      filter = dplyr_filter,
      filter_out = dplyr_filter_out,
      pull = dplyr_pull,
      relocate = dplyr_relocate,
      rename = dplyr_rename,
      rename_with = dplyr_rename_with,
      select = dplyr_select,
      slice_head = dplyr_slice_head,
      tally = dplyr_tally,
      tbl_vars = dplyr_tbl_vars,
      ungroup = function(x, ...) x
    ),
    sapply(refused_verbs, refuse_verb, simplify = FALSE),
    Map(refuse_change, names(changing_verbs), changing_verbs)
  )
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
  scan <- as_lazy_scan(x)
  check_count(n, "n")
  new_scan(at_most(scan, n))
}

#' @rdname head.icebergr_scan
#' @export
head.icebergr_table <- function(x, n = 6L, ...) {
  scan <- as_lazy_scan(x)
  check_count(n, "n")
  new_scan(at_most(scan, n))
}
