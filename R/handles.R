# What a table and a scan have in common with a data frame.
#
# Both are lists with a pointer into the Rust side. As R has it for any list, `tbl$id` would be
# the part that is called `ident`, `nrow(tbl)` nothing, and `unique(tbl)` a piece of the
# handle. Here they answer for the table's columns instead, from its metadata where that is
# possible. So the package itself takes a handle's parts with `own()` and `ptr_of()`, and a
# scan's from the list that `check_scan()` returns.

#' A part of a handle
#' @noRd
own <- function(x, part) .subset2(x, part)

#' @noRd
ptr_of <- function(tbl) .subset2(tbl, "ptr")

#' @export
names.icebergr_table <- function(x) scan_vars(as_lazy_scan(x))

#' @export
names.icebergr_scan <- function(x) scan_vars(as_lazy_scan(x))

#' @export
length.icebergr_table <- function(x) length(names(x))

#' @export
length.icebergr_scan <- function(x) length(names(x))

#' @export
dimnames.icebergr_table <- function(x) list(NULL, names(x))

#' @export
dimnames.icebergr_scan <- function(x) list(NULL, names(x))

#' @export
dim.icebergr_table <- function(x) dim_of(as_lazy_scan(x))

#' @export
dim.icebergr_scan <- function(x) dim_of(as_lazy_scan(x))

#' @noRd
dim_of <- function(scan) {
  rows <- tryCatch(known_rows(scan), icebergr_restricted = function(e) NA_real_)
  if (is.na(rows) || rows <= .Machine$integer.max) rows <- as.integer(rows)
  c(rows, length(scan_vars(scan)))
}

#' How many rows a scan returns, or NA if only reading them can tell
#' @noRd
known_rows <- function(scan) {
  ptr <- ptr_of(scan$tbl)
  rs_check_unrestricted(ptr)
  if (!is.null(scan$filter_tree) || length(scan$conditions) || !is.null(scan$after)) {
    return(NA_real_)
  }
  id <- if (is.null(scan$snapshot_id)) rs_table_current_snapshot(ptr) else scan$snapshot_id
  rows <- if (is.null(id)) {
    0
  } else {
    snapshots <- rs_table_snapshots(ptr)
    summary <- snapshots$summary[match(id, snapshots$snapshot_id)]
    deletes <- summary_number(summary, "total-delete-files")
    # The total counts the rows of the data files, those too that a delete file takes away.
    if (is.na(deletes) || deletes == 0) summary_number(summary, "total-records") else NA_real_
  }
  if (is.null(scan$limit)) rows else min(rows, scan$limit)
}

#' @export
`$.icebergr_table` <- function(x, name) read_column(x, name)

#' @export
`$.icebergr_scan` <- function(x, name) read_column(x, name)

#' @export
`[[.icebergr_table` <- function(x, i, ..., exact = TRUE) {
  rlang::check_dots_empty()
  read_column(x, i)
}

#' @export
`[[.icebergr_scan` <- function(x, i, ..., exact = TRUE) {
  rlang::check_dots_empty()
  read_column(x, i)
}

#' One column, by its name or its position, read
#'
#' If there is none of that name, a part of the handle, as scripts have used.
#' @noRd
read_column <- function(x, i, call = rlang::caller_env()) {
  if (!(is.character(i) || is.numeric(i)) || length(i) != 1L || is.na(i)) {
    abort("A column is chosen by its name, or by its position.", call = call)
  }
  if (is.character(i)) i <- text_for_rust(i)
  parts <- unclass(x)
  if (is.character(i) && i %in% names(parts)) {
    # Without the catalog a handle that comes from a file has its parts, and no more.
    columns <- tryCatch(names(x), error = function(e) NULL)
    if (!i %in% columns) {
      return(parts[[i]])
    }
  }
  scan <- as_lazy_scan(x, call = call)
  vars <- scan_vars(scan)
  at <- if (is.character(i)) match(i, vars) else match(i, seq_along(vars))
  if (is.na(at)) {
    abort(
      c(
        if (is.character(i)) {
          paste0("There is no column ", encodeString(i, quote = "`"), ".")
        } else {
          paste0("There is no column ", i, ": the last one is ", length(vars), ".")
        },
        i = paste0("Columns are: ", paste(vars, collapse = ", "), ".")
      ),
      call = call
    )
  }
  icebergr_collect(new_scan(choose_columns(scan, at)))[[1L]]
}

#' @export
as.list.icebergr_table <- function(x, ...) as.list(icebergr_collect(x, ...))

#' @export
as.list.icebergr_scan <- function(x, ...) as.list(icebergr_collect(x, ...))

# ---- looking at one ----------------------------------------------------------

#' What Iceberg calls the type of each column of a scan
#' @noRd
scan_types <- function(scan) {
  real <- scan_columns(scan)$real
  schema <- scan_schema(scan)
  type <- schema$field_type[match(real, schema$name)]
  meta <- c(
    "_file" = "string", "_pos" = "long", "_spec_id" = "int", "_partition" = "struct",
    "_row_id" = "long", "_last_updated_sequence_number" = "long"
  )
  ifelse(is.na(type), meta[real], type)
}

#' @importFrom utils str
#' @export
str.icebergr_table <- function(object, ..., indent.str = " ") {
  str_scan(as_lazy_scan(object), "Iceberg table", indent.str)
  invisible()
}

#' @export
str.icebergr_scan <- function(object, ..., indent.str = " ") {
  str_scan(as_lazy_scan(object), "Scan of the Iceberg table", indent.str)
  invisible()
}

#' @noRd
str_scan <- function(scan, what, indent) {
  dim <- dim_of(scan)
  rows <- if (is.na(dim[[1L]])) "rows not counted" else counted(dim[[1L]], "row")
  cat(what, " ", name_label(own(scan$tbl, "ident")), ": ", rows, ", ", counted(dim[[2L]], "column"), "\n", sep = "")
  lines <- paste0(indent, "$ ", format(scan_vars(scan)), ": ", scan_types(scan))
  cat(strtrim(lines, getOption("width")), sep = "\n")
}

#' pillar's own, which reads as many rows as fit on a line
#' @noRd
glimpse_scan <- function(x, width = NULL, ...) {
  glimpse <- utils::getS3method("glimpse", "tbl", optional = TRUE, envir = asNamespace("pillar"))
  if (is.null(glimpse)) {
    str(x)
    return(invisible(x))
  }
  glimpse(x, width = width, ...)
}

#' @exportS3Method utils::.DollarNames
.DollarNames.icebergr_table <- function(x, pattern = "") completions(x, pattern)

#' @exportS3Method utils::.DollarNames
.DollarNames.icebergr_scan <- function(x, pattern = "") completions(x, pattern)

#' @noRd
completions <- function(x, pattern) {
  found <- grep(pattern, names(x), value = TRUE)
  # RStudio looks at each of them to see what it is, unless it is told, and here that would
  # read the table.
  structure(found, types = rep(0L, length(found)), suppressTypeInference = TRUE)
}

# ---- what a data frame has and a table has not -------------------------------

#' @noRd
no_subset <- function(call = rlang::caller_env()) {
  abort(
    c(
      "A table that has not been read has no rows and columns for `[` to choose from.",
      i = "Say which to read: icebergr_scan(tbl, select = c(\"a\", \"b\"), filter = a > 1).",
      i = "`tbl$a` reads one column, and icebergr_collect(tbl) everything."
    ),
    call = call
  )
}

#' @export
`[.icebergr_table` <- function(x, ...) no_subset()

#' @export
`[.icebergr_scan` <- function(x, ...) no_subset()

#' @importFrom utils tail
#' @export
tail.icebergr_table <- function(x, ...) no_tail()

#' @export
tail.icebergr_scan <- function(x, ...) no_tail()

#' @noRd
no_tail <- function(call = rlang::caller_env()) {
  abort(
    c(
      "`tail()` would be the last rows, and Iceberg keeps rows in no order.",
      i = "Say which ones you mean with a filter, or read them all and sort them.",
      i = "The rows that were appended since a snapshot: icebergr_scan(tbl, after = snapshot_id)."
    ),
    call = call
  )
}

#' @export
unique.icebergr_table <- function(x, incomparables = FALSE, ...) no_unique()

#' @export
unique.icebergr_scan <- function(x, incomparables = FALSE, ...) no_unique()

#' @noRd
no_unique <- function(call = rlang::caller_env()) {
  abort(
    c(
      "`unique()` would have to read every column.",
      i = "Read those that you need: unique(icebergr_collect(icebergr_scan(tbl, select = \"a\"))).",
      i = "With dplyr: distinct(tbl, a)."
    ),
    call = call
  )
}

#' @noRd
no_change <- function(call = rlang::caller_env()) {
  abort(
    c(
      "A table cannot be changed by assigning to it.",
      i = "icebergr_upsert() and icebergr_overwrite() change rows, and icebergr_update_schema() columns.",
      i = "To change what you have read and not the table: x <- icebergr_collect(tbl)."
    ),
    call = call
  )
}

#' @export
`$<-.icebergr_table` <- function(x, name, value) no_change()

#' @export
`$<-.icebergr_scan` <- function(x, name, value) no_change()

#' @export
`[[<-.icebergr_table` <- function(x, i, value) no_change()

#' @export
`[[<-.icebergr_scan` <- function(x, i, value) no_change()

#' @export
`[<-.icebergr_table` <- function(x, ..., value) no_change()

#' @export
`[<-.icebergr_scan` <- function(x, ..., value) no_change()

#' @export
`names<-.icebergr_table` <- function(x, value) no_change()

#' @export
`names<-.icebergr_scan` <- function(x, value) no_change()
