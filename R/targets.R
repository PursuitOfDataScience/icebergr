# Tables in a targets pipeline.

#' Tables and scans in a targets pipeline
#'
#' A format for `targets::tar_target()` that stores which table it is and which snapshot of it,
#' a few hundred bytes, and never the rows. What depends on the table is then out of date exactly
#' when the table has a new snapshot or other columns.
#'
#' @return A string for the `format` argument of `targets::tar_target()`.
#'
#' @details
#' A target whose command is [icebergr_table()] or [icebergr_scan()] costs next to nothing to
#' run, so let it run each time, with `cue = tar_cue(mode = "always")`. That is how the pipeline
#' notices that the table has changed. If it has not, the targets after it are skipped.
#'
#' They get the table or the scan as it was at the stored snapshot, also if somebody writes to
#' the table while the pipeline runs. [icebergr_expire_snapshots()] can remove that snapshot, and
#' then only running the pipeline again helps.
#'
#' The catalog is stored by its type, its address and its properties, without any credential;
#' those are read from the environment again. A `memory` catalog is gone with the R process that
#' it is in, so use another. A scan cannot be stored if R evaluates a part of its filter.
#'
#' @seealso [icebergr_cite()] for saying in a paper which rows a pipeline has read.
#'
#' @examplesIf requireNamespace("targets", quietly = TRUE)
#' format <- icebergr_tar_format()
#'
#' \dontrun{
#' # _targets.R
#' library(targets)
#' library(icebergr)
#' list(
#'   tar_target(
#'     events,
#'     icebergr_table(icebergr_catalog("rest", uri = "https://catalog.example.com"), "db.events"),
#'     format = icebergr_tar_format(), cue = tar_cue(mode = "always")
#'   ),
#'   tar_target(large, icebergr_collect(icebergr_scan(events, filter = amount > 900)))
#' )
#' }
#' @export
icebergr_tar_format <- function() {
  rlang::check_installed("targets", reason = "to store a table in one of its pipelines.")
  # targets keeps these as text, so they have to find everything by themselves.
  targets::tar_format(
    read = function(path) asNamespace("icebergr")$read_recipe(path),
    write = function(object, path) asNamespace("icebergr")$write_recipe(object, path),
    convert = function(object) asNamespace("icebergr")$check_storable(object)
  )
}

#' Refuse what this format cannot store
#' @noRd
check_storable <- function(x) {
  # A target that failed is NULL, if the pipeline says so.
  if (!is.null(x) && !inherits(x, c("icebergr_table", "icebergr_scan"))) {
    abort(c(
      "icebergr_tar_format() is for a target that returns a table or a scan.",
      i = "What icebergr_collect() returns is a data frame, which the usual formats store."
    ))
  }
  x
}

#' Write down how to find a table or a scan again, as R code
#'
#' As text, because targets compares files, and one of saveRDS() differs with the version of R.
#' @noRd
write_recipe <- function(x, path) {
  parts <- if (!is.null(x)) recipe_of(x)
  entries <- vapply(names(parts), FUN.VALUE = "", function(name) {
    value <- parts[[name]]
    paste0("  ", name, " = ", several(string_code(as.character(value)), rlang::names2(value)))
  })
  text <- c(
    "# A table or a scan, as icebergr::icebergr_tar_format() stores it.",
    if (length(entries)) c("list(", paste0(entries, c(rep(",", length(entries) - 1L), "")), ")") else "NULL"
  )
  writeLines(enc2utf8(text), path, useBytes = TRUE)
}

#' What it takes to find a table or a scan again: vectors of text
#' @noRd
recipe_of <- function(x, call = rlang::caller_env()) {
  scan <- if (inherits(x, "icebergr_scan")) check_scan(x)
  tbl <- live_table(if (is.null(scan)) x else scan$tbl)
  catalog <- own(tbl, "catalog")$recipe
  if (is.null(catalog)) {
    abort(
      c(
        "This table's catalog was given a credential as an argument, which is never stored.",
        i = "Set it in the environment instead; see icebergr_catalog()."
      ),
      call = call
    )
  }
  if (identical(catalog$type, "memory")) {
    abort(
      c(
        "A memory catalog is gone when its R process ends, and a pipeline has to find its tables again.",
        i = "Use a \"directory\" catalog for tables in a local directory."
      ),
      call = call
    )
  }
  state <- own(tbl, "state")
  parts <- list(
    what = if (is.null(scan)) "table" else "scan",
    catalog = unlist(catalog[c("type", "uri", "warehouse", "storage", "name")]),
    properties = unlist(catalog$props),
    table = own(tbl, "ident"),
    snapshot = if (!is.na(state$snapshot_id)) state$snapshot_id,
    schema = state$schema_id
  )
  if (!is.null(scan)) {
    if (length(scan$conditions)) {
      abort(
        c(
          "A scan with conditions that R evaluates cannot be stored in a pipeline.",
          i = "Store the scan without them, and filter what icebergr_collect() returns of it."
        ),
        call = call
      )
    }
    # A branch moves on, so this is of the snapshot that it is at.
    if (!is.null(scan$branch)) check_columns_of(scan, scan$snapshot_id, call)
    select <- scan$select
    if (!is.null(scan$names)) names(select) <- scan$names
    parts <- c(parts, list(
      filter = if (!is.null(scan$filter_tree)) exact_filter(scan),
      select = select,
      snapshot_id = scan$snapshot_id,
      after = scan$after,
      limit = scan$limit,
      batch_size = scan$batch_size,
      concurrency = scan$concurrency
    ))
    numbers <- intersect(c("limit", "batch_size", "concurrency"), names(present_in(parts)))
    parts[numbers] <- lapply(parts[numbers], number_code)
  }
  present_in(parts)
}

#' The table or the scan that `write_recipe()` has written down
#' @noRd
read_recipe <- function(path) {
  code <- parse(text = readLines(path, encoding = "UTF-8", warn = FALSE), keep.source = FALSE, encoding = "UTF-8")
  parts <- rlang::eval_bare(code[[1L]], value_env())
  if (is.null(parts)) {
    return(NULL)
  }
  catalog <- c(as.list(parts$catalog), list(props = as.list(parts$properties)))
  now <- icebergr_table(revive_catalog(list(recipe = catalog)), parts$table)
  state <- list(
    snapshot_id = if (is.null(parts$snapshot)) NA_character_ else parts$snapshot,
    schema_id = as.integer(parts$schema)
  )
  ptr <- table_at(ptr_of(now), state, own(now, "metadata_location"))
  if (is.null(ptr)) {
    abort(
      c(
        paste0(name_label(parts$table), " no longer has snapshot ", state$snapshot_id, ", which the pipeline has read."),
        i = "Run the pipeline again, with targets::tar_make()."
      ),
      class = "icebergr_not_found"
    )
  }
  tbl <- new_icebergr_table(ptr, own(now, "catalog"))
  if (parts$what == "table") {
    return(tbl)
  }
  number <- function(x) if (!is.null(x)) as.numeric(x)
  filter <- if (!is.null(parts$filter)) rlang::new_quosure(rlang::parse_expr(parts$filter), value_env())
  icebergr_scan(tbl,
    filter = !!filter, select = parts$select, limit = number(parts$limit),
    snapshot_id = parts$snapshot_id, after = parts$after, batch_size = number(parts$batch_size),
    concurrency = number(parts$concurrency), unsupported = "error"
  )
}
