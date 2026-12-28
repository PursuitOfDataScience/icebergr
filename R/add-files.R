# Making files that exist part of a table.

#' Add existing Parquet files to an Iceberg table
#'
#' Makes Parquet files part of a table where they are, without reading or copying their rows.
#' That turns a folder that `arrow::write_dataset()` wrote, or the files of a Hive table, into
#' rows of an Iceberg table within seconds, however large it is.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param files The paths of Parquet files, or their addresses in object storage. For the ones
#'   in a directory: `list.files("export", "[.]parquet$", recursive = TRUE, full.names = TRUE)`.
#' @inheritParams icebergr_append
#'
#' @return An updated `icebergr_table` handle. The handle passed in is
#'   unchanged, so reassign it: `tbl <- icebergr_add_files(tbl, files)`.
#'
#'   What was done is said in a message of class `icebergr_rows_changed`. A program finds the
#'   numbers in the condition's fields: `added`, `files_added` and `files_empty`. Files without
#'   rows are left out.
#'
#' @details
#' From then on the files belong to the table. [icebergr_drop_table()] with `purge = TRUE`
#' deletes them with the rest of it, and so does removing the last snapshot that has them
#' together with its files. Leave them where they are, do not change them, and do not add a file
#' that another table has.
#'
#' Only the end of each file is read, where Parquet says what is in it. That has to show that
#' every engine can read the file as part of the table:
#'
#' * Its columns have the names that they have in the table, and the same types. An integer
#'   column of the file may be `long` in the table, a `float` one `double`, and a decimal may
#'   have more digits there. A column that the file lacks is `NA` in its rows, or has the
#'   default that it has in the table.
#' * Its times are in microseconds, as `arrow::write_parquet()` has them for a `POSIXct`.
#' * All of its rows are in one partition, if the table has any. The smallest and largest values
#'   that the file records tell which. A column that stands only in the names of the directories,
#'   as in `export/region=north/part-0.parquet`, is read from there if the table is partitioned
#'   by it.
#'
#' A file that does not fit is an error that says why, and none of the files is added then.
#' [icebergr_append()] takes the rows of such a file, and converts and sorts them as the table
#' needs it. An error of class `icebergr_already_exists` is for a file that the table has. To
#' add what is new in a directory that grows, take those out before:
#' `setdiff(normalizePath(files, "/"), icebergr_files(tbl)$file_path)`.
#'
#' Most Parquet files have only names for their columns, where Iceberg goes by numbers. The table
#' property `schema.name-mapping.default` says which is which, and is set when such files are
#' added. [icebergr_update_schema()] keeps it right when a column gets another name.
#'
#' @seealso [icebergr_register_table()] for files that are an Iceberg table already.
#'
#' @examples
#' # A directory of Parquet files, as another program might have left it.
#' export <- tempfile("export")
#' dir.create(export)
#' events <- icebergr_example_table(rows = 10)
#' invisible(file.copy(icebergr_files(events)$file_path, export))
#'
#' # A table with their columns, and the files in it.
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' icebergr_create_namespace(catalog, "db")
#' tbl <- icebergr_create_table(catalog, "db.events", icebergr_collect(events))
#' tbl <- icebergr_add_files(tbl, list.files(export, "[.]parquet$", full.names = TRUE))
#' icebergr_collect(tbl)
#' @export
icebergr_add_files <- function(tbl, files, properties = NULL, branch = NULL) {
  tbl <- live_table(tbl)
  files <- files_to_add(files)
  settings <- write_settings(tbl, properties = properties, branch = branch)
  done <- list(files = 0, added = 0, empty = 0)
  if (length(files)) {
    out <- committed(tbl, (done <- rs_table_add_files(ptr_of(tbl), files, settings))$ptr)
    if (!is.null(out)) tbl <- out
  }
  said <- if (!length(files)) {
    "`files` is empty, so nothing was changed."
  } else if (!done$files) {
    "None of the files has any rows, so nothing was changed."
  } else {
    c(
      paste0("Added ", counted(done$files, "file"), " with ", counted(done$added, "row"), "."),
      i = if (done$empty) paste0(counted(done$empty, "file"), " without rows left out.")
    )
  }
  rlang::inform(
    said,
    class = "icebergr_rows_changed",
    added = done$added, files_added = done$files, files_empty = done$empty
  )
  tbl
}

# The files that `files` names, each as the table is to have it.
#' @noRd
files_to_add <- function(files, call = rlang::caller_env()) {
  if (!is.character(files) || anyNA(files) || !all(nzchar(files))) {
    abort(
      "`files` must be the paths of Parquet files, as list.files() returns them.",
      call = call
    )
  }
  if (length(not_text(files))) {
    abort("`files` has a path that is not valid text.", call = call)
  }
  files <- enc2utf8(as.vector(files))
  local <- is_local_dir(files)
  paths <- vapply(local_path(files[local]), absolute_path, "", USE.NAMES = FALSE)
  named <- function(paths) paste(encodeString(utils::head(paths, 5), quote = "\""), collapse = ", ")
  if (any(folder <- dir.exists(paths))) {
    abort(
      c(
        paste0("`files` must name files, and this is a directory: ", named(files[local][folder][1L]), "."),
        i = paste0(
          "For the Parquet files in it: list.files(", named(files[local][folder][1L]),
          ", \"[.]parquet$\", recursive = TRUE, full.names = TRUE)"
        )
      ),
      call = call
    )
  }
  if (any(missing <- !file.exists(paths))) {
    more <- sum(missing) - 5L
    abort(
      paste0(
        "There is no file ", named(files[local][missing]),
        if (more > 0) paste0(", nor ", more, " more of `files`"), "."
      ),
      class = "icebergr_not_found",
      call = call
    )
  }
  files[local] <- as_iceberg_location(paths)
  files
}
