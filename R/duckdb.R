# Handing rows to DuckDB.
#
# DuckDB's R package takes an Arrow stream only through the arrow package, and can read one
# once. DBI's own way for a stream makes R data frames of it, which have no uuid, decimal or
# time with a zone. But DuckDB reads Parquet itself, with every type that Iceberg has. So a scan
# is written to one temporary file after another, and DuckDB copies each into a table.

#' Hand a table to DuckDB
#'
#' Copies what a scan returns into a table of a DuckDB connection, where SQL and all of
#' dplyr's verbs work on it. The rows do not pass through R, so there may be more of them than
#' fit into its memory, and every column keeps its exact type.
#'
#' @param x An `icebergr_scan` from [icebergr_scan()] or dplyr's verbs, or an
#'   `icebergr_table`.
#' @param con A connection to DuckDB, from `DBI::dbConnect(duckdb::duckdb())`.
#' @param name The name of the table in DuckDB. For one in another schema, a [DBI::Id()] and
#'   `temporary = FALSE`.
#' @param ... Nothing else, so that a mistyped argument is an error.
#' @param temporary Whether the table is gone once the connection is closed. `FALSE` keeps it
#'   in the database.
#' @param overwrite Whether to replace a table of this name. The old one is there until every
#'   row of the new one has arrived. A temporary table replaces only a temporary one.
#'
#' @return `name`, invisibly.
#'
#' @section What this is for:
#' DuckDB sorts, joins and aggregates more than fits into memory. icebergr brings the
#' table to it: from any of its catalogs, with that catalog's credentials, as of any snapshot,
#' and only the rows and columns that the scan is about. So filter and select first, and let
#' DuckDB do the rest.
#'
#' What DuckDB has is a copy of the snapshot that was read. A later change of the Iceberg table
#' does not reach it; `overwrite = TRUE` reads again.
#'
#' While they are copied, the rows pass through files in [tempdir()], which take 256 MB of disk
#' space at most.
#'
#' @section And back:
#' [icebergr_write()], [icebergr_append()] and the other functions that change a table take
#' the result of a query as it comes from DuckDB, without a data frame in between:
#' ```r
#' icebergr_append(tbl, DBI::dbGetQueryArrow(con, "SELECT * FROM events WHERE amount > 0"))
#' ```
#' For a dplyr pipeline on a table of DuckDB, the query is `dbplyr::sql_render(pipeline)`.
#'
#' Use duckdb 2.0.0 or later for this: with it, lists, maps, variants and geometries come as
#' they are.
#'
#' @section DuckDB's own extension for Iceberg:
#' DuckDB can read an Iceberg table where it is, with
#' `SELECT * FROM iceberg_scan('<metadata file>')`, and `tbl$metadata_location` names the file.
#' That suits a query over a whole table, which then need not be copied. The extension is
#' downloaded from the internet when it is first used, and it needs credentials of its own.
#'
#' @seealso [icebergr_dplyr] for the verbs that need no DuckDB, and
#'   [nanoarrow::as_nanoarrow_array_stream()][as_nanoarrow_array_stream.icebergr_scan] for
#'   everything else that reads Arrow.
#'
#' @examplesIf requireNamespace("duckdb", quietly = TRUE)
#' tbl <- icebergr_example_table(rows = 100)
#' con <- DBI::dbConnect(duckdb::duckdb())
#'
#' icebergr_to_duckdb(icebergr_scan(tbl, filter = id > 1000), con, "events")
#' DBI::dbGetQuery(con, "
#'   SELECT event, count(*) AS n, median(amount) AS typical
#'   FROM events GROUP BY event ORDER BY n DESC
#' ")
#'
#' DBI::dbDisconnect(con)
#' @export
icebergr_to_duckdb <- function(x, con, name, ..., temporary = TRUE, overwrite = FALSE) {
  rlang::check_dots_empty()
  scan <- as_lazy_scan(x)
  if (!inherits(con, "duckdb_connection")) {
    abort(c(
      "`con` must be a connection to DuckDB.",
      i = "Open one with: con <- DBI::dbConnect(duckdb::duckdb())."
    ))
  }
  check_bool(temporary, "temporary")
  check_bool(overwrite, "overwrite")
  check_duckdb_names(scan_vars(scan))
  at <- duckdb_table(con, name, temporary)

  if (!overwrite && at$taken()) {
    abort(c(
      paste0("DuckDB has a table ", at$label, " already."),
      i = "Choose another name, or replace it with `overwrite = TRUE`."
    ))
  }

  # Only a table that has all of its rows gets the name.
  ours <- paste0("icebergr_", basename(tempfile("")))
  made <- FALSE
  on.exit(if (made) try(DBI::dbExecute(con, paste("DROP TABLE", at$sql(ours))), silent = TRUE), add = TRUE)
  file <- tempfile("icebergr-", fileext = ".parquet")
  on.exit(unlink(file), add = TRUE)
  from <- paste0(" SELECT * FROM read_parquet(", DBI::dbQuoteString(con, no_pattern(file)), ")")

  with_progress({
    reader <- start_scan(scan, for_r = FALSE)
    repeat {
      part <- rs_reader_parquet(reader, file, duckdb_part_bytes)
      into <- if (made) "INSERT INTO" else if (temporary) "CREATE TEMPORARY TABLE" else "CREATE TABLE"
      DBI::dbExecute(con, paste0(into, " ", at$sql(ours), if (!made) " AS", from))
      made <- TRUE
      unlink(file)
      if (!part$more) break
    }
  })

  if (overwrite) DBI::dbExecute(con, paste("DROP TABLE IF EXISTS", at$sql()))
  DBI::dbExecute(con, paste("ALTER TABLE", at$sql(ours), "RENAME TO", at$own_name))
  made <- FALSE
  invisible(name)
}

# How large one of the files gets that the rows pass through.
duckdb_part_bytes <- 256e6

#' Where a table of DuckDB is: in which database and schema
#'
#' Said in full, since a short name can be that of a temporary table as well as of another.
#' @noRd
duckdb_table <- function(con, name, temporary, call = rlang::caller_env()) {
  one <- rlang::is_string(name) && !is.na(name) && nzchar(name)
  if (!one && !inherits(name, "Id")) {
    abort("`name` must be the name of the table in DuckDB, a string or a DBI::Id().", call = call)
  }
  parts <- if (one) as.character(name) else unname(name@name)
  own_name <- parts[[length(parts)]]
  if (temporary && length(parts) > 1L) {
    abort(
      c(
        "A temporary table of DuckDB is in no schema.",
        i = paste0("Use the name \"", own_name, "\" alone, or `temporary = FALSE`.")
      ),
      call = call
    )
  }
  current <- unlist(DBI::dbGetQuery(con, "SELECT current_database(), current_schema()"), use.names = FALSE)
  where <- if (temporary) c("temp", "main") else if (length(parts) == 1L) current else parts[-length(parts)]
  quoted <- function(x) as.character(DBI::dbQuoteIdentifier(con, x))
  list(
    label = encodeString(paste(parts, collapse = "."), quote = "`"),
    own_name = quoted(own_name),
    sql = function(table = own_name) paste(quoted(c(where, table)), collapse = "."),
    # Whether the name means something to the caller. Looked up, because DBI::dbExistsTable()
    # tries to read it, and an error ends the transaction that the caller may be in.
    taken = function() {
      found <- DBI::dbGetQuery(
        con,
        "SELECT table_catalog, table_schema FROM information_schema.tables WHERE lower(table_name) = lower(?)",
        params = list(own_name)
      )
      could_be <- switch(length(parts),
        list(c("temp", "main"), current),
        list(c(current[[1L]], where), c(where, "main")),
        list(where)
      )
      any(paste(found[[1L]], found[[2L]], sep = "\r") %in% vapply(could_be, paste, "", collapse = "\r"))
    }
  )
}

#' DuckDB takes `id` and `ID` for the same column, and would call the second `ID_1`
#' @noRd
check_duckdb_names <- function(names, call = rlang::caller_env()) {
  at <- anyDuplicated(tolower(names))
  if (at) {
    same <- names[tolower(names) == tolower(names[[at]])]
    abort(
      c(
        paste0(
          paste(encodeString(same, quote = "`"), collapse = " and "),
          " would be the same column in DuckDB, which does not tell upper case from lower case."
        ),
        i = paste0("Give one another name: icebergr_scan(tbl, select = c(other = \"", names[[at]], "\", ...)).")
      ),
      call = call
    )
  }
}

#' A path in which DuckDB sees no pattern for several files
#' @noRd
no_pattern <- function(path) gsub("([*?[])", "[\\1]", normalizePath(path, "/", mustWork = FALSE))
