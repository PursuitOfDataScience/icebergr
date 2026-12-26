# Reads, with pushdown.

#' Scan an Iceberg table
#'
#' Describes a read without performing it. Pass the result to
#' [icebergr_collect()] or [as.data.frame()] to materialise it.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param filter An unquoted R expression, pushed down to Iceberg. See
#'   *Pushdown* below for what can be expressed.
#' @param select Character vector of columns to read. `NULL` reads all of them.
#' @param limit Maximum number of rows to return, or `NULL` for no limit. See
#'   *Pushdown* for an important caveat.
#' @param snapshot_id Read this snapshot instead of the current one. A character
#'   id from [icebergr_snapshots()].
#' @param as_of Read the table as it was at this time, a `POSIXct` or `Date`.
#'   Resolved against the table's snapshot log to the snapshot that was current
#'   at that moment, so a snapshot a rollback abandoned, or one that only ever
#'   existed on another branch, is not selected even though it carries a matching
#'   timestamp. Cannot be combined with `snapshot_id`. With `ref`, resolved
#'   along that branch's own history instead.
#' @param ref Read a branch or tag rather than the table's current state, by
#'   name; see [icebergr_refs()]. Cannot be combined with `snapshot_id`.
#' @param batch_size The most rows that an Arrow batch has, at least 1. `NULL` chooses: 8,192,
#'   or 1,024 for a table whose rows are large. Affects speed and memory use, not results.
#' @param case_sensitive Whether column names in `filter` and `select` are
#'   matched case-sensitively. When `FALSE`, each name is resolved to the
#'   table's own spelling before the scan is planned, so `select = "ID"` reads
#'   the column the table calls `id`.
#'
#'   An exact match always wins. Iceberg column names are case-sensitive, so a
#'   table may hold both `id` and `ID`; asking for `ID` reads `ID`, not whichever
#'   the two happen to be ordered. A name that matches no column exactly and more
#'   than one case-insensitively is ambiguous, and is an error rather than a
#'   silent choice between them.
#' @param concurrency How many manifests and data files to read at once, or
#'   `NULL` for `iceberg-rust`'s default (the number of CPU cores). A tuning
#'   knob for large scans on fast storage; it affects speed, not results.
#'
#' @return An `icebergr_scan` object. Materialise it with [icebergr_collect()],
#'   process it batch by batch with [icebergr_scan_batches()], or hand it to
#'   Arrow, DuckDB or anything else that reads an Arrow stream with
#'   `nanoarrow::as_nanoarrow_array_stream()`. If dplyr is installed, its
#'   `filter()`, `select()`, `slice_head()`, `pull()`, `count()` and
#'   `collect()` work on a scan, and on a table, lazily.
#'
#' @section Pushdown:
#' `filter` and `select` are pushed down into scan planning, which is the whole
#' performance argument for Iceberg over reading raw Parquet: manifests carry
#' per-file statistics, so entire files and row groups are skipped before any
#' bytes are read. Inspect the effect with [icebergr_scan_plan()].
#'
#' `limit` is **not** pushed down: `iceberg-rust` has no row limit in its scan
#' API, so the same files are planned and rows are counted as batches arrive.
#' It bounds how much is decoded and converted, not how much is planned. Whatever
#' reads the scan gets that many rows, another table's [icebergr_append()] and an
#' Arrow stream included.
#'
#' Filters may use `==`, `!=`, `<`, `<=`, `>`, `>=`, `&`, `|`, `!`, `%in%`,
#' `is.na()`, `is.nan()` and `startsWith()`, and a boolean column on its own
#' (`filter = active` or `!active`). A bare name is read as a column when the
#' table has a column of that name, and otherwise evaluated in the calling
#' environment, so `filter = year == target` works with a local `target`. That
#' holds wherever the name appears: an Iceberg predicate compares a column with a
#' value, so a filter naming a column on both sides, such as `a > b`, is refused
#' rather than reading `b` from the calling environment. Anything more elaborate
#' should be applied in R after collecting.
#'
#' The rlang pronouns make the choice explicit: `.data$year` is always the
#' column and `.env$year` always the local variable, so a variable may share a
#' column's name. `!!` injects a value or a whole expression built elsewhere,
#' and `.data[[name]]` takes a column name held in a string, which is how a
#' function wrapping `icebergr_scan()` passes one through. As in dplyr, `!!x`
#' is always injection; write a double negation as `!(!x)`.
#'
#' A filter keeps the rows R's own evaluation of it would keep, `NA` and `NaN`
#' included, although Iceberg's rules for them differ: no comparison matches a
#' `NaN`, `is.na()` is `TRUE` for one, `x == 0` matches `-0` as well as `0`, and
#' `!(x %in% c(1, 2))` keeps the rows where `x` is `NA`, since `%in%` is never
#' `NA` in R. A value that the column's type cannot hold is compared as R does it:
#' `id < 2.5` and `id < Inf` work on an `int` column, and `id == 2.5` matches
#' nothing. The exception is an ordering comparison between strings, which
#' follows Iceberg's byte order; that agrees with R only in the C locale.
#'
#' `startsWith()` is pushed down only against a `string` column, since Iceberg
#' defines a prefix comparison for no other type.
#'
#' @section Metadata columns:
#' `select` may also name Iceberg's metadata columns, which are not part of the
#' table's schema: `_file` (the data file each row came from), `_pos` (its
#' position in that file), `_spec_id` (the partition spec it was written
#' under) and `_partition` (its partition values, as a struct). They are
#' matched exactly, whatever `case_sensitive` says, and a table column of the
#' same name wins.
#'
#' @section Column names and time travel:
#' Iceberg records a schema per snapshot, and a read of the past has the schema
#' of the snapshot it reads: the one named by `snapshot_id`, or the one `as_of`
#' or a tag resolves to. `filter` and `select` are resolved against that schema.
#' A column that has since been renamed or dropped is therefore still nameable as
#' of a snapshot that had it, and one added afterwards is refused for a snapshot
#' that did not. [icebergr_schema()] takes the same `snapshot_id` and reports what
#' those columns are.
#'
#' A read of the current state, or of a branch, has the table's current schema.
#' So a column added by `ALTER TABLE ... ADD COLUMN` in another engine is there
#' at once, `NA` in every row written before it.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#'
#' # Projection and predicate pushdown
#' scan <- icebergr_scan(tbl, filter = id > 1000 & amount > 900, select = c("id", "amount"))
#' scan
#' icebergr_collect(scan)
#'
#' # A local variable is usable in a filter: a bare name is read as a column
#' # only when the table has one of that name.
#' cutoff <- 1005
#' icebergr_collect(icebergr_scan(tbl, filter = id > cutoff, select = "id"))
#'
#' # The pronouns say which is meant when a local variable shares a column's
#' # name, and !! injects a value.
#' id <- 1005
#' icebergr_collect(icebergr_scan(tbl, filter = .data$id > .env$id, select = "id"))
#' icebergr_collect(icebergr_scan(tbl, filter = id > !!id, select = "id"))
#'
#' # Which file each row came from
#' icebergr_collect(icebergr_scan(tbl, select = c("id", "_file"), limit = 3))
#'
#' # Time travel, to the state before the second append
#' history <- icebergr_snapshots(tbl)
#' nrow(icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]])))
#' nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[1]])))
#' @export
icebergr_scan <- function(tbl,
                          filter = NULL,
                          select = NULL,
                          limit = NULL,
                          snapshot_id = NULL,
                          as_of = NULL,
                          ref = NULL,
                          batch_size = NULL,
                          case_sensitive = TRUE,
                          concurrency = NULL) {
  tbl <- live_table(tbl)
  check_count(limit, "limit")
  # batch_size crosses into Rust as a C int, so a larger one would arrive as NA
  # and fail there with "Must not be NA".
  check_count(batch_size, "batch_size", max = .Machine$integer.max)
  # Zero rows per batch is not a size, and the Rust side quietly read it as
  # "use the default", which is what NULL already says.
  if (!is.null(batch_size) && batch_size < 1) {
    abort("`batch_size` must be at least 1, or NULL for the default.")
  }
  check_bool(case_sensitive, "case_sensitive")
  check_count(concurrency, "concurrency", max = .Machine$integer.max)
  if (!is.null(concurrency) && concurrency < 1) {
    abort("`concurrency` must be at least 1, or NULL for the default.")
  }
  check_string(ref, "ref")

  if (!is.null(snapshot_id) && !is.null(as_of)) {
    abort(c(
      "`snapshot_id` and `as_of` cannot both be given.",
      i = "They are two ways of naming the same thing; pick one."
    ))
  }
  if (!is.null(snapshot_id) && !is.null(ref)) {
    abort(c(
      "`snapshot_id` and `ref` cannot both be given.",
      i = "A reference names a snapshot; pick one."
    ))
  }

  # A branch is a state that moves, so it is read with the table's current
  # schema, as the table itself is; a tag is a fixed snapshot, read with its own.
  branch <- NULL
  snapshot <- if (!is.null(ref)) {
    refs <- rs_table_refs(tbl$ptr)
    at <- match(ref, refs$name)
    if (is.na(at)) {
      abort(c(
        paste0("The table has no branch or tag named ", encodeString(ref, quote = "\""), "."),
        i = if (length(refs$name)) {
          paste0("References: ", paste(refs$name, collapse = ", "), ".")
        } else {
          "It has none yet: a table gets its `main` branch with its first snapshot."
        }
      ))
    }
    head <- refs$snapshot_id[[at]]
    if (is.null(as_of)) {
      if (refs$type_[[at]] == "branch") branch <- ref
      head
    } else {
      snapshot_as_of_on(tbl, head, as_of)
    }
  } else if (!is.null(as_of)) {
    snapshot_as_of(tbl, as_of)
  } else {
    as_snapshot_id(snapshot_id)
  }

  # Checked here rather than left to scan planning, for the same reason `select`
  # is: a scan is cheap to build and the mistake is in the call, so reporting it
  # at the call beats reporting it from inside a later collect().
  if (!is.null(snapshot) && is.null(as_of) && is.null(ref)) {
    # The raw ids, not icebergr_snapshots(): that builds the whole tibble, which
    # means converting every timestamp and running two regular expressions over
    # every snapshot summary to pull out row counts nothing here looks at. Same
    # ids, measured 43x cheaper on a 60-snapshot table, and the cost of the
    # discarded work grows with the history.
    known <- rs_table_snapshots(tbl$ptr)$snapshot_id
    if (!snapshot %in% known) {
      abort(c(
        paste0("Snapshot ", snapshot, " is not in this table's history."),
        i = if (length(known)) {
          paste0("Available: ", paste(known, collapse = ", "), ".")
        } else {
          "This table has no snapshots yet."
        }
      ))
    }
  }

  # A quosure, so the filter keeps the environment it was written in, and the
  # rlang operators (`!!`, `.data`, `.env`) work as they do in dplyr.
  filter <- rlang::enquo(filter)

  # The schema *of the state being read*. Iceberg keeps a schema per snapshot,
  # so a table that has been evolved has more than one, and both `select` and
  # `filter` bind on the Rust side against the one the read will have. Resolving
  # them here against the current schema whatever is read disagreed with the
  # scan itself: a since-dropped column was refused by name although the
  # snapshot has it, and a filter naming a since-renamed one fell through to
  # being evaluated as a local variable.
  #
  # Read only when something needs it, so an unfiltered whole-table scan still
  # crosses into Rust exactly once, at collect().
  historical <- if (is.null(branch)) snapshot
  schema <- if (!is.null(select) || !rlang::quo_is_null(filter)) {
    read_schema(tbl, historical)
  }
  available <- schema$name

  if (!is.null(select)) {
    if (!is.character(select) || anyNA(select) || !all(nzchar(select))) {
      abort("`select` must be a character vector of column names.")
    }
    # `select = character(0)` used to reach iceberg-rust, which treats an empty
    # projection as "no projection" and reads every column -- the opposite of
    # what asking for no columns says. Iceberg cannot express a zero-column
    # scan, so say so rather than quietly reading all of them.
    if (!length(select)) {
      abort(c(
        "`select` is empty, so no columns would be read.",
        i = "Use `select = NULL` to read all of them."
      ))
    }
    # Resolved one name at a time so that an exact match wins over a merely
    # case-insensitive one, and so that a name matching two columns is refused
    # rather than silently bound to whichever came first. See column_index().
    frame <- environment()
    hits <- vapply(
      select,
      function(nm) column_index(nm, available, case_sensitive, call = frame),
      integer(1),
      USE.NAMES = FALSE
    )
    # Metadata columns are not in the schema, so they pass by name alone; a
    # table column of the same name has already matched above and wins.
    meta <- is.na(hits) & select %in% metadata_columns
    if (anyNA(hits[!meta])) {
      missing <- select[is.na(hits) & !meta]
      # A dotted name whose first part *is* a column is someone reaching for a
      # nested field, which is a reasonable thing to try and a confusing thing to
      # be told is "not in the table". iceberg-rust refuses to project one
      # ("not a direct child of schema"), so name the actual limitation.
      nested <- missing[sub("[.].*$", "", missing) %in% available &
        grepl(".", missing, fixed = TRUE)]
      # A name the table has now, but did not have at the snapshot being read,
      # needs saying why: otherwise icebergr_schema() and this look as though
      # they disagree about the same table.
      newer <- if (!is.null(historical)) {
        current <- rs_table_schema(tbl$ptr, NULL)$name
        missing[if (case_sensitive) {
          missing %in% current
        } else {
          tolower(missing) %in% tolower(current)
        }]
      }
      abort(c(
        paste0(
          "Cannot select column(s) not in the table: ",
          paste(missing, collapse = ", "), "."
        ),
        i = paste0("Available columns: ", paste(available, collapse = ", "), "."),
        i = if (length(nested)) {
          paste0(
            "Iceberg cannot project a nested field on its own. Select ",
            paste0("\"", unique(sub("[.].*$", "", nested)), "\"", collapse = ", "),
            " and take the field from the data frame column it arrives as."
          )
        },
        i = if (length(newer)) {
          paste0(
            paste(newer, collapse = ", "), " is in the table's current schema, but not ",
            "in the one this snapshot was written with, which is what a read of the ",
            "past follows."
          )
        }
      ))
    }
    # Checked on the resolved indices rather than on `select` itself, so that
    # c("id", "ID") under case_sensitive = FALSE is caught too. Left to the
    # tibble constructor it surfaces as a `.name_repair` error naming a column
    # the caller never wrote.
    resolved <- ifelse(meta, select, available[hits])
    if (anyDuplicated(resolved)) {
      abort(c(
        paste0(
          "`select` names the same column more than once: ",
          paste(unique(resolved[duplicated(resolved)]), collapse = ", "), "."
        ),
        i = "A scan result cannot have two columns of the same name."
      ))
    }
    # Resolved to the table's own spelling. `iceberg-rust` looks a projected
    # column up case-sensitively whatever the scan's `case_sensitive` setting
    # says, so passing the caller's casing straight through would fail there
    # after being accepted here.
    select <- resolved
  }

  filter_tree <- NULL
  if (!rlang::quo_is_null(filter)) {
    filter_tree <- translate_filter(
      filter, available, rlang::quo_get_env(filter),
      case_sensitive = case_sensitive,
      booleans = schema$name[schema$field_type == "boolean"]
    )
  }

  new_scan(
    tbl = tbl,
    select = select,
    filter_tree = filter_tree,
    filter_expr = rlang::quo_squash(filter),
    snapshot_id = snapshot,
    ref = ref,
    branch = branch,
    limit = limit,
    batch_size = batch_size,
    case_sensitive = case_sensitive,
    concurrency = concurrency
  )
}

# The metadata columns a scan may select.
metadata_columns <- c("_file", "_pos", "_spec_id", "_partition")

#' A scan object; `filter_json` is derived, so a combined filter stays in step
#' @noRd
new_scan <- function(tbl, select, filter_tree, filter_expr, snapshot_id, ref, branch,
                     limit, batch_size, case_sensitive, concurrency) {
  structure(
    list(
      tbl = tbl,
      select = select,
      filter_tree = filter_tree,
      filter_json = if (!is.null(filter_tree)) filter_to_json(filter_tree),
      filter_expr = filter_expr,
      snapshot_id = snapshot_id,
      ref = ref,
      # Set only for a read of a branch as it is now: the reference is then what
      # is read, and `snapshot_id` is just where it points.
      branch = branch,
      limit = limit,
      batch_size = batch_size,
      case_sensitive = case_sensitive,
      concurrency = concurrency
    ),
    class = "icebergr_scan"
  )
}

#' Names and types of the schema a read resolves against
#'
#' The table's current schema, or that of the snapshot a historical read is of.
#' @noRd
read_schema <- function(tbl, snapshot_id = NULL) {
  raw <- rs_table_schema(tbl$ptr, snapshot_id)
  list(name = raw$name, field_type = raw$field_type)
}

#' The schema a scan's own read has
#' @noRd
scan_schema <- function(scan) {
  read_schema(scan$tbl, if (is.null(scan$branch)) scan$snapshot_id)
}

#' @noRd
check_scan <- function(x, call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_scan")) {
    abort("Expected a scan created by `icebergr_scan()`.", call = call)
  }
  # A scan carries the table handle it was built from, so it goes stale the same
  # way one does, and is revived the same way.
  x$tbl <- live_table(x$tbl, "tbl", call = call)
  x
}

#' Start a scan
#'
#' `for_r` converts the types R cannot hold (uuid, fixed) as batches arrive;
#' the stream handed to other Arrow consumers keeps Iceberg's own types.
#' @noRd
start_scan <- function(scan, for_r = TRUE) {
  rs_scan_start(
    tbl = scan$tbl$ptr,
    select = scan$select,
    filter_json = scan$filter_json,
    snapshot_id = scan$snapshot_id,
    branch = scan$branch,
    batch_size = if (is.null(scan$batch_size)) NULL else as.integer(scan$batch_size),
    case_sensitive = scan$case_sensitive,
    # Both prunings are what make pushdown worth having; they are on unless a
    # future argument turns them off for debugging.
    row_group_filtering = TRUE,
    row_selection = TRUE,
    concurrency = if (is.null(scan$concurrency)) NULL else as.integer(scan$concurrency),
    limit = if (is.null(scan$limit)) NULL else as.numeric(scan$limit),
    for_r = for_r
  )
}

#' The scan's Arrow stream
#' @noRd
scan_stream <- function(scan, for_r = TRUE) {
  holder <- new_stream()
  rs_reader_stream(start_scan(scan, for_r), holder$addr)
  holder$stream
}

#' What a scan collects to, without its rows
#' @noRd
scan_prototype <- function(scan) {
  holder <- new_stream()
  rs_scan_prototype(
    scan$tbl$ptr, scan$select, scan$snapshot_id, scan$branch, holder$addr
  )
  schema <- holder$stream$get_schema()
  decimal <- check_decimal(getOption("icebergr.decimal", "double"))
  ptype <- collect_ptype(schema, decimal = decimal)
  if (is.null(ptype)) nanoarrow::convert_array_stream(holder$stream) else ptype
}

#' Materialise a scan or a table
#'
#' @param x An `icebergr_scan` from [icebergr_scan()], or an `icebergr_table`
#'   (equivalent to scanning all of it).
#' @param ... Nothing else, so that a mistyped argument is an error.
#'   `as.data.frame()` ignores what it does not know, as [base::data.frame()]
#'   expects of it.
#' @param decimal How to return `decimal` columns: `"double"` (the default) or
#'   `"character"`, which is exact. A double holds about 15 significant digits,
#'   so a `decimal(38, 2)` amount past that comes back rounded as a double; the
#'   first time a session does that to a column, a message names it. Set the
#'   default for a session with `options(icebergr.decimal = "character")`.
#'
#' @return A tibble.
#'
#' @details
#' Data crosses from Rust into R over the Arrow C stream interface, so batches
#' are handed over by pointer rather than serialised. Iceberg types map to R as
#' `vignette("types", package = "icebergr")` describes; a `uuid` arrives as its
#' canonical string and a `fixed` or `binary` column as a `blob`.
#'
#' If the dplyr package is installed, `dplyr::collect()` also works on these
#' objects.
#'
#' Rows arrive in the order the files are read, which is not a promise: Iceberg
#' tables have no row order, and an append or a compaction can change it. Sort
#' the result where the order matters.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#'
#' # A scan, materialised
#' icebergr_collect(icebergr_scan(tbl, filter = id > 1000, select = c("id", "amount")))
#'
#' # A whole table, materialised
#' icebergr_collect(tbl)
#' @export
icebergr_collect <- function(x, ...) {
  UseMethod("icebergr_collect")
}

#' @rdname icebergr_collect
#' @export
icebergr_collect.icebergr_scan <- function(x, ..., decimal = getOption("icebergr.decimal", "double")) {
  rlang::check_dots_empty()
  x <- check_scan(x)
  decimal <- check_decimal(decimal)
  collect_scan(start_scan(x), decimal = decimal)
}

#' @rdname icebergr_collect
#' @export
icebergr_collect.icebergr_table <- function(x, ..., decimal = getOption("icebergr.decimal", "double")) {
  rlang::check_dots_empty()
  icebergr_collect(icebergr_scan(x), decimal = decimal)
}

#' @noRd
check_decimal <- function(decimal, call = rlang::caller_env()) {
  if (!is.character(decimal) || length(decimal) != 1L || !decimal %in% c("double", "character")) {
    abort("`decimal` must be \"double\" or \"character\".", call = call)
  }
  decimal
}

#' @rdname icebergr_collect
#' @param row.names Unused, for consistency with [base::as.data.frame()].
#' @param optional Unused, for consistency with [base::as.data.frame()].
#' @export
as.data.frame.icebergr_scan <- function(x, row.names = NULL, optional = FALSE, ...,
                                        decimal = getOption("icebergr.decimal", "double")) {
  as.data.frame(icebergr_collect(x, decimal = decimal))
}

#' @rdname icebergr_collect
#' @export
as.data.frame.icebergr_table <- function(x, row.names = NULL, optional = FALSE, ...,
                                         decimal = getOption("icebergr.decimal", "double")) {
  as.data.frame(icebergr_collect(x, decimal = decimal))
}

#' A scan as an Arrow array stream
#'
#' Hands a scan, or a whole table, to anything that reads an Arrow C stream:
#' the arrow package, DuckDB, polars, or nanoarrow itself. Batches flow straight
#' from Iceberg to the consumer without becoming an R data frame, so a table
#' larger than memory can be processed by a consumer that streams.
#'
#' @param x An `icebergr_scan` from [icebergr_scan()], or an `icebergr_table`.
#' @param ... Unused.
#' @param schema Unused; the stream's schema is the table's.
#'
#' @return A `nanoarrow_array_stream`.
#'
#' @details
#' The stream carries Iceberg's own Arrow types: a `uuid` column stays
#' `fixed_size_binary(16)`, which Arrow and DuckDB read natively and nanoarrow's
#' R conversion does not. [icebergr_collect()] converts it for R.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' stream <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl, filter = id > 1000))
#' stream$get_schema()
#'
#' \dontrun{
#' # Into arrow, or DuckDB, without a detour through a data frame
#' arrow::as_arrow_table(stream)
#' }
#' @name as_nanoarrow_array_stream.icebergr_scan
#' @exportS3Method nanoarrow::as_nanoarrow_array_stream
as_nanoarrow_array_stream.icebergr_scan <- function(x, ..., schema = NULL) {
  x <- check_scan(x)
  scan_stream(x, for_r = FALSE)
}

#' @rdname as_nanoarrow_array_stream.icebergr_scan
#' @exportS3Method nanoarrow::as_nanoarrow_array_stream
as_nanoarrow_array_stream.icebergr_table <- function(x, ..., schema = NULL) {
  as_nanoarrow_array_stream.icebergr_scan(icebergr_scan(x))
}

#' Process a scan one batch at a time
#'
#' Reads a scan batch by batch and calls `fun` on each, so that only a small part of it is
#' in memory at a time. This is how to aggregate, filter further or write out a table
#' larger than memory.
#'
#' @param x An `icebergr_scan` from [icebergr_scan()], or an `icebergr_table`.
#' @param fun A function called once per batch with the batch as its first
#'   argument, followed by `...`.
#' @param ... Further arguments to `fun`.
#' @param as What each batch is: `"tibble"` (the default), converted exactly as
#'   [icebergr_collect()] converts, or `"arrow"`, a `nanoarrow_array` with
#'   Iceberg's own Arrow types.
#' @param decimal As for [icebergr_collect()]; only used with `as = "tibble"`.
#'
#' @return A list of what `fun` returned, one element per batch, invisibly when
#'   every element is `NULL`.
#'
#' @details
#' Batch boundaries follow the data files and `batch_size`, so do not rely on
#' them for anything but memory: aggregate per batch and combine at the end.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 100)
#'
#' # Total amount per event, without materialising the table
#' parts <- icebergr_scan_batches(
#'   icebergr_scan(tbl, select = c("event", "amount"), batch_size = 50),
#'   function(batch) tapply(batch$amount, batch$event, sum)
#' )
#' length(parts)
#' @export
icebergr_scan_batches <- function(x, fun, ..., as = c("tibble", "arrow"),
                                  decimal = getOption("icebergr.decimal", "double")) {
  if (inherits(x, "icebergr_table")) {
    x <- icebergr_scan(x)
  }
  x <- check_scan(x)
  fun <- match.fun(fun)
  as <- rlang::arg_match(as)
  decimal <- check_decimal(decimal)

  stream <- scan_stream(x, for_r = as == "tibble")
  schema <- stream$get_schema()
  if (as == "tibble") {
    note_decimal_precision(schema, decimal)
    ptype <- collect_ptype(schema, decimal = decimal)
  }
  out <- list()
  repeat {
    array <- next_batch(stream)
    if (is.null(array)) break
    batch <- if (as == "tibble") convert_batch(array, ptype) else array
    # list() so that a NULL result still takes its place.
    out[length(out) + 1L] <- list(fun(batch, ...))
  }
  if (as == "tibble") warn_read_as_na()
  if (all(vapply(out, is.null, logical(1)))) invisible(out) else out
}

#' Inspect the file plan for a scan
#'
#' Reports which data files a scan would read, without reading them. This is how
#' pushdown is verified rather than assumed: a filtered scan should plan fewer
#' files, and fewer records, than an unfiltered one.
#'
#' @param scan An `icebergr_scan` from [icebergr_scan()].
#'
#' @return A tibble with one row per planned file task: `data_file_path`,
#'   `record_count`, `file_size_in_bytes`, `start`, `length`, `file_format`,
#'   `spec_id`, `partition` (the partition values as a path, `NA` when
#'   unpartitioned), `delete_file_count`, and `delete_files`, a list of tibbles
#'   of the delete files the task applies (`file_path`, `content`,
#'   `record_count`).
#'
#'   `record_count` is `NA` for a task covering part of a file, since a partial
#'   read has no meaningful record count from the manifest.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#'
#' # The example table has two data files, one per append.
#' all_files <- icebergr_scan_plan(icebergr_scan(tbl))
#' hot_files <- icebergr_scan_plan(icebergr_scan(tbl, filter = id > 1000))
#'
#' nrow(hot_files) < nrow(all_files)
#' sum(hot_files$record_count) < sum(all_files$record_count)
#' @export
icebergr_scan_plan <- function(scan) {
  scan <- check_scan(scan)
  raw <- rs_scan_plan(
    tbl = scan$tbl$ptr,
    select = scan$select,
    filter_json = scan$filter_json,
    snapshot_id = scan$snapshot_id,
    branch = scan$branch,
    case_sensitive = scan$case_sensitive
  )
  tasks <- as_result_tbl(raw$tasks)
  deletes <- tibble::as_tibble(raw$deletes)
  by_row <- split(
    deletes[setdiff(names(deletes), "row")],
    factor(deletes$row, levels = seq_len(nrow(tasks)))
  )
  tasks$delete_files <- unname(lapply(by_row, tibble::as_tibble))
  tasks
}

#' @export
print.icebergr_scan <- function(x, ...) {
  x <- check_scan(x)
  ident <- rs_table_identifier(x$tbl$ptr)
  cat("<icebergr_scan>\n")
  cat("  table:    ", paste(ident, collapse = "."), "\n", sep = "")
  cat("  select:   ",
    if (is.null(x$select)) "<all columns>" else paste(x$select, collapse = ", "),
    "\n",
    sep = ""
  )
  if (!is.null(x$filter_expr)) {
    cat("  filter:   ", deparse1(x$filter_expr), " (pushed down)\n", sep = "")
  }
  if (!is.null(x$ref)) {
    cat("  ref:      ", x$ref, "\n", sep = "")
  }
  if (!is.null(x$snapshot_id)) {
    cat("  snapshot: ", x$snapshot_id, "\n", sep = "")
  }
  if (!is.null(x$limit)) {
    cat("  limit:    ", x$limit, " (applied after the scan, not pushed down)\n", sep = "")
  }
  cat("  Use icebergr_collect() to read it.\n")
  invisible(x)
}
