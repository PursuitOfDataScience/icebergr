# Reads, with pushdown.

#' Scan an Iceberg table
#'
#' Describes a read without performing it. Pass the result to
#' [icebergr_collect()] or [as.data.frame()] to materialise it.
#'
#' @param tbl An `icebergr_table` from [icebergr_table()].
#' @param filter An unquoted R expression, pushed down to Iceberg. See
#'   *Pushdown* below for what can be expressed.
#' @param select Character vector of columns to read. `NULL` reads all of them. An element with
#'   a name gives its column that name in the result: `c("id", when = "recorded_at")`.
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
#' @param concurrency How many manifests and data files to read at the same time, or `NULL`
#'   for the default: a manifest for each CPU core, and eight files. More of them help where
#'   a request takes long and there are many small files. It affects speed, not results.
#'   How many threads decode what has been read is for `ICEBERGR_WORKER_THREADS` to say; see
#'   `vignette("catalog-configuration", package = "icebergr")`.
#' @param after Read only the rows that were appended after this snapshot, a character id as
#'   for `snapshot_id`. `NULL` reads all of them. See *Reading only what is new*.
#' @param unsupported What to do with a condition of `filter` that Iceberg cannot evaluate,
#'   such as `nchar(name) > 3`: `"error"`, or `"local"` to have R evaluate it on the rows that
#'   are read. See *Conditions that R evaluates*. `options(icebergr.unsupported = "local")`
#'   changes the default for a session.
#'
#' @return An `icebergr_scan` object. Materialise it with [icebergr_collect()],
#'   process it batch by batch with [icebergr_scan_batches()], hand it to DuckDB with
#'   [icebergr_to_duckdb()], or to anything else that reads an Arrow stream with
#'   `nanoarrow::as_nanoarrow_array_stream()`. dplyr's verbs work on a scan, and on a table;
#'   see [icebergr_dplyr].
#'
#'   A scan looks like a data frame that has not been read: `names()`, `ncol()` and `str()` say
#'   what columns it has, `nrow()` is `NA` where only reading can tell, and `scan$amount` reads
#'   one column.
#'
#' @section Pushdown:
#' `filter` and `select` are pushed down into scan planning, which is the whole
#' performance argument for Iceberg over reading raw Parquet: manifests carry
#' per-file statistics, so entire files and row groups are skipped before any
#' bytes are read. Inspect the effect with [icebergr_scan_plan()].
#'
#' `limit` is pushed down as well: no more files are opened than it takes to have so many
#' rows, and of each only the pages with its first rows are read. With a `filter`, files are
#' read until enough rows have matched. Whatever reads the scan gets that many rows, another
#' table's [icebergr_append()] and an Arrow stream included.
#'
#' Filters may use `==`, `!=`, `<`, `<=`, `>`, `>=`, `&`, `|`, `!`, `xor()`, `%in%`,
#' `between()`, `is.na()`, `is.nan()`, `is.finite()`, `is.infinite()`, `startsWith()`,
#' `grepl("^text", x)`, dplyr's `if_any()` and `if_all()`, and a boolean column on its own
#' (`filter = active` or `!active`). A field of a struct is a column to a filter, written as in
#' R: `place$lat > 45`. A set may have any number of values.
#'
#' A bare name is read as a column when the table has a column of that name, and otherwise
#' evaluated in the calling environment, so `filter = year == target` works with a local
#' `target`. That holds wherever the name appears: Iceberg compares a column with a value, so a
#' filter with a column on both sides, such as `a > b`, is an error and does not read `b` from
#' the calling environment. So is anything else that has no translation, unless `unsupported`
#' leaves it to R.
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
#' `NA` in R; `x %in% c(1, NA)` finds them. A value that the column's type cannot
#' hold is compared as R does it: `id < 2.5` and `id < Inf` work on an `int`
#' column, and `id == 2.5` matches nothing. The exception is an ordering
#' comparison between strings, which follows Iceberg's byte order; that agrees
#' with R only in the C locale.
#'
#' @section Conditions that R evaluates:
#' With `unsupported = "local"`, R evaluates what Iceberg cannot. The sides of a `&` are looked
#' at one by one, so `day == today & nchar(name) > 3` still skips the files of all other days,
#' and R sees only the rows of today. A message of class `icebergr_filter_in_r` says which
#' conditions are left to R, and the plan of [icebergr_scan_plan()] has them in its attribute
#' `filter`.
#'
#' R is given one batch of rows after another, so a condition may not depend on other rows:
#' `x > mean(x)` and `!duplicated(id)` are errors. It sees the columns as [icebergr_collect()]
#' returns them, with decimals as doubles, and keeps the rows for which it is `TRUE`. `limit`
#' counts the rows that are left. A mistake is an error either way, such as a column that the
#' table does not have, or a comparison with `NA`.
#'
#' An Arrow stream of such a scan is held in memory, since whoever reads it may do so where R
#' cannot run.
#'
#' @section Reading only what is new:
#' `after` is for a program that follows a table as it grows. It keeps the id of the snapshot
#' that it has read, `summary(tbl)$snapshot_id`, and gives it as `after` the next time. Only
#' the files that were added since are read.
#'
#' Everything that adds rows and takes none away counts as an append, [icebergr_add_files()]
#' and an upsert of new keys included. A compaction in between changes no rows and is passed
#' over. If rows were deleted or replaced in between, the new rows are not all that has
#' changed. That is an error of class `icebergr_not_incremental`, which names the snapshot that
#' did it, and so is an `after` that did not lead to the state that is read, because of a
#' rollback for example. Then read the whole table once, and go on from there.
#'
#' `snapshot_id`, `as_of` and `ref` say up to which state to read. The columns are those of
#' that state. `after` itself may have been expired, but not the snapshot that came after it, so
#' let [icebergr_expire_snapshots()] keep more than the time between two reads.
#'
#' @section Metadata columns:
#' `select` may also name Iceberg's metadata columns, which are not part of the
#' table's schema: `_file` (the data file each row came from), `_pos` (its
#' position in that file), `_spec_id` (the partition spec it was written
#' under) and `_partition` (its partition values, as a struct). In a table of format version 3
#' there are also `_row_id`, a number that a row keeps for as long as it is in the table, and
#' `_last_updated_sequence_number`, the `sequence_number` in [icebergr_snapshots()] of the commit
#' that last changed it. Before version 3 these two are `NA`. Metadata columns are
#' matched exactly, whatever `case_sensitive` says, and a table column of the
#' same name wins. dplyr's `select()`, `pull()`, `count()` and `distinct()` take them by their
#' names as well.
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
#' # What Iceberg cannot evaluate, left to R
#' icebergr_collect(icebergr_scan(tbl,
#'   filter = id > 1000 & nchar(event) > 6, select = c("id", "event"), unsupported = "local"
#' ))
#'
#' # Time travel, to the state before the second append
#' history <- icebergr_snapshots(tbl)
#' nrow(icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]])))
#' nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[1]])))
#'
#' # Only what has come since, or everything if more than that has changed
#' seen <- history$snapshot_id[[1]]
#' new <- tryCatch(
#'   icebergr_scan(tbl, after = seen),
#'   icebergr_not_incremental = function(e) icebergr_scan(tbl)
#' )
#' nrow(icebergr_collect(new))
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
                          concurrency = NULL,
                          after = NULL,
                          unsupported = getOption("icebergr.unsupported", "error")) {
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
  if (!identical(unsupported, "error") && !identical(unsupported, "local")) {
    abort("`unsupported` must be \"error\" or \"local\".")
  }

  at <- snapshot_named(tbl, snapshot_id, as_of, ref)
  snapshot <- at$snapshot
  branch <- at$branch
  after <- as_snapshot_id(after, arg = "after")
  if (!is.null(after)) {
    # A mistake in it is best reported here, though each read asks again.
    rs_appended_after(ptr_of(tbl), snapshot, branch, after)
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
    filter_schema(tbl, snapshot, branch)
  }
  available <- schema$name

  names <- NULL
  if (!is.null(select)) {
    if (!is.character(select) || anyNA(select) || !all(nzchar(select))) {
      abort("`select` must be a character vector of column names.")
    }
    select <- text_for_rust(select)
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
        current <- rs_table_schema(ptr_of(tbl), NULL)$name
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
    if (!is.null(names(select))) {
      names <- ifelse(nzchar(names(select)), names(select), resolved)
      check_new_names(names)
    }
    # Resolved to the table's own spelling. `iceberg-rust` looks a projected
    # column up case-sensitively whatever the scan's `case_sensitive` setting
    # says, so passing the caller's casing straight through would fail there
    # after being accepted here.
    select <- resolved
  }

  scan <- list(
    tbl = tbl,
    select = select,
    # What the columns of `select` are called in the result, unless as in the table.
    names = if (!identical(names, select)) names,
    filter_tree = NULL,
    # Derived, and set with it, so that a combined filter stays in step.
    filter_json = NULL,
    filter_expr = NULL,
    # What R evaluates of the filter; see conditions.R.
    conditions = list(),
    unsupported = unsupported,
    snapshot_id = snapshot,
    ref = ref,
    # Set only for a read of a branch as it is now: the reference is then what
    # is read, and `snapshot_id` is just where it points.
    branch = branch,
    after = after,
    limit = limit,
    batch_size = batch_size,
    case_sensitive = case_sensitive,
    concurrency = concurrency
  )
  if (!rlang::quo_is_null(filter)) scan <- add_filter(scan, filter, schema)
  new_scan(scan)
}

#' A scan for the user, from the list of what it was told
#' @noRd
new_scan <- function(scan) structure(scan, class = "icebergr_scan")

#' A table or a scan as that list
#' @noRd
as_lazy_scan <- function(x, call = rlang::caller_env()) {
  check_scan(if (inherits(x, "icebergr_table")) icebergr_scan(x) else x, call = call)
}

#' The columns that a scan returns: `real` is what the table calls each, and `name` what the
#' scan does
#' @noRd
scan_columns <- function(scan) {
  real <- if (is.null(scan$select)) scan_schema(scan)$name else scan$select
  list(real = real, name = if (is.null(scan$names)) real else scan$names)
}

#' @noRd
scan_vars <- function(scan) scan_columns(scan)$name

#' A scan with only these of its columns, by their position, and with these names for them
#' @noRd
choose_columns <- function(scan, which, names = NULL, call = rlang::caller_env()) {
  columns <- scan_columns(scan)
  if (is.null(names)) names <- columns$name[which]
  if (anyDuplicated(which)) {
    twice <- columns$name[[which[[anyDuplicated(which)]]]]
    abort(
      c(
        paste0("A scan returns each column once, and ", encodeString(twice, quote = "`"), " was chosen twice."),
        i = "Copy it after collect()."
      ),
      call = call
    )
  }
  real <- columns$real[which]
  scan$select <- real
  scan$names <- if (!identical(names, real)) names
  scan
}

#' A scan of no more than `n` of its rows
#' @noRd
at_most <- function(scan, n) {
  scan$limit <- if (is.null(scan$limit)) n else min(scan$limit, n)
  scan
}

#' @noRd
check_new_names <- function(names, call = rlang::caller_env()) {
  if (anyNA(names)) {
    abort("A column cannot be called `NA`.", call = call)
  }
  if (anyDuplicated(names)) {
    abort(
      paste0(
        "Two columns would be called ", encodeString(names[[anyDuplicated(names)]], quote = "`"),
        ", and a scan result cannot have two of the same name."
      ),
      call = call
    )
  }
}

#' A scan that keeps only the rows for which `filter`, a quosure, is TRUE as well
#' @noRd
add_filter <- function(scan, filter, schema, call = rlang::caller_env()) {
  of <- filter_columns(
    schema,
    case_sensitive = scan$case_sensitive,
    otherwise = paste(
      "To let R evaluate what Iceberg cannot, use `unsupported = \"local\"` in icebergr_scan(),",
      "or set options(icebergr.unsupported = \"local\")."
    ),
    call = call
  )
  parts <- split_filter(filter, of, scan$unsupported)
  tree <- function(a, b) list(op = "and", args = list(a, b))
  scan$filter_tree <- Reduce(tree, c(present(scan$filter_tree), present(parts$tree)))
  if (!is.null(scan$filter_tree)) {
    scan$filter_json <- filter_to_json(scan$filter_tree)
  }
  scan$filter_expr <- Reduce(function(a, b) call("&", a, b), c(present(scan$filter_expr), present(parts$pushed)))
  scan$conditions <- c(scan$conditions, parts$conditions)
  scan
}

#' `x` in a list, which has nothing in it for NULL
#' @noRd
present <- function(x) if (!is.null(x)) list(x)

#' Each condition of a scan's filter, as text, and who evaluates it
#' @noRd
filter_parts <- function(scan) {
  pushed <- if (!is.null(scan$filter_expr)) deparse1(scan$filter_expr)
  in_r <- vapply(scan$conditions, function(condition) deparse1(rlang::quo_squash(condition$quo)), "")
  tibble::tibble(
    condition = c(pushed, in_r),
    evaluated_by = rep(c("Iceberg", "R"), c(length(pushed), length(in_r)))
  )
}

# The metadata columns a scan may select.
metadata_columns <- c(
  "_file", "_pos", "_spec_id", "_partition", "_row_id", "_last_updated_sequence_number"
)

#' Names and types of the schema a read resolves against
#'
#' The table's current schema, or that of the snapshot a historical read is of. `inside` is
#' about the fields of its struct columns, at any depth: `parent`, the path to the struct, and
#' each field's own `name` and `field_type`.
#' @noRd
read_schema <- function(tbl, snapshot_id = NULL) {
  rs_table_schema(ptr_of(tbl), snapshot_id)[c("name", "field_type", "inside")]
}

#' The same, for `filter_columns()`: with the columns as they are in R, but without rows, for a
#' filter that chooses among them
#' @noRd
filter_schema <- function(tbl, snapshot_id = NULL, branch = NULL, select = NULL, names = NULL) {
  schema <- read_schema(tbl, if (is.null(branch)) snapshot_id)
  schema$prototype <- function() {
    scan_prototype(
      list(tbl = tbl, select = select, names = names, snapshot_id = snapshot_id, branch = branch)
    )
  }
  schema
}

#' The schema a scan's own read has
#' @noRd
scan_schema <- function(scan) {
  read_schema(scan$tbl, if (is.null(scan$branch)) scan$snapshot_id)
}

#' The list of what a scan was told
#'
#' Without the class, since `$` on a scan is for the columns that it returns.
#' @noRd
check_scan <- function(x, call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_scan")) {
    abort("Expected a scan created by `icebergr_scan()`.", call = call)
  }
  x <- unclass(x)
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
    tbl = ptr_of(scan$tbl),
    select = scan$select,
    names = scan$names,
    filter_json = scan$filter_json,
    snapshot_id = scan$snapshot_id,
    branch = scan$branch,
    after = scan$after,
    batch_size = if (is.null(scan$batch_size)) NULL else as.integer(scan$batch_size),
    case_sensitive = scan$case_sensitive,
    # Both prunings are what make pushdown worth having; they are on unless a
    # future argument turns them off for debugging.
    row_group_filtering = TRUE,
    row_selection = TRUE,
    concurrency = if (is.null(scan$concurrency)) NULL else as.integer(scan$concurrency),
    limit = if (is.null(scan$limit)) NULL else as.numeric(scan$limit),
    for_r = for_r,
    conditions = conditions_in_r(scan)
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
    ptr_of(scan$tbl), scan$select, scan$names, scan$snapshot_id, scan$branch, holder$addr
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
#' Rows come back in the order in which they were appended, and the same snapshot returns
#' them in the same order each time. Iceberg promises no order, though, and a compaction or
#' an update moves rows, so sort the result where the order matters.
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
  with_progress(collect_scan(start_scan(x), decimal = decimal))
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
#' the arrow package, polars, or nanoarrow itself. Batches flow straight
#' from Iceberg to the consumer without becoming an R data frame, so a table
#' larger than memory can be processed by a consumer that streams. For DuckDB,
#' [icebergr_to_duckdb()] needs no other package.
#'
#' @param x An `icebergr_scan` from [icebergr_scan()], or an `icebergr_table`.
#' @param ... Unused.
#' @param schema Unused; the stream's schema is the table's.
#'
#' @return A `nanoarrow_array_stream`.
#'
#' @details
#' The stream carries Iceberg's own Arrow types: a `uuid` column stays
#' `fixed_size_binary(16)`, which Arrow reads natively and nanoarrow's
#' R conversion does not. [icebergr_collect()] converts it for R.
#'
#' If R evaluates a part of the scan's filter (see `unsupported` in [icebergr_scan()]), all of
#' the rows are read before this returns, and are held in memory.
#'
#' To look at one batch after the other in R itself, use [icebergr_scan_batches()] with `as =
#' "arrow"`. R does not know how large a batch is, and a loop over `stream$get_next()` would
#' keep many that it has no more use for.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 10)
#' stream <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl, filter = id > 1000))
#' stream$get_schema()
#'
#' \dontrun{
#' # Into arrow, without a detour through a data frame
#' arrow::as_arrow_table(stream)
#' }
#' @name as_nanoarrow_array_stream.icebergr_scan
#' @exportS3Method nanoarrow::as_nanoarrow_array_stream
as_nanoarrow_array_stream.icebergr_scan <- function(x, ..., schema = NULL) {
  x <- check_scan(x)
  stream <- scan_stream(x, for_r = FALSE)
  # Whoever reads it may do so on a thread where R cannot run.
  if (length(x$conditions)) with_progress(read_ahead(stream)) else stream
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
#' The next batches are read while `fun` is busy, up to 128 MB of them. In all a scan takes a
#' few hundred megabytes, however large the table is.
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
  x <- as_lazy_scan(x)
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
  # Without progress: what `fun` prints would end up on the same line.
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
#' Reports which data files a scan would read, without reading them, in the order in which it
#' would. This is how pushdown is verified rather than assumed: a filtered scan should plan
#' fewer files, and fewer records, than an unfiltered one.
#'
#' With a `filter` and a `limit` these are the files that have to be read if too few rows
#' match.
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
#'   The attribute `filter` is a tibble of the filter's conditions, `condition`, and of who
#'   evaluates each, `evaluated_by`: `"Iceberg"`, and `"R"` with `unsupported = "local"` in
#'   [icebergr_scan()].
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
    tbl = ptr_of(scan$tbl),
    select = scan$select,
    filter_json = scan$filter_json,
    snapshot_id = scan$snapshot_id,
    branch = scan$branch,
    after = scan$after,
    case_sensitive = scan$case_sensitive,
    # How many rows R leaves of a file nobody knows.
    limit = if (is.null(scan$limit) || length(scan$conditions)) NULL else as.numeric(scan$limit)
  )
  tasks <- as_result_tbl(raw$tasks)
  deletes <- tibble::as_tibble(raw$deletes)
  by_row <- split(
    deletes[setdiff(names(deletes), "row")],
    factor(deletes$row, levels = seq_len(nrow(tasks)))
  )
  tasks$delete_files <- unname(lapply(by_row, tibble::as_tibble))
  attr(tasks, "filter") <- filter_parts(scan)
  tasks
}

#' @export
print.icebergr_scan <- function(x, ...) {
  x <- check_scan(x)
  ident <- rs_table_identifier(ptr_of(x$tbl))
  cat("<icebergr_scan>\n")
  cat("  table:    ", paste(ident, collapse = "."), "\n", sep = "")
  columns <- if (is.null(x$select)) {
    "<all columns>"
  } else if (is.null(x$names)) {
    x$select
  } else {
    ifelse(x$names == x$select, x$select, paste(x$names, "=", x$select))
  }
  cat("  select:   ", paste(columns, collapse = ", "), "\n", sep = "")
  filters <- filter_parts(x)
  for (i in seq_len(nrow(filters))) {
    how <- if (filters$evaluated_by[[i]] == "R") " (evaluated in R)" else " (pushed down)"
    cat(if (i == 1L) "  filter:   " else "            ", filters$condition[[i]], how, "\n", sep = "")
  }
  if (!is.null(x$ref)) {
    cat("  ref:      ", x$ref, "\n", sep = "")
  }
  if (!is.null(x$snapshot_id)) {
    cat("  snapshot: ", x$snapshot_id, "\n", sep = "")
  }
  if (!is.null(x$after)) {
    cat("  after:    ", x$after, " (what was appended since)\n", sep = "")
  }
  if (!is.null(x$limit)) {
    how <- if (nrow(filters)) "reads on until so many rows match" else "pushed down"
    cat("  limit:    ", x$limit, " (", how, ")\n", sep = "")
  }
  cat("  Use icebergr_collect() to read it.\n")
  invisible(x)
}
