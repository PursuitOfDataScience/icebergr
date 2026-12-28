# Saying which rows were used, so that somebody else can read them again and see that they are
# the same.

#' Cite the rows that were read
#'
#' The data in a table change. A citation of them has to say which version was used and what was
#' read of it, and has to let others see that they have the same rows (Rauber and others,
#' 2021). `icebergr_cite()` writes such a citation, and `icebergr_verify()` checks one.
#'
#' @param x An `icebergr_scan` from [icebergr_scan()], or an `icebergr_table` for all of its
#'   rows. `icebergr_verify()` reads what the citation says from a table, and compares what a
#'   scan returns as it is.
#' @param tag A name for the snapshot, such as `"smith-2027"`. The table gets a tag of that
#'   name, which keeps the snapshot from being expired. A tag that is there already and names
#'   the same snapshot will do, so a script can be run again. `NULL` leaves the table as it is.
#' @param ... Fields for the citation, as [utils::bibentry()] takes them: `author`, `title`,
#'   `publisher`, `doi`, `key` and others.
#' @param citation What `icebergr_cite()` returned, or the same read from a BibTeX file.
#'
#' @return `icebergr_cite()` returns a [utils::bibentry()], which prints as a reference and which
#'   `toBibtex()` writes for a bibliography. Beside the usual fields it has
#'
#'   * `table`, `snapshot` and `tag`: what was read,
#'   * `rows` and `checksum`: how many rows there were, and what they come to,
#'   * `code`: an R expression that reads them again.
#'
#'   `icebergr_verify()` returns `TRUE`. Other rows than those that were cited are an error of class
#'   `icebergr_not_as_cited`.
#'
#' @section What can be cited:
#' Any columns of any snapshot, and any filter that Iceberg evaluates. The citation has the
#' filter's values and not the names of your variables. A scan with a `limit` cannot be cited,
#' since a table does not say which of its rows come first, and nor can one with `after` or with
#' conditions that R evaluates.
#'
#' `code` names the catalog by its type, its address and its warehouse. What else it takes to
#' connect, such as a credential, is not in the citation. A `memory` catalog forgets its tables
#' when the session ends, so cite those of one that keeps them.
#'
#' An expired snapshot is gone, and what was cited of it with it. That is what `tag` is for.
#' It is a change of the table, so open the table again before you change it further. The tag stays
#' until [icebergr_drop_ref()] removes it.
#'
#' `icebergr_verify()` runs nothing that a citation says: it takes the columns, the values and
#' the snapshot from `code`, and refuses anything else in it.
#'
#' @section The checksum:
#' Two reads have the same checksum if they returned the same rows, in any order. It can be
#' worked out without icebergr. Each row is written as bytes, one column after another:
#'
#' * a value as Iceberg's specification writes single values ("Binary single-value
#'   serialization"), after the number of its bytes; every NaN is written as the usual one,
#' * a missing value as the number -1,
#' * a struct as the number of its fields and then these, a list as the number of its elements
#'   and then these, and a map as the number of its entries and then the key and the value of
#'   each.
#'
#' These numbers take four bytes each, the lowest first. The first 16 bytes of the SHA-256 of a
#' row are a number too, with the highest byte first. The checksum is the sum of these numbers
#' over all rows, modulo 2^128, as 32 hexadecimal digits behind `icebergr-1:`. It finds what
#' has changed by accident, and is no signature.
#'
#' @references
#' Rauber A, Gößwein B, Zwölf CM and others (2021). Precisely and Persistently Identifying and
#' Citing Arbitrary Subsets of Dynamic Data. *Harvard Data Science Review*, 3(4).
#' \doi{10.1162/99608f92.be565013}
#'
#' @seealso [icebergr_create_tag()] for tags, and [icebergr_expire_snapshots()] for what they
#'   protect from.
#'
#' @examples
#' tbl <- icebergr_example_table(rows = 100)
#' large <- icebergr_scan(tbl, filter = amount > 900, select = c("id", "amount"))
#'
#' cited <- icebergr_cite(large,
#'   tag = "smith-2027",
#'   author = person("Ann", "Smith"), title = "Events with a large amount"
#' )
#' cited
#' cat(cited$code)
#'
#' # The table changes, and what was cited of it stays.
#' tbl <- icebergr_append(icebergr_reload(tbl), icebergr_collect(tbl))
#' icebergr_verify(cited, tbl)
#'
#' # The same rows from elsewhere, such as a copy of the table
#' tryCatch(
#'   icebergr_verify(cited, icebergr_scan(tbl, filter = amount > 900, select = c("id", "amount"))),
#'   icebergr_not_as_cited = function(e) conditionMessage(e)
#' )
#' @export
icebergr_cite <- function(x, tag = NULL, ...) {
  scan <- as_lazy_scan(x)
  fields <- citation_fields(...)
  if (!is.null(tag)) check_ref_name(tag, "tag")
  scan <- fixed_scan(scan)
  code <- read_code(scan)
  # First, so that the snapshot is still there when it has been read.
  if (!is.null(tag)) keep_snapshot(scan$tbl, tag, scan$snapshot_id)
  if (is.null(tag)) tag <- tag_of(scan)

  found <- rows_checksum(scan)
  catalog <- own(scan$tbl, "catalog")
  table <- name_label(own(scan$tbl, "ident"))
  snapshots <- rs_table_snapshots(ptr_of(scan$tbl))
  at <- snapshots$timestamp_ms[[match(scan$snapshot_id, snapshots$snapshot_id)]] / 1000
  at <- as.POSIXct(at, origin = "1970-01-01", tz = "UTC")
  usual <- list(
    bibtype = "Misc",
    key = gsub("[^A-Za-z0-9.:_-]+", "-", if (is.null(tag)) paste0(table, "-", scan$snapshot_id) else tag),
    title = latex_text(table),
    year = format(at, "%Y"),
    howpublished = "Apache Iceberg table",
    url = catalog$uri
  )
  what <- list(
    note = paste(c(fields$note, paste0(
      "Snapshot ", scan$snapshot_id, " of ", format_utc(at), ", ", counted(found$rows, "row"),
      ", checksum ", found$checksum
    )), collapse = ". "),
    # Not `urldate`: R would print that as the `url`, if there is none.
    accessed = format(Sys.Date()),
    table = table,
    snapshot = scan$snapshot_id,
    tag = tag,
    rows = format(found$rows, scientific = FALSE),
    checksum = found$checksum,
    code = code
  )
  fields <- c(fields[setdiff(names(fields), names(what))], usual[setdiff(names(usual), names(fields))], what)
  entry <- do.call(utils::bibentry, present_in(fields))
  class(entry) <- c("icebergr_citation", class(entry))
  entry
}

#' @rdname icebergr_cite
#' @export
icebergr_verify <- function(citation, x) {
  cited <- cited_facts(citation)
  scan <- if (inherits(x, "icebergr_scan")) check_scan(x) else check_scan(cited_scan(cited, live_table(x, "x")))
  found <- rows_checksum(scan)
  if (found$rows == cited$rows && identical(found$checksum, cited$checksum)) {
    return(TRUE)
  }
  abort(
    c(
      "These are not the rows that were cited.",
      x = if (found$rows != cited$rows) {
        paste0("There were ", counted(cited$rows, "row"), ", and here there are ", counted(found$rows), ".")
      } else {
        paste0("There are as many, ", counted(found$rows, "row"), ", but not all of them are the same.")
      },
      i = paste0("The checksum that was cited is ", cited$checksum, ", and here it is ", found$checksum, ".")
    ),
    class = "icebergr_not_as_cited"
  )
}

#' R leaves these as they are in LaTeX
#' @export
#' @noRd
format.icebergr_citation <- function(x, style = "text", ...) {
  class(x) <- setdiff(class(x), "icebergr_citation")
  for_reading <- style %in% c("text", "html", "textVersion")
  if (for_reading && getRversion() < "4.4.0") {
    # They show my\_events as "my_ events", and my{\_}events as it should be.
    kept <- attributes(x)
    x <- lapply(unclass(x), function(entry) {
      text <- vapply(entry, is.character, NA)
      entry[text] <- lapply(entry[text], gsub, pattern = "(\\\\[_&%$#])", replacement = "{\\1}")
      entry
    })
    attributes(x) <- kept
  }
  out <- format(x, style = style, ...)
  if (for_reading) {
    for (special in c("_", "#", "$", "%", "&")) out <- gsub(paste0("\\", special), special, out, fixed = TRUE)
  }
  out
}

#' How many rows a scan returns, and their checksum
#' @noRd
rows_checksum <- function(scan) {
  with_progress(rs_reader_checksum(start_scan(scan, for_r = FALSE)))
}

#' What the user says of the data, for `bibentry()`
#' @noRd
citation_fields <- function(..., call = rlang::caller_env()) {
  fields <- list(...)
  named <- rlang::names2(fields)
  if (!all(nzchar(named)) || anyDuplicated(named)) {
    abort("What `...` has for the citation needs names of its own, such as `author` or `title`.", call = call)
  }
  ours <- intersect(named, c("table", "snapshot", "rows", "checksum", "code", "accessed"))
  if (length(ours)) {
    abort(paste0("`", ours[[1L]], "` is for icebergr_cite() itself to say."), call = call)
  }
  fields
}

#' `x` without what is NULL
#' @noRd
present_in <- function(x) x[!vapply(x, is.null, NA)]

#' @noRd
latex_text <- function(x) {
  x <- gsub("\\", "\001", x, fixed = TRUE)
  x <- gsub("([_&%$#{}])", "\\\\\\1", x)
  x <- gsub("([~^])", "\\\\\\1{}", x)
  gsub("\001", "\\textbackslash{}", x, fixed = TRUE)
}

# ---- the state that is cited --------------------------------------------------

#' A scan that reads the same rows for good: of a snapshot by its id
#' @noRd
fixed_scan <- function(scan, call = rlang::caller_env()) {
  refuse <- function(what, why) {
    abort(c(paste0("A scan with ", what, " cannot be cited."), i = why), call = call)
  }
  if (!is.null(scan$limit)) {
    refuse("a `limit`", "A table does not say which of its rows come first. Use a `filter` instead.")
  }
  if (!is.null(scan$after)) {
    refuse("`after`", "What has been appended since is no version of the table. Use a `filter` instead.")
  }
  if (length(scan$conditions)) {
    refuse(
      "conditions that R evaluates",
      "Only you have what they are made of. Cite the scan without them, and apply them to its rows."
    )
  }
  ptr <- ptr_of(scan$tbl)
  id <- if (is.null(scan$snapshot_id)) rs_table_current_snapshot(ptr) else scan$snapshot_id
  if (is.null(id)) {
    abort(
      c(
        "The table has no snapshot yet that could be cited.",
        i = "It gets its first one when something is written to it."
      ),
      call = call
    )
  }
  # The state that the table is in now is read with the columns that it has now.
  if (is.null(scan$snapshot_id) || !is.null(scan$branch)) check_columns_of(scan, id, call)
  scan$branch <- NULL
  scan$snapshot_id <- id
  scan
}

#' Refuse a scan whose columns are not yet those of the snapshot that it reads
#' @noRd
check_columns_of <- function(scan, id, call) {
  now <- rs_table_schema(ptr_of(scan$tbl), NULL)
  then <- rs_table_schema(ptr_of(scan$tbl), id)
  filtered <- vapply(filter_paths(scan$filter_tree), function(path) column_path(path, now)[[1L]], "")
  used <- unique(c(setdiff(scan_columns(scan)$real, metadata_columns), filtered))
  of <- function(schema) {
    at <- match(used, schema$name)
    paste(schema$field_id[at], schema$field_type[at])
  }
  changed <- used[of(now) != of(then)]
  if (length(changed)) {
    abort(
      c(
        paste0(
          "The table's columns were changed after its last snapshot: ",
          paste(encodeString(changed, quote = "`"), collapse = ", "), "."
        ),
        i = paste0(
          "A citation is of a snapshot, with the columns that this has: ",
          "icebergr_scan(tbl, snapshot_id = \"", id, "\")."
        )
      ),
      call = call
    )
  }
}

#' The tag by which a scan was told what to read
#' @noRd
tag_of <- function(scan) {
  refs <- rs_table_refs(ptr_of(scan$tbl))
  at <- match(scan$ref, refs$name)
  if (length(at) && refs$type_[[at]] == "tag") scan$ref
}

#' Name a snapshot with a tag for good, if the table does not have that already
#' @noRd
keep_snapshot <- function(tbl, tag, id, call = rlang::caller_env()) {
  tbl <- icebergr_reload(tbl)
  refs <- rs_table_refs(ptr_of(tbl))
  at <- match(tag, refs$name)
  if (is.na(at)) {
    set_ref(tbl, tag, "tag", id, NULL, NULL, keep_for = as.difftime(Inf, units = "days"), call = call)
  } else if (refs$type_[[at]] != "tag" || refs$snapshot_id[[at]] != id) {
    abort(
      c(
        paste0(
          "The table already has a ", refs$type_[[at]], " ", encodeString(tag, quote = "\""),
          ", which names another snapshot."
        ),
        x = paste0("It is at ", refs$snapshot_id[[at]], ", and what is cited is ", id, ".")[refs$snapshot_id[[at]] != id],
        i = "Choose another `tag`."
      ),
      class = "icebergr_already_exists",
      call = call
    )
  }
  invisible(NULL)
}

# ---- a scan as R code ---------------------------------------------------------

#' The expression that reads what a scan does
#' @noRd
read_code <- function(scan) {
  catalog <- own(scan$tbl, "catalog")
  ident <- own(scan$tbl, "ident")
  given <- function(name, value) if (!is.null(value)) paste0(name, " = ", string_code(value))
  connect <- c(
    string_code(catalog$type),
    given("uri", catalog$uri),
    given("warehouse", catalog$warehouse)
  )
  levels <- if (any(grepl(".", ident, fixed = TRUE))) ident else name_label(ident)
  what <- c(
    if (!is.null(scan$filter_tree)) paste0("filter = ", exact_filter(scan)),
    if (!is.null(scan$select)) {
      renamed <- if (!is.null(scan$names)) ifelse(scan$names == scan$select, "", scan$names)
      paste0("select = ", several(string_code(scan$select), renamed))
    },
    given("snapshot_id", scan$snapshot_id)
  )
  paste0(
    "icebergr_catalog(", paste(connect, collapse = ", "), ") |>\n",
    "  icebergr_table(", several(string_code(levels)), ") |>\n",
    "  icebergr_scan(\n    ", paste(what, collapse = ",\n    "), "\n  ) |>\n",
    "  icebergr_collect()"
  )
}

#' `c(...)`, or the one value there is
#' @noRd
several <- function(code, names = NULL) {
  named <- nzchar(names)
  if (any(named)) {
    plain <- vapply(names, is_plain_name, NA)
    code[named] <- paste(ifelse(plain, names, string_code(names))[named], "=", code[named])
  }
  if (length(code) == 1L && !any(named)) code else paste0("c(", paste(code, collapse = ", "), ")")
}

#' A scan's filter as code, which has been read back
#' @noRd
exact_filter <- function(scan) {
  schema <- scan_schema(scan)
  code <- filter_code(scan$filter_tree, schema)
  back <- translate_filter(rlang::parse_expr(code), filter_columns(schema), value_env())
  if (!identical(filter_to_json(back), scan$filter_json)) {
    abort(paste0("Internal error: the filter cannot be written as code, and became ", code, "."))
  }
  code
}

#' The paths of the columns that a filter asks about
#' @noRd
filter_paths <- function(node) {
  unique(c(node$col, unlist(lapply(c(node$args, present(node$arg)), filter_paths), use.names = FALSE)))
}

#' What a translated filter says, as R code
#' @noRd
filter_code <- function(node, schema) {
  inside <- function(arg, within) {
    code <- filter_code(arg, schema)
    if (arg$op %in% within) paste0("(", code, ")") else code
  }
  column <- if (!is.null(node$col)) column_code(node$col, schema)
  compared <- function(op) paste(column, op, value_code(node$value))
  switch(node$op,
    always_true = "TRUE",
    always_false = "FALSE",
    # The same tree again needs the brackets on the right, and a reader those of the others.
    and = paste(inside(node$args[[1L]], "or"), "&", inside(node$args[[2L]], c("or", "and"))),
    or = paste(inside(node$args[[1L]], "and"), "|", inside(node$args[[2L]], c("or", "and"))),
    not = paste0("!(", filter_code(node$arg, schema), ")"),
    is_true = paste0("(", filter_code(node$arg, schema), ") %in% TRUE"),
    is_null = paste0("is.na(", column, ")"),
    is_not_null = paste0("!is.na(", column, ")"),
    is_nan = paste0("is.nan(", column, ")"),
    is_not_nan = paste0("!is.nan(", column, ")"),
    starts_with = paste0("startsWith(", column, ", ", string_code(node$value), ")"),
    "in" = paste(column, "%in%", set_code(node$values, c(if (node$na) "NA", if (node$nan) "NaN"))),
    eq = compared("=="),
    ne = compared("!="),
    lt = compared("<"),
    lte = compared("<="),
    gt = compared(">"),
    gte = compared(">=")
  )
}

#' The names that lead to a column, or to a field of a struct
#' @noRd
column_path <- function(path, schema) {
  if (path %in% schema$name) {
    return(path)
  }
  inside <- schema$inside
  at <- match(path, paste0(inside$parent, ".", inside$name))
  c(column_path(inside$parent[[at]], schema), inside$name[[at]])
}

#' @noRd
column_code <- function(path, schema) {
  names <- column_path(path, schema)
  first <- names[[1L]]
  code <- if (is_plain_name(first)) {
    first
  } else if (identical(encodeString(first), first) && !grepl("[`{}]|  ", first) && fits_locale(first)) {
    paste0("`", first, "`")
  } else {
    paste0(".data[[", string_code(first), "]]")
  }
  for (name in names[-1L]) {
    code <- paste0(code, if (is_plain_name(name)) paste0("$", name) else paste0("[[", string_code(name), "]]"))
  }
  code
}

#' Whether a name is one in R code as it is
#' @noRd
is_plain_name <- function(name) identical(make.names(name), name) && !grepl("[^ -~]", name)

#' Which texts can stand in code as they are
#'
#' encodeString() does not say it everywhere: in a locale without letters, R on macOS and
#' Windows prints them all the same.
#' @noRd
fits_locale <- function(x) isTRUE(l10n_info()[["UTF-8"]]) | !grepl("[^ -~]", x)

#' A text as R code
#'
#' JSON's escapes are R's too. BibTeX wants braces that are balanced, and takes several spaces
#' for one.
#' @noRd
string_code <- function(x) {
  code <- unname(json_string(x))
  code <- gsub("{", "\\u007b", code, fixed = TRUE)
  code <- gsub("}", "\\u007d", code, fixed = TRUE)
  code <- gsub("  ", " \\u0020", code, fixed = TRUE)
  odd <- !fits_locale(code)
  code[odd] <- vapply(code[odd], ascii_code, "")
  code
}

#' @noRd
ascii_code <- function(x) {
  points <- utf8ToInt(enc2utf8(x))
  escaped <- sprintf(ifelse(points > 0xffff, "\\U%08x", "\\u%04x"), points)
  paste(ifelse(points < 128L, intToUtf8(points, multiple = TRUE), escaped), collapse = "")
}

#' Numbers as R code, to the last bit
#'
#' R on every platform reads 15 digits as the number that they are nearest to, but not always
#' more of them.
#' @noRd
number_code <- function(x) {
  x <- as.numeric(x)
  code <- sprintf("%.15g", x)
  short <- !is.finite(x) | suppressWarnings(as.numeric(code)) == x
  ifelse(short, code, sprintf("%a", x))
}

#' The value of a comparison as R code
#' @noRd
value_code <- function(v) {
  if (is.raw(v)) {
    return(if (length(v)) paste0("as.raw(", several(paste0("0x", format(v))), ")") else "raw()")
  }
  set_code(v)
}

#' Values as R code, with what `more` says after them
#'
#' Each class as it is best read, if that is exact.
#' @noRd
set_code <- function(v, more = NULL) {
  if (is.raw(v)) v <- as.list(v)
  if (!length(v)) {
    return(if (length(more)) several(more) else "character()")
  }
  text <- function(x) several(c(string_code(x), more))
  number <- function(x) several(c(number_code(x), more))
  forms <- if (inherits(v, "Date")) {
    list(
      function() paste0("as.Date(", text(format(.Date(floor(as.numeric(v))))), ")"),
      function() paste0(".Date(", number(v), ")")
    )
  } else if (inherits(v, "hms")) {
    seconds <- as.numeric(v, units = "secs")
    list(
      function() paste0("hms::as_hms(", text(clock_text(seconds)), ")"),
      function() paste0("hms::hms(", number(seconds), ")")
    )
  } else if (inherits(v, "POSIXt")) {
    seconds <- as.numeric(as.POSIXct(v))
    list(
      function() paste0("as.POSIXct(", text(instant_text(seconds)), ", tz = \"UTC\")"),
      function() paste0(".POSIXct(", number(seconds), ", \"UTC\")")
    )
  } else if (inherits(v, "integer64")) {
    list(function() paste0("bit64::as.integer64(", text(trimws(format(v, scientific = FALSE))), ")"))
  } else if (is.factor(v) || is.character(v)) {
    list(function() text(as.character(v)))
  } else if (is.logical(v)) {
    list(function() several(c(ifelse(v, "TRUE", "FALSE"), more)))
  } else if (is.list(v)) {
    list(function() paste0("list(", paste(c(vapply(v, value_code, ""), more), collapse = ", "), ")"))
  } else {
    list(function() number(v))
  }
  for (form in forms) {
    code <- form()
    back <- tryCatch(rlang::eval_bare(rlang::parse_expr(code), value_env()), error = function(e) NULL)
    if (!is.null(back) && identical(json_values(back[!is.na(back)]), json_values(v))) break
  }
  code
}

#' A time of day as text, to the microsecond
#' @noRd
clock_text <- function(seconds) {
  micros <- round(seconds * 1e6)
  whole <- micros %/% 1e6
  paste0(sprintf("%02.0f:%02.0f:%02.0f", whole %/% 3600, whole %/% 60 %% 60, whole %% 60), fraction_text(micros))
}

#' A point in time as text in UTC, to the microsecond
#' @noRd
instant_text <- function(seconds) {
  micros <- round(seconds * 1e6)
  paste0(format(.POSIXct(micros %/% 1e6, "UTC"), "%Y-%m-%d %H:%M:%S"), fraction_text(micros))
}

#' @noRd
fraction_text <- function(micros) {
  rest <- micros %% 1e6
  ifelse(rest > 0, sub("0+$", "", sprintf(".%06.0f", rest)), "")
}

# ---- a citation as a scan -----------------------------------------------------

#' What the code of a citation may call to make a value
#'
#' It comes from somebody else, so there is nothing here that does more than that.
#' @noRd
value_env <- function() {
  exported <- function(package, name) {
    package <- as.character(substitute(package))
    name <- as.character(substitute(name))
    if (!name %in% unlist(list(bit64 = "as.integer64", hms = c("as_hms", "hms"))[package])) {
      abort(paste0("A citation does not call ", package, "::", name, "()."))
    }
    getExportedValue(package, name)
  }
  known <- c("c", "list", "-", "character", "raw", "as.raw", "as.Date", ".Date", "as.POSIXct", ".POSIXct")
  list2env(c(mget(known, envir = baseenv()), list("::" = exported)), parent = emptyenv())
}

#' The fields of a citation that a check needs
#' @noRd
cited_facts <- function(citation, call = rlang::caller_env()) {
  if (!inherits(citation, "bibentry") || length(citation) != 1L) {
    abort("`citation` must be what icebergr_cite() returned.", call = call)
  }
  facts <- list(
    code = citation$code,
    rows = suppressWarnings(as.numeric(citation$rows)),
    checksum = citation$checksum
  )
  if (!is.character(facts$code) || length(facts$rows) != 1L || is.na(facts$rows) || !is.character(facts$checksum)) {
    abort(
      c(
        "`citation` does not say what to compare with.",
        i = "What icebergr_cite() returns has the fields `rows`, `checksum` and `code`."
      ),
      call = call
    )
  }
  if (!startsWith(facts$checksum, "icebergr-1:")) {
    abort(
      c(
        paste0("This version of icebergr does not know the checksum ", encodeString(facts$checksum, quote = "\""), "."),
        i = "A newer one may."
      ),
      call = call
    )
  }
  facts
}

#' The scan that a citation's code describes, of `tbl`
#' @noRd
cited_scan <- function(cited, tbl, call = rlang::caller_env()) {
  strange <- function(e = NULL) {
    abort(
      c("The `code` of the citation is not as icebergr_cite() writes it.", x = if (!is.null(e)) conditionMessage(e)),
      call = call
    )
  }
  e <- tryCatch(parse(text = cited$code, keep.source = FALSE, encoding = "UTF-8"), error = strange)
  # `a |> f()` has been read as `f(a)`.
  called <- function(e, fn) is.call(e) && identical(e[[1L]], as.name(fn))
  if (length(e) != 1L || !called(e[[1L]], "icebergr_collect") || !called(e[[1L]][[2L]], "icebergr_scan") ||
    !called(e[[1L]][[2L]][[2L]], "icebergr_table")) {
    strange()
  }
  args <- as.list(e[[1L]][[2L]])[-(1:2)]
  if (!all(rlang::names2(args) %in% c("filter", "select", "snapshot_id"))) strange()
  text <- function(e) {
    value <- if (!is.null(e)) tryCatch(rlang::eval_bare(e, value_env()), error = strange)
    if (!is.null(value) && !is.character(value)) strange()
    value
  }
  snapshot <- text(args$snapshot_id)
  if (length(snapshot) != 1L) strange()
  if (!isTRUE(snapshot %in% rs_table_snapshots(ptr_of(tbl))$snapshot_id)) {
    abort(
      c(
        paste0("The cited snapshot, ", snapshot, ", is not in the table: it has been expired, or this is another table."),
        i = "To compare other rows with the citation, give a scan of them."
      ),
      class = "icebergr_not_found",
      call = call
    )
  }
  filter <- if (!is.null(args$filter)) rlang::new_quosure(args$filter, value_env())
  icebergr_scan(tbl, filter = !!filter, select = text(args$select), snapshot_id = snapshot, unsupported = "error")
}
