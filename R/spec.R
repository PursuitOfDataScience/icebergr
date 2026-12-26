# Translating R descriptions of partitioning, sort orders and column types into
# the small JSON documents the Rust side builds Iceberg specs from.
#
# Each is validated here, where the mistake can be reported in the caller's own
# terms, and only reaches Rust once it is well formed.

# Table properties Iceberg reserves for itself: they describe the metadata
# rather than configure the table, and a value set for one would either be
# ignored or contradict the metadata it sits in.
reserved_table_properties <- c(
  "format-version", "uuid", "snapshot-count", "current-snapshot-id",
  "current-snapshot-summary", "current-snapshot-timestamp-ms",
  "current-schema", "default-partition-spec", "default-sort-order"
)

#' A named character vector argument, checked; `NULL` becomes an empty one
#' @noRd
check_named_chr <- function(x, arg, call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return(structure(character(), names = character()))
  }
  if (!is.character(x) || is.null(names(x)) || anyNA(names(x)) ||
    any(!nzchar(names(x))) || anyNA(x)) {
    abort(paste0("`", arg, "` must be a fully named character vector without NAs."), call = call)
  }
  repeated <- unique(names(x)[duplicated(names(x))])
  if (length(repeated)) {
    abort(
      paste0(
        "`", arg, "` names ", paste(encodeString(repeated, quote = "\""), collapse = ", "),
        " more than once."
      ),
      call = call
    )
  }
  x
}

#' A character vector of names, checked; `NULL` becomes an empty one
#' @noRd
check_names_chr <- function(x, arg, call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return(character())
  }
  if (!is.character(x) || anyNA(x) || any(!nzchar(x))) {
    abort(paste0("`", arg, "` must be a character vector of names."), call = call)
  }
  unique(x)
}

#' Refuse the table properties Iceberg manages itself
#' @noRd
check_table_properties <- function(keys, arg, call = rlang::caller_env()) {
  reserved <- intersect(keys, reserved_table_properties)
  if (length(reserved)) {
    abort(
      c(
        paste0(
          "`", arg, "` cannot set ", paste(encodeString(reserved, quote = "\""), collapse = ", "),
          ": Iceberg reserves that key for its own metadata."
        ),
        i = if ("format-version" %in% reserved) {
          "Use the `format_version` argument, or icebergr_upgrade_format()."
        }
      ),
      call = call
    )
  }
  invisible(NULL)
}

#' A column name from a parsed transform argument
#' @noRd
transform_column <- function(e, text, arg, call) {
  if (is.symbol(e)) {
    return(as.character(e))
  }
  if (is.character(e) && length(e) == 1L && !is.na(e)) {
    return(e)
  }
  abort(
    c(
      paste0("Cannot read ", encodeString(text, quote = "\""), " in `", arg, "`."),
      i = "The column has to be a bare name, as in \"day(created_at)\".",
      i = backticks_hint(text)
    ),
    call = call
  )
}

#' How to write a column name that R cannot parse, when that may be the trouble
#' @noRd
backticks_hint <- function(text) {
  if (grepl("[^A-Za-z0-9_.(), ]", text) && !grepl("`", text, fixed = TRUE)) {
    "A column name that is not valid R goes in backticks: \"day(`event-time`)\"."
  }
}

#' A positive whole-number literal from a parsed transform argument
#' @noRd
transform_width <- function(e, what, text, arg, call) {
  ok <- is.numeric(e) && length(e) == 1L && !is.na(e) && e == trunc(e) &&
    e >= 1 && e <= .Machine$integer.max
  if (!ok) {
    abort(
      paste0(
        "The ", what, " in ", encodeString(text, quote = "\""), " in `", arg,
        "` must be a positive whole number."
      ),
      call = call
    )
  }
  as.integer(e)
}

#' A name as Avro can hold it: letters, digits and `_`, not beginning with a digit
#'
#' A partition field's name becomes a field name in every manifest written for
#' the table, and manifests are Avro. iceberg-rust writes the name there as it
#' is, and then cannot read its own manifest back: partitioning by a column
#' called `Petal.Width` reported success and left a table nothing could open.
#' @noRd
avro_name <- function(x) {
  # enc2utf8() so that one accented letter is one `_`, whatever the session's
  # encoding.
  sub("^([0-9])", "_\\1", gsub("[^A-Za-z0-9_]", "_", enc2utf8(x), perl = TRUE), perl = TRUE)
}

#' @noRd
is_avro_name <- function(x) {
  grepl("^[A-Za-z_][A-Za-z0-9_]*\\z", x, perl = TRUE)
}

#' One partition field, from Spark SQL's spelling to Iceberg's
#'
#' Returns the source column, Iceberg's transform string and the partition
#' field's name, defaulting the name the way Java's `PartitionSpec.Builder`
#' does, so a table looks the same whichever engine created it. The one
#' difference is a name Avro cannot hold; see `avro_name()`.
#'
#' Text that is exactly one of the table's `columns` is that column, so a name
#' that is not valid R, such as `event-type` or `9col`, needs no backticks.
#' @noRd
parse_partition_field <- function(text, name, arg = "partition_by", columns = character(),
                                  call = rlang::caller_env()) {
  e <- if (text %in% columns) {
    as.name(text)
  } else {
    tryCatch(str2lang(text), error = function(err) NULL)
  }
  bad <- function() {
    abort(
      c(
        paste0("Cannot read ", encodeString(text, quote = "\""), " in `", arg, "`."),
        i = paste(
          "Use a column name, or one of year(col), month(col), day(col),",
          "hour(col), bucket(n, col), truncate(width, col) or void(col)."
        ),
        i = backticks_hint(text)
      ),
      call = call
    )
  }
  if (is.null(e)) bad()

  if (is.symbol(e)) {
    source <- as.character(e)
    return(list(
      source = source, transform = "identity",
      name = if (nzchar(name)) name else avro_name(source)
    ))
  }
  if (!is.call(e) || !is.symbol(e[[1L]])) bad()

  fn <- as.character(e[[1L]])
  args <- as.list(e)[-1L]
  unit <- c(
    year = "year", years = "year", month = "month", months = "month",
    day = "day", days = "day", date = "day", hour = "hour", hours = "hour"
  )
  if (fn %in% names(unit)) {
    if (length(args) != 1L) bad()
    source <- transform_column(args[[1L]], text, arg, call)
    transform <- unit[[fn]]
    default <- paste0(source, "_", transform)
  } else if (fn == "bucket") {
    if (length(args) != 2L) bad()
    n <- transform_width(args[[1L]], "number of buckets", text, arg, call)
    source <- transform_column(args[[2L]], text, arg, call)
    transform <- paste0("bucket[", n, "]")
    default <- paste0(source, "_bucket")
  } else if (fn %in% c("truncate", "trunc")) {
    if (length(args) != 2L) bad()
    width <- transform_width(args[[1L]], "width", text, arg, call)
    source <- transform_column(args[[2L]], text, arg, call)
    transform <- paste0("truncate[", width, "]")
    default <- paste0(source, "_trunc")
  } else if (fn %in% c("void", "identity")) {
    if (length(args) != 1L) bad()
    source <- transform_column(args[[1L]], text, arg, call)
    transform <- fn
    default <- if (fn == "void") paste0(source, "_null") else source
  } else {
    bad()
  }
  list(source = source, transform = transform, name = if (nzchar(name)) name else avro_name(default))
}

#' The partition spec JSON for `partition_by`
#'
#' `columns` are the table's columns, when known, which a partition field's name
#' may not repeat unless it is that column's own identity partition.
#' @noRd
partition_spec_json <- function(x, arg = "partition_by", columns = character(),
                                call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return("[]")
  }
  if (!is.character(x) || anyNA(x) || any(!nzchar(trimws(x)))) {
    abort(paste0("`", arg, "` must be a character vector of partition transforms."), call = call)
  }
  nm <- names(x)
  if (is.null(nm)) nm <- rep("", length(x))
  nm[is.na(nm)] <- ""
  fields <- lapply(seq_along(x), function(i) {
    parse_partition_field(x[[i]], nm[[i]], arg, columns, call)
  })
  names_out <- vapply(fields, `[[`, "", "name")
  repeated <- unique(names_out[duplicated(names_out)])
  if (length(repeated)) {
    abort(
      c(
        paste0(
          "`", arg, "` gives more than one partition field the name ",
          paste(encodeString(repeated, quote = "\""), collapse = ", "), "."
        ),
        i = "Name them apart: c(by_day = \"day(at)\", by_hour = \"hour(at)\")."
      ),
      call = call
    )
  }
  bad <- which(!is_avro_name(names_out))
  if (length(bad)) {
    i <- bad[[1L]]
    abort(
      c(
        paste0(
          "`", arg, "` gives a partition field the name ",
          encodeString(names_out[[i]], quote = "\""), ", which Iceberg's manifests cannot hold."
        ),
        i = "Use letters, digits and `_`, and do not begin with a digit.",
        i = paste0(
          "For example: c(", avro_name(names_out[[i]]), " = ",
          encodeString(x[[i]], quote = "\""), ")."
        )
      ),
      call = call
    )
  }
  taken <- vapply(fields, function(f) {
    f$name %in% columns && !(f$transform == "identity" && identical(f$name, f$source))
  }, NA)
  if (any(taken)) {
    i <- which(taken)[[1L]]
    abort(
      c(
        paste0(
          "The partition field for ", encodeString(x[[i]], quote = "\""), " in `", arg,
          "` would be named ", encodeString(names_out[[i]], quote = "\""),
          ", which is the name of another column."
        ),
        i = paste0("Name it: c(by_", names_out[[i]], " = ", encodeString(x[[i]], quote = "\""), ").")
      ),
      call = call
    )
  }
  items <- vapply(fields, function(f) {
    paste0(
      '{"source":', json_string(f$source),
      ',"transform":', json_string(f$transform),
      ',"name":', json_string(f$name), "}"
    )
  }, "")
  paste0("[", paste(items, collapse = ","), "]")
}

#' Refuse to write to a table whose manifests iceberg-rust could not read back
#'
#' Spark and PyIceberg create partition fields with names Avro cannot hold, and
#' escape them in the manifests they write. iceberg-rust writes the name as it
#' is, so one append made such a table unreadable here and in DuckDB. Checked
#' before anything is written, which leaves the table as readable as it was.
#' @noRd
check_partition_names <- function(tbl, call = rlang::caller_env()) {
  spec <- rs_table_partitions(tbl$ptr, FALSE)
  bad <- unique(spec$name[!is_avro_name(spec$name)])
  if (!length(bad)) {
    return(invisible(NULL))
  }
  abort(
    c(
      paste0(
        "Cannot write to this table: its partition field",
        if (length(bad) > 1L) "s " else " ",
        paste(encodeString(bad, quote = "\""), collapse = ", "),
        if (length(bad) > 1L) " have names" else " has a name",
        " that iceberg-rust writes in a form it cannot read back."
      ),
      i = "Nothing was written, and the table still reads as before.",
      i = "Append with the engine that created it, or copy it to a table whose partition fields use only letters, digits and `_`."
    ),
    class = "icebergr_partition_name",
    call = call
  )
}

#' One sort field, from `"col"`, `"desc(col)"` or `"asc(col, nulls = 'last')"`
#' @noRd
parse_sort_field <- function(text, arg = "sort_by", columns = character(),
                             call = rlang::caller_env()) {
  e <- if (text %in% columns) {
    as.name(text)
  } else {
    tryCatch(str2lang(text), error = function(err) NULL)
  }
  bad <- function() {
    abort(
      c(
        paste0("Cannot read ", encodeString(text, quote = "\""), " in `", arg, "`."),
        i = "Use a column name, or desc(col) or asc(col), optionally with nulls = \"first\" or \"last\"."
      ),
      call = call
    )
  }
  if (is.null(e)) bad()
  direction <- "asc"
  nulls <- NULL
  if (is.call(e)) {
    if (!is.symbol(e[[1L]]) || !as.character(e[[1L]]) %in% c("asc", "desc")) bad()
    direction <- as.character(e[[1L]])
    args <- as.list(e)[-1L]
    arg_names <- names(args)
    if (is.null(arg_names)) arg_names <- rep("", length(args))
    positional <- args[!nzchar(arg_names)]
    if (length(positional) != 1L || any(!arg_names[nzchar(arg_names)] %in% "nulls")) bad()
    if ("nulls" %in% arg_names) {
      nulls <- args[["nulls"]]
      if (!is.character(nulls) || length(nulls) != 1L || !nulls %in% c("first", "last")) bad()
    }
    e <- positional[[1L]]
  }
  source <- transform_column(e, text, arg, call)
  list(
    source = source,
    direction = direction,
    # Iceberg's and Spark's defaults: nulls sort low.
    null_order = if (is.null(nulls)) if (direction == "asc") "first" else "last" else nulls
  )
}

#' The sort order JSON for `sort_by`
#' @noRd
sort_order_json <- function(x, arg = "sort_by", columns = character(),
                            call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return("[]")
  }
  if (!is.character(x) || anyNA(x) || any(!nzchar(trimws(x)))) {
    abort(paste0("`", arg, "` must be a character vector of columns."), call = call)
  }
  fields <- lapply(x, parse_sort_field, arg = arg, columns = columns, call = call)
  sources <- vapply(fields, `[[`, "", "source")
  repeated <- unique(sources[duplicated(sources)])
  if (length(repeated)) {
    abort(
      paste0(
        "`", arg, "` names ", paste(encodeString(repeated, quote = "\""), collapse = ", "),
        " more than once."
      ),
      call = call
    )
  }
  items <- vapply(fields, function(f) {
    paste0(
      '{"source":', json_string(f$source),
      ',"transform":"identity","direction":', json_string(f$direction),
      ',"null_order":', json_string(f$null_order), "}"
    )
  }, "")
  paste0("[", paste(items, collapse = ","), "]")
}

#' The per-column overrides JSON for `types`, `required` and `doc`
#' @noRd
column_overrides_json <- function(types = NULL, required = NULL, doc = NULL,
                                  call = rlang::caller_env()) {
  types <- check_named_chr(types, "types", call = call)
  required <- check_names_chr(required, "required", call = call)
  doc <- check_named_chr(doc, "doc", call = call)
  cols <- unique(c(names(types), required, names(doc)))
  if (!length(cols)) {
    return("{}")
  }
  items <- vapply(cols, function(col) {
    parts <- character()
    if (col %in% names(types)) parts <- c(parts, paste0('"type":', json_string(types[[col]])))
    if (col %in% required) parts <- c(parts, '"required":true')
    if (col %in% names(doc)) parts <- c(parts, paste0('"doc":', json_string(doc[[col]])))
    paste0(json_string(col), ":{", paste(parts, collapse = ","), "}")
  }, "")
  paste0("{", paste(items, collapse = ","), "}")
}
