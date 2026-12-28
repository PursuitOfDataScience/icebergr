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

# Settings of other engines: how they read, delete, distribute and stage, and what they put
# into files that icebergr does not write.
others_table_properties <- paste0(
  "^(read[.]|engine[.]|write[.](avro|orc|delete|update|merge|upsert|spark|wap",
  "|distribution-mode|parquet[.]bloom-filter|metadata[.]metrics[.]max-inferred))"
)

#' A named character vector argument, checked; `NULL` becomes an empty one
#'
#' With `na = TRUE` a value may be missing.
#' @noRd
check_named_chr <- function(x, arg, na = FALSE, call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return(structure(character(), names = character()))
  }
  # `NA` alone is a logical.
  if (na && is.logical(x) && all(is.na(x))) storage.mode(x) <- "character"
  if (!is.character(x) || is.null(names(x)) || anyNA(names(x)) ||
    any(!nzchar(names(x))) || (!na && anyNA(x))) {
    abort(
      paste0("`", arg, "` must be a fully named character vector", if (!na) " without NAs", "."),
      call = call
    )
  }
  names(x) <- text_for_rust(names(x))
  x <- text_for_rust(x)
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
  unique(text_for_rust(x))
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

#' Say, once for each in a session, that a property is for other engines
#' @noRd
note_others_properties <- function(keys) {
  new <- setdiff(grep(others_table_properties, keys, value = TRUE), the$properties_noted)
  if (length(new)) {
    the$properties_noted <- c(the$properties_noted, new)
    rlang::inform(paste0(
      "The propert", if (length(new) > 1L) "ies " else "y ",
      paste(encodeString(new, quote = "`"), collapse = ", "),
      if (length(new) > 1L) " are" else " is",
      " stored for other engines: icebergr does not act on ", if (length(new) > 1L) "them." else "it."
    ))
  }
}

#' The code that `text` is, or `NULL`
#'
#' In a locale that does not have a letter, R warns that it cannot make a symbol of it, and
#' makes one that symbol_name() reads.
#' @noRd
parsed_text <- function(text) tryCatch(suppressWarnings(str2lang(text)), error = function(err) NULL)

#' A column name from a parsed transform argument
#' @noRd
transform_column <- function(e, text, arg, call) {
  if (is.symbol(e)) {
    return(symbol_name(e))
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

#' One partition field, from Spark SQL's spelling to Iceberg's
#'
#' Returns the source column, Iceberg's transform string and the partition
#' field's name, defaulting the name the way Java does, so a table looks the same
#' whichever engine made it. Java has the number of buckets, or the width, in the
#' name of a field that is added to a table later: the same column may have been
#' in other buckets before.
#'
#' Text that is exactly one of the table's `columns` is that column, so a name
#' that is not valid R, such as `event-type` or `9col`, needs no backticks.
#' @noRd
parse_partition_field <- function(text, name, arg = "partition_by", columns = character(),
                                  later = FALSE, call = rlang::caller_env()) {
  is_column <- text %in% columns
  e <- if (!is_column) parsed_text(text)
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
  if (is.null(e) && !is_column) bad()

  if (is_column || is.symbol(e)) {
    source <- if (is_column) text else symbol_name(e)
    return(list(
      source = source, transform = "identity",
      name = if (nzchar(name)) name else source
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
    default <- paste0(source, "_bucket", if (later) paste0("_", n))
  } else if (fn %in% c("truncate", "trunc")) {
    if (length(args) != 2L) bad()
    width <- transform_width(args[[1L]], "width", text, arg, call)
    source <- transform_column(args[[2L]], text, arg, call)
    transform <- paste0("truncate[", width, "]")
    default <- paste0(source, "_trunc", if (later) paste0("_", width))
  } else if (fn %in% c("void", "identity")) {
    if (length(args) != 1L) bad()
    source <- transform_column(args[[1L]], text, arg, call)
    transform <- fn
    default <- if (fn == "void") paste0(source, "_null") else source
  } else {
    bad()
  }
  list(source = source, transform = transform, name = if (nzchar(name)) name else default)
}

#' The partition spec JSON for `partition_by`
#'
#' `columns` are the table's columns, when known, which a partition field's name
#' may not repeat unless it is that column's own identity partition. `later` is
#' for fields that join the ones a table has.
#' @noRd
partition_spec_json <- function(x, arg = "partition_by", columns = character(),
                                later = FALSE, call = rlang::caller_env()) {
  if (is.null(x) || !length(x)) {
    return("[]")
  }
  if (!is.character(x) || anyNA(x) || any(!nzchar(trimws(x)))) {
    abort(paste0("`", arg, "` must be a character vector of partition transforms."), call = call)
  }
  x <- text_for_rust(x)
  nm <- names(x)
  if (is.null(nm)) nm <- rep("", length(x))
  nm[is.na(nm)] <- ""
  fields <- lapply(seq_along(x), function(i) {
    parse_partition_field(x[[i]], nm[[i]], arg, columns, later, call)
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
          ", which is the name of a column."
        ),
        i = paste0("Name it: c(by_", names_out[[i]], " = ", encodeString(x[[i]], quote = "\""), ").")
      ),
      call = call
    )
  }
  items <- vapply(seq_along(fields), function(i) {
    f <- fields[[i]]
    paste0(
      '{"source":', json_string(f$source),
      ',"transform":', json_string(f$transform),
      ',"name":', json_string(f$name),
      ',"named":', if (nzchar(nm[[i]])) "true" else "false", "}"
    )
  }, "")
  json_array(items)
}

#' One sort field, from `"col"`, `"desc(col)"` or `"asc(col, nulls = 'last')"`
#' @noRd
parse_sort_field <- function(text, arg = "sort_by", columns = character(),
                             call = rlang::caller_env()) {
  is_column <- text %in% columns
  e <- if (!is_column) parsed_text(text)
  bad <- function() {
    abort(
      c(
        paste0("Cannot read ", encodeString(text, quote = "\""), " in `", arg, "`."),
        i = "Use a column name, or desc(col) or asc(col), optionally with nulls = \"first\" or \"last\"."
      ),
      call = call
    )
  }
  if (is.null(e) && !is_column) bad()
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
  list(
    source = if (is_column) text else transform_column(e, text, arg, call),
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
  x <- text_for_rust(x)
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
  json_array(items)
}

#' JSON for a vector of JSON items
#' @noRd
json_array <- function(items) {
  paste0("[", paste(items, collapse = ","), "]")
}

#' JSON for each string of a vector, which may have none
#' @noRd
json_strings <- function(x) {
  if (length(x)) json_string(x) else character()
}

#' JSON for vectors of the same length, as an array of their first elements, one of their
#' second ones and so on. An `NA` is `null`.
#' @noRd
json_tuples <- function(...) {
  columns <- lapply(list(...), function(x) {
    out <- rep("null", length(x))
    there <- !is.na(x)
    if (any(there)) out[there] <- json_string(x[there])
    out
  })
  json_array(vapply(seq_along(columns[[1L]]), function(i) {
    json_array(vapply(columns, `[[`, "", i))
  }, ""))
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
