# R's columns as Arrow arrays: the writing half of the bridge.
#
# nanoarrow converts most vectors as Iceberg wants them. The rest is done here: a time
# goes out in UTC and to the nearest microsecond, a factor as its labels, and a list as
# a list of whatever its elements have in common. A column that Iceberg has no type for
# is refused by its name, with what to do about it, before anything is written.
#
# A column can hold columns: a struct is a data frame, and a list holds vectors or data
# frames. So these functions call one another, and `path` says where they are, as "a.b"
# for the field `b` of the column `a`.

# The most seconds from 1970 that fit in 64 bits as microseconds, in years 292,000.
max_seconds <- 9.2e12

# Classes that wrap another one without changing what the values are.
wrapper_classes <- c("AsIs", "labelled", "integer", "numeric", "character", "logical", "list")

# Classes that the functions below know, or that hold what a plain vector holds.
bytes_classes <- c("blob", "arrow_binary", "arrow_large_binary", "arrow_fixed_size_binary")
known_classes <- c(
  "integer64", "factor", "Date", "POSIXct", "hms", "ITime", "vctrs_list_of",
  "vctrs_unspecified", bytes_classes
)

#' A column in one of the forms known here, or an error that names it
#' @noRd
known_column <- function(x, path, call) {
  refuse <- function(what, hint) {
    abort(c(paste0("Column `", path, "` ", what, "."), i = hint), call = call)
  }
  if (inherits(x, "haven_labelled")) {
    refuse(
      "has value labels, as SPSS, Stata and SAS files do, and Iceberg has no type for them",
      "Keep the labels with haven::as_factor(), or the codes with haven::zap_labels()."
    )
  }
  if (any(oldClass(x) %in% wrapper_classes)) {
    class(x) <- setdiff(oldClass(x), wrapper_classes)
  }
  if (is.data.frame(x)) {
    if (!length(x)) {
      refuse(
        "is a data frame without columns, and an Iceberg struct has at least one field",
        "Leave the column out, or give it a field."
      )
    }
    return(x)
  }
  if (inherits(x, "POSIXlt")) {
    # A tibble keeps one as it is, and nanoarrow makes a struct of its components.
    return(as.POSIXct(x))
  }
  if (length(dim(x)) > 1L) {
    refuse(
      "is a matrix, which has no type in Iceberg",
      "Split it into columns, or make it a list of its rows with asplit(x, 1)."
    )
  }
  if (inherits(x, "difftime") && !inherits(x, "hms")) {
    refuse(
      "is a difftime, a duration, and Iceberg has no duration type",
      "For a time of day, use hms::as_hms(); for a duration, store a number of seconds."
    )
  }
  if (is.complex(x)) {
    refuse("is complex, and Iceberg has no complex type", "Store Re(x) and Im(x) as two columns.")
  }
  if (is.raw(x)) {
    refuse(
      "is a raw vector, which has one byte for each row, and Iceberg's `binary` has many",
      "Store as.integer(x), or a list of raw vectors for bytes."
    )
  }
  if (!is.atomic(x) && !is.list(x)) {
    refuse("holds R code", "Iceberg stores numbers, text, times and bytes. For the text of the code, use as.character(x).")
  }
  if (inherits(x, known_classes) && !isS4(x)) {
    return(x)
  }
  if (inherits(x, "ts") || is.character(x) || !is.object(x)) {
    if (!is.null(attributes(x))) attributes(x) <- NULL
    return(x)
  }
  as_wkb <- if (inherits(x, "sfc")) "sf::st_as_binary(x)" else if (inherits(x, "wk_vctr")) "wk::as_wkb(x)"
  if (!is.null(as_wkb)) {
    refuse(
      "holds places, which Iceberg has as well-known binary",
      paste0("Convert it with blob::as_blob(unclass(", as_wkb, ")). vignette(\"types\", package = \"icebergr\") has more.")
    )
  }
  refuse(
    paste0("is of class ", paste(class(x), collapse = "/"), ", which icebergr does not know"),
    "Convert it first, for example with as.numeric() or as.character()."
  )
}

#' Apply `f(column, path, call)` to the columns of a data frame, which need names
#' @noRd
each_column <- function(x, path, call, f) {
  fields <- names(x)
  of <- if (nzchar(path)) paste0("column `", path, "`") else "the data"
  unnamed <- which(is.na(fields) | !nzchar(fields))
  if (length(unnamed)) {
    abort(
      c(
        paste0("Column ", unnamed[[1L]], " of ", of, " has no name, and Iceberg finds columns by theirs."),
        i = "Name it with names(x)."
      ),
      call = call
    )
  }
  unread <- not_text(fields)
  if (length(unread)) {
    abort(
      c(
        paste0("The name of column ", unread[[1L]], " of ", of, " is not UTF-8."),
        i = "Convert it first, for example with iconv(names(x), \"latin1\", \"UTF-8\")."
      ),
      call = call
    )
  }
  fields <- in_utf8(fields)
  twice <- unique(fields[duplicated(fields)])
  if (length(twice)) {
    abort(
      c(
        paste0(
          sentence_case(of), " has more than one column named ",
          paste(encodeString(twice, quote = "\""), collapse = ", "), "."
        ),
        i = "Each column of a table has a name of its own; make.unique() gives them one."
      ),
      call = call
    )
  }
  paths <- if (nzchar(path)) paste0(path, ".", fields) else fields
  rows <- .row_names_info(x, 2L)
  sizes <- vapply(x, NROW, 1L)
  if (any(sizes != rows)) {
    i <- which(sizes != rows)[[1L]]
    abort(
      c(
        paste0("Column `", paths[[i]], "` has ", counted(sizes[[i]], "value"), ", and ", of, " has ", counted(rows, "row"), "."),
        i = "Make the data frame again, for example with data.frame()."
      ),
      call = call
    )
  }
  out <- lapply(seq_along(fields), function(i) f(x[[i]], paths[[i]], call))
  names(out) <- fields
  out
}

#' Iceberg's own name for what a list holds
#' @noRd
element_path <- function(path) paste0(path, ".element")

#' Whether a list holds bytes: a raw vector in every row that is not NULL
#' @noRd
is_bytes <- function(x) {
  if (inherits(x, bytes_classes)) {
    return(TRUE)
  }
  x <- unclass(x)
  raw <- vapply(x, is.raw, NA)
  any(raw) && all(raw | vapply(x, is.null, NA))
}

#' The Arrow type of a column. Only a list has to be looked into for it
#' @noRd
column_schema <- function(x, path, call) {
  x <- known_column(x, path, call)
  if (is.data.frame(x)) {
    # As every other column, and not as nanoarrow has it, which is for a whole data frame.
    return(nanoarrow::na_struct(each_column(x, path, call, column_schema), nullable = TRUE))
  }
  if (is.list(x)) {
    if (is_bytes(x)) {
      return(nanoarrow::na_binary())
    }
    path <- element_path(path)
    return(nanoarrow::na_list(column_schema(list_elements(x, path, call), path, call)))
  }
  if (inherits(x, "POSIXct")) {
    nanoarrow::na_timestamp("us", "UTC")
  } else if (inherits(x, "Date")) {
    nanoarrow::na_date32()
  } else if (inherits(x, c("hms", "ITime"))) {
    nanoarrow::na_time64("us")
  } else if (is.factor(x)) {
    nanoarrow::na_string()
  } else if (inherits(x, "integer64")) {
    nanoarrow::na_int64()
  } else if (inherits(x, "vctrs_unspecified")) {
    nanoarrow::na_na()
  } else {
    switch(typeof(x),
      logical = nanoarrow::na_bool(),
      integer = nanoarrow::na_int32(),
      double = nanoarrow::na_double(),
      character = nanoarrow::na_string()
    )
  }
}

#' A column as an Arrow array
#' @noRd
column_array <- function(x, path, call) {
  x <- known_column(x, path, call)
  if (is.data.frame(x)) {
    return(struct_array(each_column(x, path, call, column_array), .row_names_info(x, 2L)))
  }
  if (is.list(x)) {
    return(if (is_bytes(x)) {
      nanoarrow::as_nanoarrow_array(bare(x))
    } else {
      list_array(x, element_path(path), call)
    })
  }
  if (inherits(x, "POSIXct")) {
    secs <- as.numeric(x)
    refuse_unstorable(secs, max_seconds, "time", path, call)
    return(micros_array(secs * 1e6, nanoarrow::na_timestamp("us", "UTC")))
  }
  if (inherits(x, c("hms", "ITime"))) {
    secs <- as.numeric(unclass(x))
    check_time_of_day(secs, path, call)
    # The last tenth of a microsecond of a day is nearer to midnight, which is another
    # day's.
    return(micros_array(pmin(secs * 1e6, 86400e6 - 1), nanoarrow::na_time64("us")))
  }
  if (inherits(x, "Date")) {
    if (!is.integer(x)) refuse_unstorable(as.numeric(x), .Machine$integer.max, "date", path, call)
    return(nanoarrow::as_nanoarrow_array(x, schema = nanoarrow::na_date32()))
  }
  if (inherits(x, "integer64")) {
    # As the bits that they are. bit64's NA is the smallest integer, which align.rs
    # knows, and asking is.na() here would need bit64.
    return(nanoarrow::nanoarrow_array_modify(
      nanoarrow::nanoarrow_array_init(nanoarrow::na_int64()),
      list(length = length(x), null_count = 0L, buffers = list(NULL, bare(x)))
    ))
  }
  if (is.factor(x)) {
    # Iceberg has no order for labels to have.
    class(x) <- "factor"
  }
  # Before R 4.3, and in a locale that does not know a letter, R makes "<e9>" of a byte when it
  # hands text on. Else the byte arrives as it is, and align.rs finds one that is no text.
  if ((is.character(x) || is.factor(x)) && (getRversion() < "4.3.0" || !in_utf8_locale())) {
    refuse_not_text(x, path, call)
    if (is.factor(x)) levels(x) <- in_utf8(levels(x)) else if (is.character(x)) x <- in_utf8(x)
  }
  tryCatch(nanoarrow::as_nanoarrow_array(x), error = function(e) {
    # Text that is marked as bytes, which has no characters until somebody says what
    # they are.
    refuse_not_text(x, path, call)
    stop(e)
  })
}

#' @noRd
refuse_not_text <- function(x, path, call) {
  text <- if (is.factor(x)) as.character(x) else x
  bad <- if (is.character(text)) not_text(text)
  if (length(bad)) {
    abort(
      c(
        paste0("Column `", path, "` holds text that is not UTF-8", in_row(path, bad[[1L]]), "."),
        i = "Convert it first, for example with iconv(x, \"latin1\", \"UTF-8\")."
      ),
      call = call
    )
  }
}

#' A vector without its class, or any other attribute
#' @noRd
bare <- function(x) {
  attributes(x) <- NULL
  x
}

#' A whole number of microseconds, as a type that counts them
#'
#' Rounded here, because nanoarrow cuts off what is left of one, and the double nearest
#' to a time with microseconds is as often below that time as above it: one timestamp in
#' seventy came back a microsecond early.
#' @noRd
micros_array <- function(micros, schema) {
  out <- nanoarrow::as_nanoarrow_array(round(micros), schema = nanoarrow::na_int64())
  nanoarrow::nanoarrow_array_set_schema(out, schema)
  out
}

#' Columns as one array of `rows` rows, which each of them has; see `each_column()`
#' @noRd
struct_array <- function(columns, rows) {
  schema <- nanoarrow::na_struct(lapply(columns, nanoarrow::infer_nanoarrow_schema), nullable = TRUE)
  nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(schema),
    list(length = rows, null_count = 0L, buffers = list(NULL), children = columns),
    # That would copy every column once more.
    validate = FALSE
  )
}

#' @noRd
list_array <- function(x, path, call) {
  elements <- column_array(list_elements(x, path, call), path, call)
  x <- unclass(x)
  null <- vapply(x, is.null, NA)
  sizes <- if (any(vapply(x, is.data.frame, NA))) vapply(x, NROW, 1L) else lengths(x)
  ends <- c(0, cumsum(as.numeric(sizes)))
  if (ends[[length(ends)]] > .Machine$integer.max) {
    abort(
      c(
        paste0("The lists in `", path, "` hold more than ", .Machine$integer.max, " values in all."),
        i = "Append the data in smaller pieces."
      ),
      call = call
    )
  }
  nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_list(nanoarrow::infer_nanoarrow_schema(elements))),
    list(
      length = length(x), null_count = sum(null),
      buffers = list(nanoarrow::as_nanoarrow_array(!null)$buffers[[2L]], as.integer(ends)),
      children = list(elements)
    )
  )
}

#' The elements of a list column, end to end
#' @noRd
list_elements <- function(x, path, call) {
  ptype <- if (inherits(x, "vctrs_list_of")) attr(x, "ptype")
  x <- bare(x)
  bind_vectors(x[!vapply(x, is.null, NA)], ptype, path, call)
}

#' Vectors of one type as one vector of it
#'
#' `ptype` is a vector of the type, where that is known: a `vctrs::list_of()` says what
#' it holds and a bare list does not, so its elements have to agree. Joined by hand and
#' not with `c()`, which makes a `difftime` of an `hms` and needs bit64 for an
#' `integer64`, nor with vctrs, which may not be installed.
#' @noRd
bind_vectors <- function(x, ptype, path, call) {
  if (!length(x)) {
    return(if (is.null(ptype)) structure(logical(), class = "vctrs_unspecified") else ptype)
  }
  refuse <- function(what, hint) {
    abort(c(paste0("Column `", sub("[.]element$", "", path), "` is a list ", what, "."), i = hint), call = call)
  }

  frames <- vapply(x, is.data.frame, NA)
  if (any(frames)) {
    fields <- unique(lapply(x, names))
    if (!all(frames) || length(fields) != 1L) {
      refuse("whose elements do not all have the same columns", "A list of structs needs the same fields in every one.")
    }
    fields <- fields[[1L]]
    out <- lapply(seq_along(fields), function(i) {
      bind_vectors(lapply(x, function(e) e[[i]]), ptype[[i]], paste0(path, ".", fields[[i]]), call)
    })
    names(out) <- fields
    return(structure(out,
      class = "data.frame", row.names = .set_row_names(sum(vapply(x, nrow, 1L)))
    ))
  }

  if (!all(vapply(x, function(e) is.atomic(e) || is.list(e), NA))) {
    refuse("of things that are not vectors", "Iceberg stores numbers, text, times and bytes.")
  }
  if (any(vapply(x, function(e) length(dim(e)) > 1L, NA))) {
    refuse("of matrices, whose shape would be lost", "Make each a list of its rows, with lapply(x, asplit, 1).")
  }
  if (any(vapply(x, inherits, NA, "POSIXlt"))) {
    x <- lapply(x, function(e) if (inherits(e, "POSIXlt")) as.POSIXct(e) else e)
  }
  kinds <- vapply(x, function(e) if (is.object(e)) paste(class(e), collapse = "/") else typeof(e), "")
  # NA on its own is a logical, whatever the others are.
  blank <- kinds == "logical" & !all(kinds == "logical")
  blank[blank] <- vapply(x[blank], function(e) all(is.na(e)), NA)
  named <- unique(kinds[!blank])
  if (length(named) > 1L && !setequal(named, c("integer", "double"))) {
    refuse(
      paste0("whose elements are of different types: ", paste(named, collapse = ", ")),
      "The elements of an Iceberg list are all of one type."
    )
  }
  first <- x[[which(!blank)[[1L]]]]
  if (any(blank)) {
    x[blank] <- lapply(x[blank], function(e) bare(first)[rep(NA_integer_, length(e))])
  }
  if (is.factor(first)) {
    return(unlist(lapply(x, as.character), use.names = FALSE))
  }
  out <- unlist(lapply(x, bare), recursive = FALSE, use.names = FALSE)
  if (is.null(out)) {
    out <- vector(typeof(first), 0L)
  }
  attributes(out) <- attributes(first)[intersect(names(attributes(first)), c("class", "ptype", "units", "tzone"))]
  out
}

#' Refuse infinite and other impossible dates and times, which were stored as dates and
#' times that nobody wrote
#' @noRd
refuse_unstorable <- function(x, most, what, path, call) {
  if (all_between(x, -most, most)) {
    return(invisible(NULL))
  }
  bad <- which(abs(x) > most)
  infinite <- is.infinite(x[[bad[[1L]]]])
  abort(
    c(
      paste0(
        "Column `", path, "` holds ", if (infinite) "an infinite " else "a ", what,
        if (!infinite) " beyond those that Iceberg can store", in_row(path, bad[[1L]]),
        if (infinite) ", and Iceberg has none", "."
      ),
      i = if (infinite) "For a period without an end, use NA."
    ),
    call = call
  )
}

#' Refuse an `hms` value that Iceberg's `time` cannot hold: it is a time of day
#' @noRd
check_time_of_day <- function(secs, path, call) {
  bad <- if (!all_between(secs, 0, 86399.99)) which(secs < 0 | secs >= 86400)
  if (length(bad)) {
    first <- secs[[bad[[1L]]]]
    abort(
      c(
        paste0(
          "Column `", path, "` holds ", length(bad), " value(s) outside a day, such as ",
          format(first, digits = 15), " seconds", in_row(path, bad[[1L]]), "."
        ),
        i = "Iceberg's `time` is a time of day, from 00:00:00 to 23:59:59.999999."
      ),
      call = call
    )
  }
  invisible(NULL)
}

#' Whether no number is outside `low` and `high`, between which 0 is
#'
#' `x < low | x > high` makes three more vectors as long as `x`.
#' @noRd
all_between <- function(x, low, high) {
  min(x, 0, na.rm = TRUE) >= low && max(x, 0, na.rm = TRUE) <= high
}

#' Where a value is. Inside a list, its position is not a row
#' @noRd
in_row <- function(path, i) {
  if (grepl("[.]element([.]|$)", path)) "" else paste0(" (row ", i, ")")
}

#' The Arrow schema of a data frame's columns
#' @noRd
data_schema <- function(x, call = rlang::caller_env()) {
  schema <- nanoarrow::na_struct(each_column(x, "", call, column_schema))
  untyped <- untyped_columns(schema)
  if (length(untyped)) {
    abort(
      c(
        paste0("The type of column `", untyped[[1L]], "` is not known: it holds nothing but NULL."),
        i = "Say what it would hold: vctrs::list_of(.ptype = character()), or NA_character_ for a plain column."
      ),
      call = call
    )
  }
  schema
}

#' The columns whose Arrow type is that of a column with nothing in it
#' @noRd
untyped_columns <- function(schema, path = "") {
  # Asked for once, since `$` makes an object of each column every time.
  in_list <- identical(schema$format, "+l")
  unlist(lapply(schema$children, function(child) {
    format <- child$format
    untyped <- identical(format, "n")
    if (!untyped && !startsWith(format, "+")) {
      return(NULL)
    }
    if (!in_list) {
      path <- if (nzchar(path)) paste0(path, ".", child$name) else child$name
    }
    if (untyped) path else untyped_columns(child, path)
  }), use.names = FALSE)
}

#' An Arrow schema, in whichever package's form, or `NULL` for something else
#' @noRd
as_arrow_schema <- function(x) {
  if (inherits(x, "nanoarrow_schema")) {
    x
  } else if (inherits(x, "Schema")) {
    # The arrow package's.
    nanoarrow::as_nanoarrow_schema(x)
  }
}

#' Export an R object's schema so Rust can read it
#'
#' Returns the nanoarrow schema alongside its address. The schema object must
#' stay alive for as long as Rust holds the address, so it is returned rather
#' than left to the garbage collector.
#' @noRd
export_schema <- function(x, call = rlang::caller_env()) {
  schema <- as_arrow_schema(x)
  if (is.null(schema)) {
    schema <- data_schema(x, call)
  }
  list(schema = schema, addr = ptr_addr(schema))
}

#' Data as an Arrow stream
#' @noRd
as_stream <- function(x, call = rlang::caller_env()) {
  if (is.data.frame(x)) {
    columns <- each_column(x, "", call, column_array)
    return(nanoarrow::basic_array_stream(list(struct_array(columns, .row_names_info(x, 2L)))))
  }
  what <- if (is.null(x)) {
    "NULL"
  } else if (is.function(x)) {
    "a function"
  } else if (!is.object(x) && is.list(x)) {
    "a list"
  } else if (!is.object(x) && (is.atomic(x) || is.language(x))) {
    if (is.array(x)) "a matrix" else paste("of type", typeof(x))
  }
  refuse <- function(what, ...) {
    abort(
      c(
        paste0("`data` is ", what, ", and rows come from a data frame or an Arrow stream."),
        ...,
        i = "Convert it first, for example with as.data.frame()."
      ),
      call = call
    )
  }
  if (!is.null(what)) {
    refuse(what)
  }
  if (inherits(x, "icebergr_scan")) {
    # Rust reads it here, on R's thread, so R can evaluate conditions as it goes.
    return(scan_stream(check_scan(x), for_r = FALSE))
  }
  stream <- tryCatch(nanoarrow::as_nanoarrow_array_stream(x), error = identity)
  if (inherits(stream, "error")) {
    # Its own errors say why; that an object is of no class nanoarrow knows, it says by
    # asking for the arrow package.
    if (inherits(stream, "icebergr_error")) stop(stream)
    refuse(paste("of class", paste(class(x), collapse = "/")), i = conditionMessage(stream))
  }
  stream
}

#' Export data as an Arrow stream Rust can consume
#' @noRd
export_stream <- function(x, call = rlang::caller_env()) {
  stream <- as_stream(x, call)
  list(stream = stream, addr = ptr_addr(stream))
}
