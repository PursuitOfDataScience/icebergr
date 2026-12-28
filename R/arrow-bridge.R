# The Arrow interchange layer, R side: the stream itself, and reading from it. What R
# writes to one is in columns.R.
#
# Data moves between Rust and R as an ArrowArrayStream through the Arrow C stream
# interface. R allocates the stream struct, hands Rust its address, and Rust
# either fills it (reads) or drains it (writes). Nothing is serialised in
# between.
#
# Addresses are passed as character, not numeric: an R double carries 53 bits of
# integer precision and a pointer is 64 bits wide.

#' Allocate an empty Arrow array stream and return it with its address
#' @noRd
new_stream <- function() {
  stream <- nanoarrow::nanoarrow_allocate_array_stream()
  list(stream = stream, addr = ptr_addr(stream))
}

#' @noRd
ptr_addr <- function(x) {
  format(nanoarrow::nanoarrow_pointer_addr_chr(x))
}

#' What a scan's columns become in R
#'
#' nanoarrow's own choice, with three changes, at every depth. A `long` becomes an
#' `integer64`: a double, which it is otherwise, is exact to 2^53 only, and an id past
#' that came back as its neighbour. A `decimal` becomes text when that is asked for. And
#' a `timestamptz` is labelled with R's name for UTC, not with iceberg-rust's `+00:00`,
#' which no comparison with an ordinary `POSIXct` takes for the same zone.
#'
#' `NULL` leaves the choice to nanoarrow, for a schema it has no prototype for.
#' @noRd
collect_ptype <- function(schema, decimal = "double") {
  ptype <- tryCatch(nanoarrow::infer_nanoarrow_ptype(schema), error = function(e) {
    if (inherits(e, "packageNotFoundError")) {
      # hms, which is only suggested.
      rlang::check_installed(e$package, reason = "to read a column of type `time`.", call = user_call())
    }
    NULL
  })
  if (!is.null(ptype)) retype(ptype, schema, decimal)
}

#' The names for UTC that iceberg-rust, other engines and Arrow's libraries use
#' @noRd
utc_synonyms <- c("+00:00", "+0000", "Z", "z", "GMT", "Etc/UTC", "UTC+0", "utc")

#' @noRd
retype <- function(ptype, schema, decimal) {
  # The Arrow C data interface's format strings: "l" is int64, "d:9,2" a decimal,
  # "tsu:UTC" a timestamp, and "+s", "+l" and "+m" are structs, lists and maps.
  format <- schema$format
  if (identical(format, "l")) {
    if (has_integer64()) bit64::integer64() else ptype
  } else if (startsWith(format, "d:")) {
    if (decimal == "character") character() else ptype
  } else if (startsWith(format, "ts")) {
    if (sub("^ts.:", "", format) %in% utc_synonyms) .POSIXct(double(), tz = "UTC") else ptype
  } else if (is.data.frame(ptype)) {
    # Asked for once, since that makes an object of each of them.
    children <- schema$children
    if (length(ptype) != length(children)) {
      return(ptype)
    }
    columns <- .mapply(retype, list(ptype, children), list(decimal = decimal))
    attributes(columns) <- attributes(ptype)
    columns
  } else if (inherits(ptype, "vctrs_list_of") && length(schema$children) == 1L) {
    attr(ptype, "ptype") <- retype(attr(ptype, "ptype"), schema$children[[1L]], decimal)
    ptype
  } else {
    ptype
  }
}

#' bit64 is only suggested. Without it a `long` stays the double that nanoarrow makes
#' @noRd
has_integer64 <- function() requireNamespace("bit64", quietly = TRUE)

#' Decimal columns, at any depth, whose precision a double cannot hold, as
#' "path (precision)" labels
#' @noRd
decimal_columns <- function(schema, prefix = "") {
  out <- character()
  for (child in schema$children) {
    format <- child$format
    if (startsWith(format, "d:")) {
      precision <- as.integer(strsplit(sub("^d:", "", format), ",")[[1L]][[1L]])
      if (!is.na(precision) && precision > 15L) {
        out <- c(out, paste0(prefix, child$name, " (decimal ", precision, ")"))
      }
    } else if (startsWith(format, "+")) {
      # Structs, lists and maps.
      out <- c(out, decimal_columns(child, paste0(prefix, child$name, ".")))
    }
  }
  out
}

#' Say, once per column and session, that a wide decimal became a double
#' @noRd
note_decimal_precision <- function(schema, decimal) {
  if (decimal != "double") {
    return(invisible(NULL))
  }
  new <- setdiff(decimal_columns(schema), the$decimal_noted)
  if (!length(new)) {
    return(invisible(NULL))
  }
  the$decimal_noted <- c(the$decimal_noted, new)
  rlang::inform(c(
    paste0(
      "Decimal column(s) ", paste(new, collapse = ", "),
      " read as double, which keeps about 15 significant digits."
    ),
    i = "Use `decimal = \"character\"`, or options(icebergr.decimal = \"character\"), for exact values."
  ))
}

#' Convert one batch into a tibble, and let go of the batch
#'
#' Text stays where Arrow has it until it is used, and nanoarrow moves it out of the batch,
#' which gets a reference to it instead. Any other column is a copy. The batch has to go here,
#' and not when R collects its garbage: what it refers to would then be found to be garbage as
#' well, but only by one of the rare collections that look at everything, and a scan of a
#' large table kept hundreds of megabytes of it until then.
#' @noRd
convert_batch <- function(array, ptype) {
  if (is.null(ptype)) {
    return(any_tibble(nanoarrow::convert_array(array)))
  }
  data <- any_tibble(nearest_times(nanoarrow::convert_array(array, to = ptype), ptype))
  nanoarrow::nanoarrow_pointer_release(array)
  data
}

#' The next batch of a stream, or `NULL` after the last
#'
#' A batch is Arrow's memory, and R, which does not know how large it is, would keep hundreds
#' that nothing uses any more before it collected its garbage. After the last one of many, the
#' memory goes back to the system.
#' @noRd
next_batch <- function(stream) {
  if (rs_should_collect_garbage()) {
    gc(full = FALSE)
    the$many_batches <- TRUE
  }
  batch <- read_batches(stream$get_next())
  if (is.null(batch) && isTRUE(the$many_batches)) {
    the$many_batches <- NULL
    gc(full = FALSE)
    rs_release_memory()
  }
  if (!is.null(the$warnings_kept)) give_warnings()
  batch
}

#' A stream that has been read to its end, with its batches in memory
#' @noRd
read_ahead <- function(stream) {
  schema <- stream$get_schema()
  batches <- list()
  while (!is.null(batch <- next_batch(stream))) {
    batches[[length(batches) + 1L]] <- batch
  }
  nanoarrow::basic_array_stream(batches, schema = schema, validate = FALSE)
}

#' All of a scan that has been started, as a tibble
#'
#' Read to its end in Rust, and then converted a few columns at a time. Text of which most
#' values differ comes in one piece, and nanoarrow makes R's strings of that when they are
#' first used; see `rs_reader_collect()` in arrow_bridge.rs.
#' @noRd
collect_scan <- function(reader, decimal = "double") {
  holder <- new_stream()
  all <- rs_reader_collect(reader, holder$addr)
  schema <- holder$stream$get_schema()
  note_decimal_precision(schema, decimal)
  ptype <- collect_ptype(schema, decimal = decimal)
  data <- vector("list", length(schema$children))
  names(data) <- names(schema$children)
  convert <- function(which, joined) {
    holder <- new_stream()
    rs_collected_columns(all$columns, which, joined, holder$addr)
    to <- if (is.null(ptype)) NULL else ptype[which + 1L]
    # nanoarrow converts everything at once if it knows the number of rows.
    size <- if (!joined) all$rows
    columns <- nanoarrow::convert_array_stream(holder$stream, to = to, size = size)
    data[which + 1L] <<- if (is.null(to)) columns else nearest_times(columns, to)
  }
  if (length(all$joined)) {
    convert(all$joined, joined = TRUE)
  }
  for (part in all$parts) {
    convert(part, joined = FALSE)
    if (all$large) {
      # What was converted is garbage now; see `next_batch()`.
      gc(full = FALSE)
      rs_release_memory()
    }
  }
  warn_read_as_na()
  tibble::new_tibble(data, nrow = all$rows)
}

#' Say that a number was read as `NA`, which is how R's integers write their smallest one
#' @noRd
warn_read_as_na <- function(call = rlang::caller_env()) {
  found <- rs_read_as_na()
  # Without bit64, a `long` is a double, and a double has that number.
  keep <- found$type_ == "int" | has_integer64()
  if (!any(keep)) {
    return(invisible(NULL))
  }
  smallest <- c(int = "-2147483648", long = "-9223372036854775808")[found$type_[keep]]
  columns <- encodeString(found$column[keep], quote = "`")
  # One in a list or a map cannot be filtered on.
  whole <- columns[!grepl(".", columns, fixed = TRUE)]
  warn(
    c(
      paste0(columns, " holds the number ", smallest, ", which is `NA` in R.", collapse = "\n"),
      i = if (length(whole)) paste0("The filter is.na(", whole[[1L]], ") finds the rows that have no value at all.")
    ),
    call = call
  )
}

#' A tibble whose columns keep the names they have in the table, `...` too
#' @noRd
any_tibble <- function(x) {
  tibble::as_tibble(x, .name_repair = "minimal")
}

#' Times of day as the numbers nearest to them
#'
#' nanoarrow multiplies microseconds by 1e-6, which no double is, so that three times in
#' ten came back as the number next to the one that was written, and not equal to it.
#' @noRd
nearest_times <- function(x, ptype) {
  if (!holds_times(ptype)) {
    return(x)
  }
  if (inherits(x, "hms")) {
    of <- attributes(x)
    x <- round(as.vector(unclass(x)) * 1e6) / 1e6
    attributes(x) <- of
  } else if (is.data.frame(x)) {
    for (i in seq_along(x)) {
      x[[i]] <- nearest_times(x[[i]], ptype[[i]])
    }
  } else if (is.list(x)) {
    of <- attributes(x)
    x <- lapply(unclass(x), function(e) if (!is.null(e)) nearest_times(e, attr(ptype, "ptype")))
    attributes(x) <- of
  }
  x
}

#' @noRd
holds_times <- function(ptype) {
  inherits(ptype, "hms") ||
    is.data.frame(ptype) && any(vapply(ptype, holds_times, NA)) ||
    inherits(ptype, "vctrs_list_of") && holds_times(attr(ptype, "ptype"))
}
