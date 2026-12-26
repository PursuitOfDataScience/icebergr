# Translating R filter expressions into Iceberg predicates.
#
# `filter = year == 2024 & amount > 100` is walked here and emitted as a small
# JSON tree, which the Rust side turns into an `iceberg::expr::Predicate`.
# iceberg-rust has no expression parser, so this translation is what makes
# predicate pushdown reachable from R at all.
#
# A symbol is treated as a column when it names one in the table schema, and
# otherwise evaluated in the calling environment. That is what lets
# `filter = year == target_year` work with a local `target_year`. The rlang
# pronouns settle the question explicitly when a name could be either:
# `.data$year` is always the column and `.env$year` always the local value, and
# `!!` injects a value or a whole expression built elsewhere.

comparison_ops <- c(
  "==" = "eq", "!=" = "ne",
  "<" = "lt", "<=" = "lte",
  ">" = "gt", ">=" = "gte"
)

# Reversing the operands of an inequality reverses the operator.
flipped_ops <- c(lt = "gt", lte = "gte", gt = "lt", gte = "lte", eq = "eq", ne = "ne")

#' Whether `e` is `.data$name` or `.data[[name]]`
#' @noRd
is_data_pronoun <- function(e) {
  is.call(e) && length(e) == 3L &&
    (identical(e[[1L]], as.name("$")) || identical(e[[1L]], as.name("[["))) &&
    identical(e[[2L]], as.name(".data"))
}

#' The column name a `.data` pronoun names
#'
#' `.data[[var]]` evaluates `var` in the caller's environment, which is how a
#' function takes a column name as a string.
#' @noRd
data_pronoun_name <- function(e, env, call) {
  key <- e[[3L]]
  if (identical(e[[1L]], as.name("$"))) {
    return(as.character(key))
  }
  if (!is.character(key)) {
    key <- eval_literal(key, env, call)
  }
  if (!is.character(key) || length(key) != 1L || is.na(key)) {
    abort("`.data[[...]]` must name one column as a string.", call = call)
  }
  key
}

#' The table column a symbol or `.data` pronoun names, or NULL
#'
#' Returns the column's spelling *as the table has it*, which is what makes
#' `case_sensitive = FALSE` work: `iceberg-rust` binds the snapshot-level
#' predicate case-sensitively regardless of the scan's own setting, so a
#' differently-cased name has to be resolved here rather than left to it.
#' @noRd
column_ref <- function(e, columns, case_sensitive = TRUE,
                       call = rlang::caller_env(), env = emptyenv()) {
  if (is_data_pronoun(e)) {
    name <- data_pronoun_name(e, env, call)
    hit <- column_index(name, columns, case_sensitive, call = call)
    if (is.na(hit)) {
      unsupported_filter(
        paste0(encodeString(paste0(".data$", name), quote = "`"), " names no column of the table"),
        call,
        hint = paste0("Columns are: ", paste(columns, collapse = ", "), ".")
      )
    }
    return(columns[[hit]])
  }
  if (!is.symbol(e)) {
    return(NULL)
  }
  hit <- column_index(as.character(e), columns, case_sensitive, call = call)
  if (is.na(hit)) NULL else columns[[hit]]
}

#' @noRd
unsupported_filter <- function(what, call, hint = NULL) {
  abort(
    c(
      paste0("Cannot push this filter down to Iceberg: ", what, "."),
      i = hint,
      i = paste(
        "Supported: ==, !=, <, <=, >, >=, &, |, !, %in%, is.na(), is.nan(),",
        "startsWith(), a boolean column on its own, and the .data and .env pronouns."
      ),
      i = "Anything else can be applied in R after icebergr_collect()."
    ),
    class = c("icebergr_unsupported_filter", "icebergr_error"),
    call = call
  )
}

#' The variables an expression reads, in the order they appear
#'
#' The field of `x$field` and the slot of `x@slot` are names rather than
#' variables, so they are left out, and so is a function name in call position,
#' which R looks up as a function rather than as data.
#' @noRd
expression_vars <- function(e) {
  if (is.symbol(e)) {
    name <- as.character(e)
    return(if (nzchar(name)) name else character())
  }
  if (!is.call(e)) {
    return(character())
  }
  parts <- as.list(e)
  fn <- parts[[1L]]
  args <- parts[-1L]
  # `.env$x` and `.data$x` are pronouns, not variables: `.env` says the name is
  # a local value, and `.data` is handled as a column by data_pronoun_columns().
  pronoun <- (identical(fn, as.name("$")) || identical(fn, as.name("[["))) &&
    length(args) >= 1L &&
    (identical(args[[1L]], as.name(".env")) || identical(args[[1L]], as.name(".data")))
  if (pronoun) {
    return(if (identical(fn, as.name("[["))) {
      unique(unlist(lapply(args[-1L], expression_vars), use.names = FALSE))
    } else {
      character()
    })
  }
  if (identical(fn, as.name("$")) || identical(fn, as.name("@"))) {
    args <- args[1L]
  }
  # A call in function position, as in `f(x)(y)`, does read variables.
  from_fn <- if (is.call(fn)) expression_vars(fn) else character()
  unique(c(from_fn, unlist(lapply(args, expression_vars), use.names = FALSE)))
}

#' The table columns a value expression names
#'
#' A value is evaluated in the caller's environment, but a name that is a column
#' of the table is a column wherever it appears in the filter: that is the rule
#' the documentation states, and the one that makes a bare name mean anything.
#' Evaluating such a name anyway compared the column against whatever a local
#' variable of the same name happened to hold: `a > b` with a local `b` read as
#' `a > <local b>`, silently, with no sign that column `b` had been ignored. With
#' no such variable it failed with "object not found" beside advice saying the
#' name was not a column when it was one.
#' @noRd
value_columns <- function(e, columns, case_sensitive = TRUE, env = emptyenv(),
                          call = rlang::caller_env()) {
  pronouns <- data_pronoun_columns(e, env, call)
  vars <- expression_vars(e)
  if (!length(vars)) {
    return(pronouns)
  }
  hit <- if (case_sensitive) {
    vars %in% columns
  } else {
    tolower(vars) %in% tolower(columns)
  }
  unique(c(pronouns, vars[hit]))
}

#' Every column a `.data` pronoun names anywhere in `e`
#' @noRd
data_pronoun_columns <- function(e, env, call) {
  if (is_data_pronoun(e)) {
    return(data_pronoun_name(e, env, call))
  }
  if (!is.call(e)) {
    return(character())
  }
  unique(unlist(lapply(as.list(e), data_pronoun_columns, env = env, call = call), use.names = FALSE))
}

#' @noRd
eval_literal <- function(e, env, call) {
  value <- tryCatch(
    # eval_tidy over an empty data mask rather than eval, so the `.env` pronoun
    # and an injected quosure resolve the way they do anywhere else in the
    # tidyverse. The mask holds no columns: a column on the value side has
    # already been refused by value_columns().
    rlang::eval_tidy(e, data = list(), env = env),
    error = function(err) {
      abort(
        c(
          paste0(
            "Could not evaluate ", encodeString(deparse1(e), quote = "`"),
            " in the filter."
          ),
          x = conditionMessage(err),
          i = "A bare name is read as a column only if the table has a column of that name."
        ),
        call = call
      )
    }
  )
  value
}

#' @noRd
translate_filter <- function(e, columns, env, case_sensitive = TRUE,
                             call = rlang::caller_env(), booleans = character()) {
  recurse <- function(x) translate_filter(x, columns, env, case_sensitive, call, booleans)
  as_column <- function(x) column_ref(x, columns, case_sensitive, call = call, env = env)

  # An injected quosure (`!!q` where q came from enquo() elsewhere) carries its
  # own environment, which is where its names have to be looked up.
  if (rlang::is_quosure(e)) {
    return(translate_filter(
      rlang::quo_get_expr(e), columns, rlang::quo_get_env(e),
      case_sensitive, call, booleans
    ))
  }

  # The value side of a comparison, evaluated in the caller's environment
  # unless it names a column, which no evaluation can turn into a value. See
  # value_columns() for what reading such a name as a local variable did.
  literal <- function(x, whole) {
    named <- value_columns(x, columns, case_sensitive, env = env, call = call)
    if (length(named)) {
      unsupported_filter(
        paste0(
          encodeString(named[[1L]], quote = "`"), " in ",
          encodeString(deparse1(whole), quote = "`"),
          " is a column of the table, and an Iceberg predicate compares a column ",
          "with a value, never with another column"
        ),
        call,
        hint = paste(
          "To use a local variable of that name, give it one the table does not",
          "have first."
        )
      )
    }
    eval_literal(x, env, call)
  }

  # A literal TRUE/FALSE is a legitimate, if unusual, filter.
  if (is.logical(e) && length(e) == 1L && !is.na(e)) {
    return(list(op = if (e) "always_true" else "always_false"))
  }

  if (is.symbol(e) || is_data_pronoun(e)) {
    column <- as_column(e)
    # A boolean column on its own means "where it is TRUE", as it does in R,
    # where filtering on a logical vector keeps the TRUE rows and drops both
    # the FALSE and the NA ones; `x == TRUE` keeps exactly those.
    if (!is.null(column) && column %in% booleans) {
      return(list(op = "eq", col = column, value = TRUE))
    }
    name <- encodeString(if (is.symbol(e)) as.character(e) else deparse1(e), quote = "`")
    if (!is.null(column)) {
      unsupported_filter(
        paste0(
          name, " is not a comparison, and only a boolean column can stand on its own; write ",
          "a comparison such as ", encodeString(paste0(column, " > 0"), quote = "`")
        ),
        call
      )
    }
    if (is_data_pronoun(e)) {
      unsupported_filter(paste0(name, " names no column of the table"), call)
    }
    # Not a column, so most likely a filter built elsewhere and held in a
    # variable. `filter` is captured unevaluated, so the variable's name is all
    # that arrives, and the boolean-column advice above does not apply to it.
    unsupported_filter(
      paste0(name, " is not a column of the table, and a filter has to be a comparison"),
      call,
      hint = paste0(
        "`filter` is read unevaluated. To use one built in a variable, pass it ",
        "in: do.call(icebergr_scan, list(tbl, filter = ", as.character(e), "))."
      )
    )
  }

  if (!is.call(e)) {
    unsupported_filter(paste0(encodeString(deparse1(e), quote = "`"), " is not an expression"), call)
  }

  fn <- deparse1(e[[1L]])

  # `is.na()` and `startsWith("a")` parse perfectly well, so the argument count
  # has to be checked before indexing into the call. Without this the report is
  # "subscript out of bounds", which says nothing about the filter.
  #
  # The binary operators are here too. They cannot be written short in infix
  # form, but the prefix spelling parses -- `` `>`(id) `` and `` `&`(id > 1) ``
  # are both valid calls -- and each reached an `e[[3L]]` that was not there.
  arity <- c(
    "(" = 2L, "!" = 2L, "is.na" = 2L, "is.nan" = 2L, "startsWith" = 3L,
    "&" = 3L, "&&" = 3L, "|" = 3L, "||" = 3L, "%in%" = 3L,
    "==" = 3L, "!=" = 3L, "<" = 3L, "<=" = 3L, ">" = 3L, ">=" = 3L
  )
  if (fn %in% names(arity) && length(e) != arity[[fn]]) {
    # Named by the function rather than by deparse1(e): R deparses an operator
    # call that is short of an operand by running the pieces together, so
    # `` `>`(id) `` comes out as ">id", which reads like a typo in the message
    # rather than a description of one in the filter.
    unsupported_filter(
      paste0(
        encodeString(fn, quote = "`"), " takes ", arity[[fn]] - 1L,
        " argument(s), not ", length(e) - 1L
      ),
      call
    )
  }

  # Parentheses carry no meaning once we have the parse tree.
  if (fn == "(") {
    return(recurse(e[[2L]]))
  }

  if (fn %in% c("&", "&&")) {
    return(list(op = "and", args = list(recurse(e[[2L]]), recurse(e[[3L]]))))
  }

  if (fn %in% c("|", "||")) {
    return(list(op = "or", args = list(recurse(e[[2L]]), recurse(e[[3L]]))))
  }

  if (fn == "!") {
    inner <- e[[2L]]
    # `!flag` on a boolean column keeps the FALSE rows, as in R; the NA rows are
    # dropped either way.
    flag <- if (is.symbol(inner) || is_data_pronoun(inner)) as_column(inner)
    if (!is.null(flag) && flag %in% booleans) {
      return(list(op = "eq", col = flag, value = FALSE))
    }
    # !is.na(x) is common enough to deserve the direct is_not_null predicate
    # rather than a negated is_null.
    if (is.call(inner) && length(inner) == 2L) {
      inner_fn <- deparse1(inner[[1L]])
      column <- as_column(inner[[2L]])
      if (!is.null(column) && inner_fn == "is.na") {
        return(list(op = "is_not_null", col = column))
      }
      if (!is.null(column) && inner_fn == "is.nan") {
        return(list(op = "is_not_nan", col = column))
      }
    }
    return(list(op = "not", arg = recurse(inner)))
  }

  if (fn == "is.na") {
    column <- as_column(e[[2L]])
    if (is.null(column)) {
      unsupported_filter("is.na() must be applied to a column of the table", call)
    }
    return(list(op = "is_null", col = column))
  }

  if (fn == "is.nan") {
    column <- as_column(e[[2L]])
    if (is.null(column)) {
      unsupported_filter("is.nan() must be applied to a column of the table", call)
    }
    return(list(op = "is_nan", col = column))
  }

  if (fn == "startsWith") {
    column <- as_column(e[[2L]])
    if (is.null(column)) {
      unsupported_filter("startsWith() must be applied to a column of the table", call)
    }
    prefix <- literal(e[[3L]], e)
    if (!is.character(prefix) || length(prefix) != 1L) {
      unsupported_filter("the prefix in startsWith() must be a single string", call)
    }
    return(list(op = "starts_with", col = column, value = prefix))
  }

  if (fn == "%in%") {
    column <- as_column(e[[2L]])
    if (is.null(column)) {
      unsupported_filter("the left side of %in% must be a column of the table", call)
    }
    values <- literal(e[[3L]], e)
    if (anyNA(values)) {
      # anyNA() is TRUE for NaN as well, and the advice differs: is.na() on a
      # float column tests for null, not for NaN.
      nan <- is.double(values) && is.null(attr(values, "class")) &&
        any(is.nan(values))
      abort(
        if (nan) {
          c(
            "`%in%` with NaN cannot be pushed down.",
            i = "Iceberg set predicates have no NaN member; combine with is.nan() instead."
          )
        } else {
          c(
            "`%in%` with NA cannot be pushed down.",
            i = "Iceberg set predicates have no NA member; combine with is.na() instead."
          )
        },
        call = call
      )
    }
    return(list(op = "in", col = column, values = as.list(values)))
  }

  if (fn %in% names(comparison_ops)) {
    op <- comparison_ops[[fn]]
    lhs <- e[[2L]]
    rhs <- e[[3L]]

    column <- as_column(lhs)
    if (!is.null(column)) {
      value <- literal(rhs, e)
    } else if (!is.null(column <- as_column(rhs))) {
      value <- literal(lhs, e)
      op <- flipped_ops[[op]]
    } else {
      unsupported_filter(
        paste0(
          "neither side of ", encodeString(deparse1(e), quote = "`"),
          " names a column of the table. Columns are: ",
          paste(columns, collapse = ", ")
        ),
        call
      )
    }

    # A blob of one is one value of bytes, and so is a raw vector, whatever
    # its length.
    if (inherits(value, "blob") && length(value) == 1L) {
      value <- value[[1L]]
    }
    if (!is.raw(value) && length(value) != 1L) {
      unsupported_filter(
        paste0(
          "comparing ", encodeString(column, quote = "`"), " against ",
          length(value), " values; use %in% for a set"
        ),
        call
      )
    }
    return(list(op = op, col = column, value = value))
  }

  unsupported_filter(paste0(encodeString(fn, quote = "`"), " is not supported"), call)
}

# ---- minimal JSON writer -----------------------------------------------------
# The predicate tree is a small closed structure, so serialising it by hand is
# cheaper than taking a dependency on a JSON package.

#' @noRd
json_string <- function(x) {
  x <- enc2utf8(as.character(x))
  x <- gsub("\\", "\\\\", x, fixed = TRUE)
  x <- gsub('"', '\\"', x, fixed = TRUE)
  x <- gsub("\b", "\\b", x, fixed = TRUE)
  x <- gsub("\f", "\\f", x, fixed = TRUE)
  x <- gsub("\n", "\\n", x, fixed = TRUE)
  x <- gsub("\r", "\\r", x, fixed = TRUE)
  x <- gsub("\t", "\\t", x, fixed = TRUE)
  # JSON forbids any unescaped C0 control character, not just the five that have
  # a short form. A stray one would otherwise produce a document the Rust side
  # cannot parse, surfacing as an unhelpful "could not read the filter
  # expression". Matched literally rather than with [[:cntrl:]], which is
  # locale-dependent and also covers DEL and the C1 range, neither of which JSON
  # requires escaping.
  for (cp in setdiff(1:31, c(8L, 9L, 10L, 12L, 13L))) {
    ch <- intToUtf8(cp)
    # na.rm: grepl() is NA for an NA element, and `if (NA)` is an error. NA never
    # reaches here today -- json_scalar() rejects it first, and op and col are
    # never NA -- but this helper should not be the thing that breaks if it ever
    # does.
    if (any(grepl(ch, x, fixed = TRUE), na.rm = TRUE)) {
      x <- gsub(ch, sprintf("\\u%04x", cp), x, fixed = TRUE)
    }
  }
  paste0('"', x, '"')
}

#' An instant as ISO-8601 in UTC, to the nearest microsecond
#'
#' Normalised to UTC and marked with `Z`, so there is no ambiguity about which
#' zone the comparison happens in.
#'
#' Rounded rather than formatted with `%OS6`, which *truncates*. A `POSIXct` is
#' a double of seconds, and the double nearest a microsecond timestamp is as
#' often just below it as just above, so truncation sent `...00.009689` for an
#' instant stored as `...00.009690`. A timestamp read back out of a table then
#' failed to match itself: `ts == x` found no row for 83% of the values
#' measured, and `>=` or `<` moved the boundary by a microsecond.
#'
#' Through `as.POSIXct(v)` with no `tz`, so that a `POSIXlt` (which is what
#' `strptime()` returns) is read in its own zone. `as.POSIXct(v, tz = "UTC")`
#' instead reinterprets its wall-clock fields *as* UTC, and moved
#' `strptime("2024-06-01 09:00", tz = "America/New_York")` by four hours.
#' @noRd
iso_utc <- function(v) {
  micros <- round(as.numeric(as.POSIXct(v)) * 1e6)
  whole <- floor(micros / 1e6)
  paste0(
    format(.POSIXct(whole, tz = "UTC"), "%Y-%m-%dT%H:%M:%S", tz = "UTC"),
    sprintf(".%06.0fZ", micros - whole * 1e6)
  )
}

#' @noRd
json_scalar <- function(v, call = rlang::caller_env()) {
  # Bytes, for a binary, fixed or uuid column: a raw vector is one value.
  if (is.raw(v)) {
    return(paste0('{"bytes":"', paste(format(v), collapse = ""), '"}'))
  }
  if (length(v) != 1L) {
    abort("Internal error: expected a scalar filter value.", call = call)
  }
  # NaN and Inf are only meaningful for a plain double. bit64::integer64 is also
  # a double underneath, and the int64 bit pattern of a large value can look like
  # NaN, so classed values must not be tested this way.
  bare_double <- is.double(v) && is.null(attr(v, "class"))
  if (bare_double && is.nan(v)) {
    abort(
      c(
        "A filter compared a column against NaN.",
        i = "Use is.nan(column) or !is.nan(column) to test for NaN."
      ),
      call = call
    )
  }
  if (is.na(v)) {
    abort(
      c(
        "A filter compared a column against NA.",
        i = "Use is.na(column) or !is.na(column) to test for nulls."
      ),
      call = call
    )
  }
  # JSON has no token for an infinity, so letting one through would emit a
  # document the Rust side cannot parse. A Date or a POSIXct can be infinite
  # too, and format() spells that "Inf", which reached iceberg-rust as a date
  # to parse and came back as "Can't parse date from string: Inf".
  infinite <- if (bare_double) {
    is.infinite(v)
  } else if (inherits(v, "Date") || inherits(v, "POSIXt")) {
    is.infinite(as.numeric(v))
  } else {
    FALSE
  }
  if (infinite) {
    abort(
      c(
        "A filter compared a column against an infinite value.",
        i = "An Iceberg literal cannot be infinite, so it cannot be pushed down.",
        i = "Drop the bound, or apply it in R after icebergr_collect()."
      ),
      call = call
    )
  }

  if (inherits(v, "Date")) {
    return(json_string(format(v, "%Y-%m-%d")))
  }
  if (inherits(v, "hms")) {
    # A time of day as Iceberg spells one, to the microsecond.
    micros <- round(as.numeric(v, units = "secs") * 1e6)
    if (micros < 0 || micros >= 86400e6) {
      abort("A filter compared a time column against a value outside a day.", call = call)
    }
    secs <- micros %/% 1e6
    return(json_string(sprintf(
      "%02d:%02d:%02d.%06d",
      as.integer(secs %/% 3600), as.integer(secs %% 3600 %/% 60),
      as.integer(secs %% 60), as.integer(micros %% 1e6)
    )))
  }
  if (inherits(v, "POSIXt")) {
    return(json_string(iso_utc(v)))
  }
  if (inherits(v, "integer64")) {
    # As a digit string: an int64 beyond 2^53 cannot survive as a JSON number.
    return(json_string(format(v, scientific = FALSE)))
  }
  if (is.factor(v)) {
    return(json_string(as.character(v)))
  }
  if (is.logical(v)) {
    return(if (v) "true" else "false")
  }
  if (is.character(v)) {
    return(json_string(v))
  }
  if (is.numeric(v)) {
    if (is.integer(v)) {
      return(format(v, scientific = FALSE))
    }
    if (v == trunc(v) && abs(v) <= 2^53) {
      return(format(v, scientific = FALSE, trim = TRUE))
    }
    return(format(v, digits = 17, scientific = FALSE, trim = TRUE))
  }

  abort(
    paste0("Filter values of class ", class(v)[[1L]], " are not supported."),
    call = call
  )
}

#' @noRd
filter_to_json <- function(node) {
  op <- node$op

  if (op %in% c("always_true", "always_false")) {
    return(paste0('{"op":', json_string(op), "}"))
  }

  if (op %in% c("and", "or")) {
    args <- vapply(node$args, filter_to_json, character(1))
    return(paste0('{"op":', json_string(op), ',"args":[', paste(args, collapse = ","), "]}"))
  }

  if (op == "not") {
    return(paste0('{"op":"not","arg":', filter_to_json(node$arg), "}"))
  }

  if (op %in% c("is_null", "is_not_null", "is_nan", "is_not_nan")) {
    return(paste0('{"op":', json_string(op), ',"col":', json_string(node$col), "}"))
  }

  if (op %in% c("in", "not_in")) {
    values <- vapply(node$values, json_scalar, character(1))
    return(paste0(
      '{"op":', json_string(op), ',"col":', json_string(node$col),
      ',"values":[', paste(values, collapse = ","), "]}"
    ))
  }

  paste0(
    '{"op":', json_string(op), ',"col":', json_string(node$col),
    ',"value":', json_scalar(node$value), "}"
  )
}
