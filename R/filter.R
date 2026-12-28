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
#
# What has no translation raises an `icebergr_unsupported_filter`. A scan with
# `unsupported = "local"` catches that and lets R evaluate the condition on the
# rows that are read; see conditions.R.

comparison_ops <- c(
  "==" = "eq", "!=" = "ne",
  "<" = "lt", "<=" = "lte",
  ">" = "gt", ">=" = "gte"
)

# Reversing the operands of an inequality reverses the operator.
flipped_ops <- c(lt = "gt", lte = "gte", gt = "lt", gte = "lte", eq = "eq", ne = "ne")

#' What a filter can name, and how it is to be read
#'
#' @param columns What `read_schema()` says of the columns, or their names alone. If the
#'   filter has other names for them than the table, those are `name`, and the table's are
#'   `real`.
#' @param otherwise What to do about a condition that has no translation: a line for the
#'   error.
#' @return A list, which the functions here call `of`.
#' @noRd
filter_columns <- function(columns, case_sensitive = TRUE, otherwise = NULL,
                           call = rlang::caller_env()) {
  if (is.character(columns)) {
    columns <- list(name = columns)
  }
  c(columns, list(case_sensitive = case_sensitive, otherwise = otherwise, call = call))
}

#' Whether `e` is a call of `fn` with so many arguments
#' @noRd
is_call_of <- function(e, fn, n) {
  is.call(e) && length(e) == n + 1L && identical(e[[1L]], as.name(fn))
}

#' Whether `e` is `x$name` or `x[[name]]`
#' @noRd
is_element <- function(e) is_call_of(e, "$", 2L) || is_call_of(e, "[[", 2L)

#' Whether `e` is `.data$name` or `.data[[name]]`
#' @noRd
is_data_pronoun <- function(e) is_element(e) && identical(e[[2L]], as.name(".data"))

#' The name in `x$name` or `x[[name]]`
#'
#' `.data[[var]]` evaluates `var` in the caller's environment, which is how a
#' function takes a column name as a string.
#' @noRd
element_name <- function(e, env, call) {
  key <- e[[3L]]
  if (identical(e[[1L]], as.name("$"))) {
    return(as.character(key))
  }
  if (!is.character(key)) {
    key <- eval_literal(key, env, call)
  }
  if (!is.character(key) || length(key) != 1L || is.na(key)) {
    what <- paste0(deparse1(rlang::quo_squash(e[[2L]])), "[[...]]")
    abort(
      paste0(encodeString(what, quote = "`"), " must name one ", if (is_data_pronoun(e)) "column" else "field", " as a string."),
      call = call
    )
  }
  key
}

#' The column of the table that an expression names, or NULL
#'
#' A symbol, a `.data` pronoun, or a field inside a struct column: `place$lat`.
#'
#' Returns the column's spelling *as the table has it*, which is what makes
#' `case_sensitive = FALSE` work: `iceberg-rust` binds the snapshot-level
#' predicate case-sensitively regardless of the scan's own setting, so a
#' differently-cased name has to be resolved here rather than left to it.
#'
#' `{{ col }}` arrives as a quosure inside the expression, and what it names was written
#' where the quosure was made.
#' @return A list of `col`, the whole path for a field, and `type`, which is `NA` if it is
#'   not known.
#' @noRd
column_ref <- function(e, of, env) {
  if (rlang::is_quosure(e)) {
    return(column_ref(rlang::quo_get_expr(e), of, rlang::quo_get_env(e)))
  }
  if (is_call_of(e, "(", 1L)) {
    return(column_ref(e[[2L]], of, env))
  }
  if (is_data_pronoun(e)) {
    return(named_column(element_name(e, env, of$call), of))
  }
  if (is.symbol(e)) {
    hit <- column_index(as.character(e), of$name, of$case_sensitive, call = of$call)
    return(if (!is.na(hit)) column_at(hit, of))
  }
  if (is_element(e)) field_ref(e, of, env)
}

#' @noRd
column_at <- function(i, of) {
  list(
    col = if (is.null(of$real)) of$name[[i]] else of$real[[i]],
    type = if (is.null(of$field_type)) NA_character_ else of$field_type[[i]]
  )
}

#' The column that a `.data` pronoun names, which is one or a mistake
#' @noRd
named_column <- function(name, of) {
  hit <- column_index(name, of$name, of$case_sensitive, call = of$call)
  if (is.na(hit)) {
    unsupported_filter(
      paste0(encodeString(paste0(".data$", name), quote = "`"), " names no column of the table"),
      of,
      hint = paste0("Columns are: ", paste(of$name, collapse = ", "), "."),
      mistake = TRUE
    )
  }
  column_at(hit, of)
}

#' @noRd
field_ref <- function(e, of, env) {
  parent <- column_ref(e[[2L]], of, env)
  # A list or an environment of the caller's.
  if (is.null(parent)) {
    return(NULL)
  }
  if (!is.na(parent$type) && !startsWith(parent$type, "struct<")) {
    unsupported_filter(
      paste0(
        as_written(e), " is a part of a column of type ", parent$type,
        ", and only the fields of a struct can be compared"
      ),
      of
    )
  }
  name <- element_name(e, env, of$call)
  fields <- which(of$inside$parent == parent$col)
  hit <- column_index(name, of$inside$name[fields], of$case_sensitive, call = of$call)
  if (is.na(hit)) {
    unsupported_filter(
      paste0(as_written(e), " names no field of ", encodeString(parent$col, quote = "`")),
      of,
      hint = paste0("Its fields are: ", paste(of$inside$name[fields], collapse = ", "), "."),
      mistake = TRUE
    )
  }
  field <- fields[[hit]]
  list(col = paste0(parent$col, ".", of$inside$name[[field]]), type = of$inside$field_type[[field]])
}

#' Say that a filter, or a part of it, cannot be pushed down
#'
#' @param mistake Whether it makes no sense in R either.
#' @noRd
unsupported_filter <- function(what, of, hint = NULL, mistake = FALSE) {
  abort(
    c(
      paste0("Cannot push this filter down to Iceberg: ", what, "."),
      i = hint,
      i = if (!mistake) {
        paste(
          "Supported: comparing a column with a value, &, |, !, xor(), %in%, between(), is.na(),",
          "is.nan(), is.finite(), is.infinite(), startsWith(), grepl(\"^text\", x), if_any(), if_all()."
        )
      },
      i = if (!mistake) of$otherwise
    ),
    class = "icebergr_unsupported_filter",
    mistake = mistake,
    call = of$call
  )
}

#' The variables an expression reads, in the order they appear
#'
#' The field of `x$field` and the slot of `x@slot` are names rather than
#' variables, so they are left out, and so is a function name in call position,
#' which R looks up as a function rather than as data. The arguments of a function that is
#' defined in the expression are its own.
#' @noRd
expression_vars <- function(e) {
  if (rlang::is_quosure(e)) {
    return(expression_vars(rlang::quo_get_expr(e)))
  }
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
  if (identical(fn, as.name("function"))) {
    own <- names(args[[1L]])
    defaults <- lapply(as.list(args[[1L]]), expression_vars)
    return(setdiff(unlist(c(defaults, expression_vars(args[[2L]])), use.names = FALSE), own))
  }
  # `.env$x` and `.data$x` are pronouns, not variables: `.env` says the name is
  # a local value, and `.data` is handled as a column by data_pronoun_columns().
  pronoun <- is_element(e) &&
    (identical(args[[1L]], as.name(".env")) || identical(args[[1L]], as.name(".data")))
  if (pronoun) {
    return(if (identical(fn, as.name("[["))) expression_vars(args[[2L]]) else character())
  }
  if (identical(fn, as.name("$")) || identical(fn, as.name("@"))) {
    args <- args[1L]
  }
  # A call in function position, as in `f(x)(y)`, does read variables.
  from_fn <- if (is.call(fn) && !is_namespaced(fn)) expression_vars(fn) else character()
  unique(c(from_fn, unlist(lapply(args, expression_vars), use.names = FALSE)))
}

#' Whether `fn` is `package::name`
#' @noRd
is_namespaced <- function(fn) is_call_of(fn, "::", 2L) || is_call_of(fn, ":::", 2L)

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
value_columns <- function(e, of, env = emptyenv()) {
  pronouns <- data_pronoun_columns(e, env, of$call)
  vars <- expression_vars(e)
  if (!length(vars)) {
    return(pronouns)
  }
  hit <- if (of$case_sensitive) {
    vars %in% of$name
  } else {
    tolower(vars) %in% tolower(of$name)
  }
  unique(c(pronouns, vars[hit]))
}

#' Every column a `.data` pronoun names anywhere in `e`
#' @noRd
data_pronoun_columns <- function(e, env, call) {
  if (rlang::is_quosure(e)) {
    return(data_pronoun_columns(rlang::quo_get_expr(e), rlang::quo_get_env(e), call))
  }
  if (is_data_pronoun(e)) {
    return(element_name(e, env, call))
  }
  if (!is.call(e)) {
    return(character())
  }
  unique(unlist(lapply(as.list(e), data_pronoun_columns, env = env, call = call), use.names = FALSE))
}

#' An expression as it was written, for a message: a quosure in it as what it holds
#' @noRd
as_written <- function(e) {
  encodeString(deparse1(rlang::quo_squash(e)), quote = "`")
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
            "Could not evaluate ", as_written(e), " in the filter."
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

#' The value side of a comparison, evaluated in the caller's environment
#'
#' Unless it names a column, which no evaluation can turn into a value. See
#' value_columns() for what reading such a name as a local variable did.
#' @noRd
filter_value <- function(x, whole, of, env) {
  named <- value_columns(x, of, env)
  if (length(named)) {
    unsupported_filter(
      paste0(
        encodeString(named[[1L]], quote = "`"), " in ", as_written(whole),
        " is a column of the table, and an Iceberg predicate compares a column ",
        "with a value, never with another column"
      ),
      of,
      hint = paste(
        "To use a local variable of that name, give it one the table does not",
        "have first, or write `.env$` before it."
      )
    )
  }
  eval_literal(x, env, of$call)
}

# ---- what has another way to say it ------------------------------------------

#' A filter without the functions that say what others can
#'
#' `between()`, `%notin%`, `if_any()` and `if_all()` become what they mean, so that the
#' translation below knows nothing of them, and so that R can evaluate them where neither
#' dplyr nor R 4.6 is there to define them.
#' @noRd
in_plain_terms <- function(e, of, env) {
  if (rlang::is_quosure(e)) {
    inner <- rlang::quo_get_env(e)
    return(rlang::new_quosure(in_plain_terms(rlang::quo_get_expr(e), of, inner), inner))
  }
  if (!is.call(e) || is_element(e) || is_namespaced(e)) {
    return(e)
  }
  fn <- called(e)
  if (fn %in% c("if_any", "if_all")) {
    return(over_columns(e, of, env, if (fn == "if_any") "|" else "&"))
  }
  for (i in seq_along(e)[-1L]) {
    # An argument that is left out, as in `x[, 1]`, is no value to look at.
    if (!rlang::is_missing(e[[i]]) && is.call(e[[i]])) {
      e[[i]] <- in_plain_terms(e[[i]], of, env)
    }
  }
  if (fn == "%notin%" && length(e) == 3L) {
    return(call("!", call("%in%", e[[2L]], e[[3L]])))
  }
  if (fn == "between") {
    args <- arguments(e, c("x", "left", "right"))
    if (!is.null(args)) {
      return(call("&", call(">=", args[[1L]], args[[2L]]), call("<=", args[[1L]], args[[3L]])))
    }
  }
  e
}

#' `if_any(c(a, b), is.na)` as `is.na(a) | is.na(b)`
#' @noRd
over_columns <- function(e, of, env, op) {
  fn <- called(e)
  args <- as.list(e)[-1L]
  at <- match(c(".cols", ".fns"), rlang::names2(args))
  free <- which(!nzchar(rlang::names2(args)))
  if (is.na(at[[1L]]) && length(free)) {
    at[[1L]] <- free[[1L]]
    free <- free[-1L]
  }
  if (is.na(at[[2L]]) && length(free)) {
    at[[2L]] <- free[[1L]]
  }
  if (length(args) > sum(!is.na(at))) {
    unsupported_filter(
      paste0(encodeString(fn, quote = "`"), " takes the columns and one function here, and nothing else"),
      of
    )
  }
  cols <- if (is.na(at[[1L]])) quote(tidyselect::everything()) else args[[at[[1L]]]]
  fns <- if (!is.na(at[[2L]])) args[[at[[2L]]]]
  rlang::check_installed("tidyselect", reason = paste0("to choose the columns of `", fn, "()`."), call = of$call)
  columns <- if (is.null(of$prototype)) {
    stats::setNames(rep(list(logical()), length(of$name)), of$name)
  } else {
    of$prototype()
  }
  chosen <- tidyselect::eval_select(rlang::new_quosure(cols, env), columns, error_call = of$call)
  if (!length(chosen)) {
    # As any() and all() have it for nothing.
    return(op == "&")
  }
  asked <- lapply(names(columns)[chosen], function(column) {
    in_plain_terms(ask_of(as.name(column), fns, fn, of), of, env)
  })
  Reduce(function(a, b) call(op, a, b), asked)
}

#' What `fns`, a function as `if_any()` takes it, asks of one column
#' @noRd
ask_of <- function(column, fns, fn, of) {
  if (is.null(fns)) {
    return(column)
  }
  if (rlang::is_quosure(fns)) {
    asked <- ask_of(column, rlang::quo_get_expr(fns), fn, of)
    return(rlang::new_quosure(asked, rlang::quo_get_env(fns)))
  }
  if (is.symbol(fns) || is_namespaced(fns)) {
    return(as.call(list(fns, column)))
  }
  own <- NULL
  if (is_call_of(fns, "~", 1L)) {
    own <- c(".x", ".")
    body <- fns[[2L]]
  } else if (is.call(fns) && identical(fns[[1L]], as.name("function")) && length(fns[[2L]]) == 1L) {
    own <- names(fns[[2L]])
    body <- fns[[3L]]
    if (is_call_of(body, "{", 1L)) body <- body[[2L]]
  }
  if (is.null(own)) {
    unsupported_filter(
      paste0(
        encodeString(fn, quote = "`"),
        " takes the name of a function, a formula or a function of one argument here, not ",
        as_written(fns)
      ),
      of
    )
  }
  put_in(body, own, column)
}

#' `e` with `by` in the place of the variables called `names`
#' @noRd
put_in <- function(e, names, by) {
  if (is.symbol(e)) {
    return(if (as.character(e) %in% names) by else e)
  }
  if (!is.call(e) || rlang::is_quosure(e)) {
    return(e)
  }
  # In the place of a function R looks for a function, and passes others over.
  from <- if (is.call(e[[1L]])) 1L else 2L
  for (i in seq_along(e)) {
    if (i >= from && !rlang::is_missing(e[[i]]) && !is.null(e[[i]])) {
      e[[i]] <- put_in(e[[i]], names, by)
    }
  }
  e
}

# ---- the translation ---------------------------------------------------------

#' The name of the function that a call is of
#' @noRd
called <- function(e) {
  fn <- e[[1L]]
  # base::is.na(x) and dplyr::between(x, 1, 2) are the functions of these names.
  if (is_namespaced(fn) && as.character(fn[[2L]]) %in% c("base", "dplyr")) {
    fn <- fn[[3L]]
  }
  deparse1(fn)
}

#' The arguments of a call in the order of `names`, or NULL if they are any others
#' @noRd
arguments <- function(e, names) {
  args <- as.list(e)[-1L]
  at <- match(rlang::names2(args), names)
  if (length(args) != length(names) || any(nzchar(rlang::names2(args)) & is.na(at)) ||
    anyDuplicated(at[!is.na(at)]) || any(vapply(args, rlang::is_missing, NA))) {
    return(NULL)
  }
  at[is.na(at)] <- setdiff(seq_along(names), at)
  unname(args[order(at)])
}

#' The arguments of a call, of which there have to be these
#'
#' `is.na()` and `startsWith("a")` parse perfectly well, so the argument count
#' has to be checked before indexing into the call. Without this the report is
#' "subscript out of bounds", which says nothing about the filter.
#'
#' The binary operators come here too. They cannot be written short in infix
#' form, but the prefix spelling parses -- `` `>`(id) `` and `` `&`(id > 1) ``
#' are both valid calls -- and each reached an `e[[3L]]` that was not there.
#' @noRd
takes <- function(e, names, of) {
  args <- arguments(e, names)
  if (is.null(args)) {
    # Named by the function rather than by deparse1(e): R deparses an operator
    # call that is short of an operand by running the pieces together, so
    # `` `>`(id) `` comes out as ">id", which reads like a typo in the message
    # rather than a description of one in the filter.
    unsupported_filter(
      paste0(
        encodeString(called(e), quote = "`"), " takes ", length(names), " argument(s) here",
        if (length(e) - 1L == length(names)) {
          paste0(", ", paste(names, collapse = " and "))
        } else {
          paste0(", not ", length(e) - 1L)
        }
      ),
      of
    )
  }
  args
}

#' The column that a function like `is.na()` is about
#' @noRd
asked_column <- function(x, what, of, env, among = NULL) {
  column <- column_ref(x, of, env)
  if (is.null(column)) {
    unsupported_filter(paste0(what, " must be applied to a column of the table"), of)
  }
  if (!is.na(column$type) && grepl("^(list|map|struct)<|^variant", column$type)) {
    unsupported_filter(
      paste0(
        encodeString(column$col, quote = "`"), " has type ", column$type,
        ", and Iceberg compares single values only"
      ),
      of,
      hint = if (startsWith(column$type, "struct<")) {
        paste0("Name one of its fields, as in ", encodeString(paste0(deparse1(rlang::quo_squash(x)), "$field"), quote = "`"), ".")
      }
    )
  }
  if (!is.null(among) && !is.na(column$type) && !grepl(among, column$type, perl = TRUE)) {
    unsupported_filter(
      paste0(
        "Iceberg has no ", sub("^a ", "", what), " for a column of type ", column$type, ", which ",
        encodeString(column$col, quote = "`"), " is"
      ),
      of
    )
  }
  column
}

# Types as `icebergr_schema()` has them, as patterns. Of a column that holds only nulls, or
# shapes, Iceberg knows no more than whether a value is missing.
comparable_types <- "^(?!unknown|geometry|geography)"
number_types <- "^(boolean|int|long|float|double|decimal|date|time)"

#' Whether a column's numbers can be NaN or infinite; of an unknown type, they can
#' @noRd
is_floating <- function(column) is.na(column$type) || column$type %in% c("float", "double")

#' @noRd
translate_filter <- function(e, columns, env, case_sensitive = TRUE,
                             call = rlang::caller_env()) {
  of <- columns
  if (!is.list(of) || is.null(of$case_sensitive)) {
    of <- filter_columns(columns, case_sensitive, call = call)
  }
  translate(in_plain_terms(e, of, env), of, env)
}

#' @noRd
translate <- function(e, of, env) {
  # An injected quosure (`!!q` where q came from enquo() elsewhere) carries its
  # own environment, which is where its names have to be looked up.
  if (rlang::is_quosure(e)) {
    return(translate(rlang::quo_get_expr(e), of, rlang::quo_get_env(e)))
  }
  # A literal TRUE/FALSE is a legitimate, if unusual, filter.
  if (is.logical(e) && length(e) == 1L && !is.na(e)) {
    return(list(op = if (e) "always_true" else "always_false"))
  }
  if (is.symbol(e) || is_element(e)) {
    return(translate_alone(e, of, env))
  }
  if (!is.call(e)) {
    unsupported_filter(paste0(as_written(e), " is not an expression"), of, mistake = TRUE)
  }
  fn <- called(e)
  if (fn %in% names(comparison_ops)) {
    return(translate_comparison(e, comparison_ops[[fn]], of, env))
  }
  translation <- translations[[fn]]
  if (is.null(translation)) {
    unsupported_filter(paste0(encodeString(fn, quote = "`"), " is not supported"), of)
  }
  translation(e, of, env)
}

#' A name on its own
#'
#' A boolean column on its own means "where it is TRUE", as it does in R,
#' where filtering on a logical vector keeps the TRUE rows and drops both
#' the FALSE and the NA ones; `x == TRUE` keeps exactly those.
#' @noRd
translate_alone <- function(e, of, env) {
  column <- column_ref(e, of, env)
  name <- as_written(e)
  if (!is.null(column)) {
    if (identical(column$type, "boolean")) {
      return(list(op = "eq", col = column$col, value = TRUE))
    }
    unsupported_filter(
      paste0(
        name, " is not a comparison, and only a boolean column can stand on its own; write ",
        "a comparison such as ", encodeString(paste0(deparse1(rlang::quo_squash(e)), " > 0"), quote = "`")
      ),
      of,
      mistake = TRUE
    )
  }
  # Not a column, so most likely a filter built elsewhere and held in a
  # variable. `filter` is captured unevaluated, so the variable's name is all
  # that arrives, and the boolean-column advice above does not apply to it.
  unsupported_filter(
    paste0(name, " is not a column of the table, and a filter has to be a comparison"),
    of,
    hint = paste0(
      "`filter` is read unevaluated. To use one built in a variable, pass it ",
      "in: do.call(icebergr_scan, list(tbl, filter = ", deparse1(e), "))."
    ),
    mistake = TRUE
  )
}

#' @noRd
translate_comparison <- function(e, op, of, env) {
  args <- takes(e, c("e1", "e2"), of)
  side <- 1L
  if (is.null(column_ref(args[[1L]], of, env))) {
    side <- 2L
    op <- flipped_ops[[op]]
    if (is.null(column_ref(args[[2L]], of, env))) {
      named <- value_columns(e, of, env)
      unsupported_filter(
        if (length(named)) {
          paste0(
            as_written(e), " works something out from ", encodeString(named[[1L]], quote = "`"),
            ", and Iceberg compares a column as it is with a value"
          )
        } else {
          paste0(
            "neither side of ", as_written(e), " names a column of the table. Columns are: ",
            paste(of$name, collapse = ", ")
          )
        },
        of,
        mistake = !length(named)
      )
    }
  }
  column <- asked_column(args[[side]], "a comparison", of, env, among = comparable_types)
  value <- filter_value(args[[3L - side]], e, of, env)
  # A blob of one is one value of bytes, and so is a raw vector, whatever
  # its length.
  if (inherits(value, "blob") && length(value) == 1L) {
    value <- value[[1L]]
  }
  if (!is.raw(value) && length(value) != 1L) {
    unsupported_filter(
      paste0(
        "comparing ", encodeString(column$col, quote = "`"), " against ",
        length(value), " values; use %in% for a set"
      ),
      of,
      mistake = TRUE
    )
  }
  list(op = op, col = column$col, value = value)
}

#' `x %in% values`, which finds NA in a set that has it, and NaN likewise
#' @noRd
translate_set <- function(e, of, env) {
  args <- takes(e, c("x", "table"), of)
  if (isTRUE(args[[2L]]) && is.null(column_ref(args[[1L]], of, env))) {
    # Whether a condition is TRUE, and FALSE where it is NA.
    return(list(op = "is_true", arg = translate(args[[1L]], of, env)))
  }
  column <- asked_column(args[[1L]], "%in%", of, env, among = comparable_types)
  values <- filter_value(args[[2L]], e, of, env)
  if (is.data.frame(values) || !(is.atomic(values) || is.list(values))) {
    unsupported_filter(
      paste0("the right side of %in% has to be a vector, not of class ", class(values)[[1L]]),
      of,
      hint = if (is.data.frame(values)) "To look something up in a data frame, name its column: `other$id`.",
      mistake = TRUE
    )
  }
  missing <- is.na(values)
  nan <- is.double(values) && !is.object(values)
  nan <- if (nan) is.nan(values) else logical(length(values))
  values <- values[!missing]
  # A set is often the column of another table, which has each of its values many times. What
  # is the same is for a class to say, and a class of another package may not be loaded.
  if (!is.object(values) || inherits(values, c("Date", "POSIXct", "factor"))) {
    values <- unique(values)
  }
  list(op = "in", col = column$col, values = values, na = any(missing & !nan), nan = any(nan))
}

#' The text that a pattern such as "^abc" asks for at the start, or NULL if it asks for more
#' @noRd
pattern_prefix <- function(pattern) {
  characters <- strsplit(pattern, "", fixed = TRUE)[[1L]]
  if (length(characters) < 2L || characters[[1L]] != "^") {
    return(NULL)
  }
  characters <- characters[-1L]
  special <- characters %in% strsplit("\\^$.|?*+()[]{}", "", fixed = TRUE)[[1L]]
  # Behind a backslash each of them is only itself.
  i <- 1L
  keep <- rep(TRUE, length(characters))
  while (i <= length(characters)) {
    if (special[[i]]) {
      if (characters[[i]] != "\\" || i == length(characters) || !special[[i + 1L]]) {
        return(NULL)
      }
      keep[[i]] <- FALSE
      i <- i + 1L
    }
    i <- i + 1L
  }
  paste(characters[keep], collapse = "")
}

# One for each function that a filter can call, but for the comparisons.
translations <- list(
  # Parentheses carry no meaning once we have the parse tree.
  "(" = function(e, of, env) translate(e[[2L]], of, env),
  "&" = function(e, of, env) translate_both(e, "and", of, env),
  "&&" = function(e, of, env) translate_both(e, "and", of, env),
  "|" = function(e, of, env) translate_both(e, "or", of, env),
  "||" = function(e, of, env) translate_both(e, "or", of, env),
  "xor" = function(e, of, env) {
    args <- lapply(takes(e, c("x", "y"), of), translate, of, env)
    negated <- lapply(args, negate)
    list(op = "or", args = list(
      list(op = "and", args = list(args[[1L]], negated[[2L]])),
      list(op = "and", args = list(negated[[1L]], args[[2L]]))
    ))
  },
  "!" = function(e, of, env) negate(translate(takes(e, "x", of)[[1L]], of, env)),
  "%in%" = function(e, of, env) translate_set(e, of, env),
  "is.na" = function(e, of, env) {
    list(op = "is_null", col = asked_column(takes(e, "x", of)[[1L]], "is.na()", of, env)$col)
  },
  "is.nan" = function(e, of, env) {
    list(op = "is_nan", col = asked_column(takes(e, "x", of)[[1L]], "is.nan()", of, env)$col)
  },
  # Neither is ever NA, and of numbers that cannot be infinite the first asks for a value
  # and the second for nothing.
  "is.finite" = function(e, of, env) {
    column <- asked_column(takes(e, "x", of)[[1L]], "is.finite()", of, env, among = number_types)
    if (!is_floating(column)) {
      return(list(op = "is_not_null", col = column$col))
    }
    within <- list(
      list(op = "gt", col = column$col, value = -Inf),
      list(op = "lt", col = column$col, value = Inf)
    )
    list(op = "is_true", arg = list(op = "and", args = within))
  },
  "is.infinite" = function(e, of, env) {
    column <- asked_column(takes(e, "x", of)[[1L]], "is.infinite()", of, env, among = number_types)
    if (!is_floating(column)) {
      return(list(op = "always_false"))
    }
    list(op = "in", col = column$col, values = c(-Inf, Inf), na = FALSE, nan = FALSE)
  },
  "startsWith" = function(e, of, env) {
    args <- takes(e, c("x", "prefix"), of)
    column <- asked_column(args[[1L]], "startsWith()", of, env, among = "^string$")
    prefix <- filter_value(args[[2L]], e, of, env)
    if (!is.character(prefix) || length(prefix) != 1L) {
      unsupported_filter("the prefix in startsWith() must be a single string", of, mistake = TRUE)
    }
    list(op = "starts_with", col = column$col, value = prefix)
  },
  # Unlike startsWith(), FALSE for a missing value.
  "grepl" = function(e, of, env) {
    # Neither changes what a pattern without anything special in it finds.
    e$perl <- NULL
    e$useBytes <- NULL
    args <- takes(e, c("pattern", "x"), of)
    column <- asked_column(args[[2L]], "grepl()", of, env, among = "^string$")
    pattern <- filter_value(args[[1L]], e, of, env)
    prefix <- if (is.character(pattern) && length(pattern) == 1L && !is.na(pattern)) pattern_prefix(pattern)
    if (is.null(prefix)) {
      unsupported_filter(
        paste0(
          "of patterns Iceberg knows only the start of a text, as in ",
          encodeString("grepl(\"^abc\", x)", quote = "`"), ", and not ", as_written(e)
        ),
        of
      )
    }
    list(op = "is_true", arg = list(op = "starts_with", col = column$col, value = prefix))
  },
  "isTRUE" = function(e, of, env) {
    unsupported_filter(
      paste0(as_written(e), " is one FALSE for a whole column, whatever its rows are"),
      of,
      hint = "A boolean column on its own keeps the rows where it is TRUE, and `!` those where it is FALSE.",
      mistake = TRUE
    )
  }
)
translations$isFALSE <- translations$isTRUE

#' @noRd
translate_both <- function(e, op, of, env) {
  list(op = op, args = lapply(takes(e, c("e1", "e2"), of), translate, of, env))
}

#' The opposite of a condition, in the shortest form that it has
#' @noRd
negate <- function(node) {
  opposite <- c(is_null = "is_not_null", is_nan = "is_not_nan", is_not_null = "is_null", is_not_nan = "is_nan")
  if (node$op %in% names(opposite)) {
    node$op <- opposite[[node$op]]
    return(node)
  }
  # `!flag` on a boolean column keeps the FALSE rows, as in R; the NA rows are
  # dropped either way.
  if (node$op == "eq" && is.logical(node$value) && !is.na(node$value)) {
    node$value <- !node$value
    return(node)
  }
  list(op = "not", arg = node)
}

# ---- minimal JSON writer -----------------------------------------------------
# The predicate tree is a small closed structure, so serialising it by hand is
# cheaper than taking a dependency on a JSON package.

#' @noRd
json_string <- function(x) {
  x <- as.character(x)
  bad <- not_text(x)
  if (length(bad)) {
    abort(
      c(
        paste0(encodeString(x[[bad[[1L]]]], quote = "\""), " is not UTF-8, as text in a table is."),
        i = "Convert it first, for example with iconv(x, \"latin1\", \"UTF-8\")."
      ),
      call = user_call()
    )
  }
  x <- enc2utf8(x)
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
    # reaches here today -- a value that is one is refused first, and op and col are
    # never NA -- but this helper should not be the thing that breaks if it ever
    # does.
    if (any(grepl(ch, x, fixed = TRUE), na.rm = TRUE)) {
      x <- gsub(ch, sprintf("\\u%04x", cp), x, fixed = TRUE)
    }
  }
  paste0('"', x, '"')
}

#' Numbers, to the last digit that tells one from its neighbours
#' @noRd
json_number <- function(x) {
  # Unlike format(), it writes each number by itself, and the decimal point as one whatever
  # `options(OutDec)` says of numbers that are for people.
  sprintf("%.17g", as.numeric(x))
}

#' A value to compare with, as JSON
#' @noRd
json_scalar <- function(v, call = user_call()) {
  if (is.raw(v)) {
    # One value of bytes, for a binary, fixed or uuid column.
    return(json_values(list(v), call))
  }
  if (length(v) != 1L) {
    abort("Internal error: expected a scalar filter value.", call = call)
  }
  # NaN is only meaningful for a plain double. bit64::integer64 is also a double
  # underneath, and the int64 bit pattern of a large value can look like NaN, so
  # classed values must not be tested this way.
  if (is.double(v) && is.null(attr(v, "class")) && is.nan(v)) {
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
  json_values(v, call)
}

#' Values without NA, each in the form that predicate.rs reads
#'
#' A date, a time and a number that JSON has no way to write go as `{"days": "20454.5"}`,
#' with what they are in the key.
#' @noRd
json_values <- function(v, call = user_call()) {
  if (!length(v)) {
    return(character())
  }
  tagged <- function(tag, text) paste0('{"', tag, '":"', text, '"}')
  if (inherits(v, "Date")) {
    # Not always whole: the mean of two dates often lies within a day.
    return(tagged("days", json_number(v)))
  }
  if (inherits(v, "hms")) {
    return(tagged("clock", json_number(round(as.numeric(v, units = "secs") * 1e6))))
  }
  if (inherits(v, "POSIXt")) {
    # To the nearest microsecond, because the double nearest to one is as often just
    # below it as above, and a time read from a table has to find its own row. Through
    # as.POSIXct() without a zone, so that a POSIXlt is read in its own.
    return(tagged("instant", json_number(round(as.numeric(as.POSIXct(v)) * 1e6))))
  }
  if (inherits(v, "integer64")) {
    if (!has_integer64()) {
      abort("Reading a value of class integer64 takes the bit64 package.", call = call)
    }
    # More digits than a JSON number has.
    return(tagged("int64", format(v, scientific = FALSE, trim = TRUE)))
  }
  if (is.factor(v) || is.character(v)) {
    return(json_string(as.character(v)))
  }
  if (is.logical(v)) {
    return(ifelse(v, "true", "false"))
  }
  if (is.numeric(v)) {
    number <- json_number(v)
    return(ifelse(is.finite(v), number, tagged("number", number)))
  }
  if (is.raw(v)) {
    # In a set, each byte is a value.
    v <- as.list(v)
  }
  if (is.list(v)) {
    return(vapply(v, "", FUN = function(one) {
      if (is.raw(one)) tagged("bytes", paste(format(one), collapse = "")) else json_scalar(one, call)
    }))
  }
  abort(
    paste0("Filter values of class ", class(v)[[1L]], " are not supported."),
    call = call
  )
}

#' @noRd
filter_to_json <- function(node) {
  op <- node$op
  object <- function(...) {
    paste0('{"op":', json_string(op), paste0(",", c(...), collapse = ""), "}")
  }
  column <- if (!is.null(node$col)) paste0('"col":', json_string(node$col))
  switch(op,
    always_true = ,
    always_false = paste0('{"op":', json_string(op), "}"),
    and = ,
    or = {
      args <- vapply(node$args, filter_to_json, "")
      object(paste0('"args":[', paste(args, collapse = ","), "]"))
    },
    not = ,
    is_true = object(paste0('"arg":', filter_to_json(node$arg))),
    is_null = ,
    is_not_null = ,
    is_nan = ,
    is_not_nan = object(column),
    "in" = object(
      column,
      paste0('"values":[', paste(json_values(node$values), collapse = ","), "]"),
      if (node$na) '"na":true',
      if (node$nan) '"nan":true'
    ),
    object(column, paste0('"value":', json_scalar(node$value)))
  )
}
