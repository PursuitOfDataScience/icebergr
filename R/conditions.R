# The conditions of a filter that Iceberg cannot evaluate, and R can.
#
# With `icebergr_scan(unsupported = "local")` the sides of a top-level `&` are taken apart.
# What has a translation is pushed down, and the rest is evaluated here on each batch of rows
# that is read, before a limit counts them. Rust asks for that in the middle of a read (see
# conditions.rs), where an R error has nobody to go to: it is kept, and `raise()` in errors.R
# raises it once Rust has returned. Warnings are kept likewise.

#' A filter as the part that is pushed down, and the conditions that R evaluates
#'
#' @param filter A quosure.
#' @param of What `filter_columns()` returns.
#' @return A list of `tree`, for `filter_to_json()`, `pushed`, the same as an expression, and
#'   `conditions`, each a list of `quo` and `columns`. Those are the names of the columns that
#'   it reads, in the table, named as the filter has them.
#' @noRd
split_filter <- function(filter, of, unsupported = "error") {
  if (unsupported == "error") {
    return(list(
      tree = translate_filter(filter, of, rlang::quo_get_env(filter)),
      pushed = rlang::quo_squash(filter),
      conditions = list()
    ))
  }
  parts <- both_sides(in_plain_terms(filter, of, rlang::quo_get_env(filter)))
  trees <- lapply(parts, function(part) {
    tryCatch(
      translate(part, of, rlang::quo_get_env(part)),
      icebergr_unsupported_filter = identity
    )
  })
  in_r <- vapply(trees, inherits, NA, "condition")
  conditions <- .mapply(function(part, why) {
    columns <- columns_read(part, of)
    refuse_whole_columns(part, of)
    # Without a column in it, the answer is the same for each row, and a name is misspelled.
    if (isTRUE(why$mistake) || !length(columns)) {
      rlang::cnd_signal(why)
    }
    list(quo = with_field_names(part, of), columns = columns)
  }, list(parts[in_r], trees[in_r]), NULL)
  if (length(conditions)) {
    tell_of_conditions(conditions, all(in_r))
  }
  list(
    tree = Reduce(function(a, b) list(op = "and", args = list(a, b)), trees[!in_r]),
    pushed = Reduce(function(a, b) call("&", a, b), lapply(parts[!in_r], rlang::quo_squash)),
    conditions = conditions
  )
}

#' The conditions that have to hold together, each a quosure
#' @noRd
both_sides <- function(filter) {
  e <- rlang::quo_get_expr(filter)
  env <- rlang::quo_get_env(filter)
  side <- function(e) both_sides(if (rlang::is_quosure(e)) e else rlang::new_quosure(e, env))
  if (rlang::is_quosure(e) || is_call_of(e, "(", 1L)) {
    return(side(if (rlang::is_quosure(e)) e else e[[2L]]))
  }
  if (is_call_of(e, "&", 2L) || is_call_of(e, "&&", 2L)) {
    return(c(side(e[[2L]]), side(e[[3L]])))
  }
  list(filter)
}

#' @noRd
columns_read <- function(condition, of) {
  named <- value_columns(condition, of)
  stats::setNames(vapply(named, function(name) named_column(name, of)$col, "", USE.NAMES = FALSE), named)
}

#' `e` with the fields of the table's structs as the table spells them, which are mistakes if
#' it has no such field
#' @noRd
with_field_names <- function(e, of, env = emptyenv()) {
  if (rlang::is_quosure(e)) {
    env <- rlang::quo_get_env(e)
    return(rlang::new_quosure(with_field_names(rlang::quo_get_expr(e), of, env), env))
  }
  if (!is.call(e) || is_namespaced(e) || is_data_pronoun(e)) {
    return(e)
  }
  if (is_element(e)) {
    e[[2L]] <- with_field_names(e[[2L]], of, env)
    parent <- column_ref(e[[2L]], of, env)
    if (!is.null(parent) && startsWith(parent$type, "struct<")) {
      name <- sub(paste0(parent$col, "."), "", field_ref(e, of, env)$col, fixed = TRUE)
      e[[3L]] <- if (is_call_of(e, "$", 2L)) as.name(name) else name
    }
    return(e)
  }
  for (i in seq_along(e)) {
    if (!rlang::is_missing(e[[i]]) && is.call(e[[i]])) e[[i]] <- with_field_names(e[[i]], of, env)
  }
  e
}

#' @noRd
tell_of_conditions <- function(conditions, all) {
  written <- vapply(conditions, function(condition) as_written(condition$quo), "")
  rlang::inform(
    c(
      if (all) {
        "The filter is evaluated in R, and Iceberg skips no file for it:"
      } else {
        "A part of the filter is evaluated in R, on the rows that Iceberg's part leaves:"
      },
      stats::setNames(written, rep("*", length(written)))
    ),
    class = "icebergr_filter_in_r"
  )
}

# Functions whose answer for a row depends on the other rows, all of which no batch has. The
# last ones look at the rows without being given any.
whole_column_functions <- c(
  "all", "any", "anyDuplicated", "ave", "cor", "cumall", "cumany", "cume_dist", "cummax", "cummean",
  "cummin", "cumprod", "cumsum", "dense_rank", "diff", "duplicated", "first", "head", "identical",
  "IQR", "lag", "last", "lead", "length", "mad", "max", "mean", "median", "min", "min_rank",
  "n_distinct", "NROW", "nrow", "nth", "ntile", "order", "percent_rank", "prod", "quantile", "range",
  "rank", "rev", "sample", "scale", "sd", "seq_along", "sort", "sum", "table", "tabulate", "tail",
  "unique", "var", "weighted.mean", "which", "which.max", "which.min"
)
row_functions <- c("cur_group", "cur_group_id", "cur_group_rows", "n", "row_number")

#' Refuse a condition that needs more than the rows that are read together
#' @noRd
refuse_whole_columns <- function(condition, of) {
  found <- NULL
  look <- function(e) {
    if (rlang::is_quosure(e)) {
      return(look(rlang::quo_get_expr(e)))
    }
    if (!is.call(e) || is_element(e)) {
      return()
    }
    fn <- e[[1L]]
    if (is_namespaced(fn)) fn <- fn[[3L]]
    if (is.symbol(fn)) {
      name <- as.character(fn)
      if (name %in% row_functions || name %in% whole_column_functions && length(value_columns(e, of))) {
        found <<- c(found, name)
      }
    }
    for (i in seq_along(e)) {
      if (!rlang::is_missing(e[[i]])) look(e[[i]])
    }
  }
  look(condition)
  if (length(found)) {
    depends_on_rows(condition, paste0("`", found[[1L]], "()` needs all of them"), of$call)
  }
}

#' @noRd
depends_on_rows <- function(condition, why, call = NULL) {
  message <- c(
    paste0(
      "Cannot evaluate ", as_written(condition), " on a few thousand rows at a time, which is ",
      "how a table is read: ", why, "."
    ),
    i = paste(
      "Work out first what the rows are compared with, for example from",
      "icebergr_collect(icebergr_scan(tbl, select = ...)), or apply this condition after",
      "icebergr_collect()."
    )
  )
  class <- c("icebergr_unsupported_filter", "icebergr_error")
  # In the middle of a read `raise()` says it, and for whom.
  if (is.null(call)) stop_reading(message, class = class) else abort(message, class = class, call = call)
}

# ---- in the middle of a read -------------------------------------------------

#' What Rust needs to have the conditions of a scan evaluated, or NULL if it has none
#'
#' `ask` is called with the number of rows of a batch whose columns are at `address`. It says
#' for each whether it stays, or returns NULL if it cannot.
#' @noRd
conditions_in_r <- function(scan) {
  conditions <- scan$conditions
  if (!length(conditions)) {
    return(NULL)
  }
  the$failed_condition <- NULL
  holder <- new_stream()
  ptype <- NULL
  first <- TRUE
  told <- character()
  answer <- function(rows) {
    if (rs_should_collect_garbage()) gc(full = FALSE)
    if (first) {
      ptype <<- collect_ptype(holder$stream$get_schema())
    }
    data <- convert_batch(holder$stream$get_next(), ptype)
    # Some rows are looked at one by one: many at first, and a few of each batch after it.
    some <- unique(round(seq(1, rows, length.out = min(rows, if (first) 64 else 8))))
    first <<- FALSE
    stay <- rep(TRUE, rows)
    for (condition in conditions) {
      holds <- holds_for(condition, data, rows, some)
      stay <- stay & holds & !is.na(holds)
    }
    stay
  }
  list(
    columns = unique(unlist(lapply(conditions, `[[`, "columns"), use.names = FALSE)),
    address = holder$addr,
    ask = function(rows) {
      # Warnings wait until Rust has returned. So do those of earlier batches, which any call
      # of Rust in here would give.
      waiting <- the$warnings_kept
      the$warnings_kept <- NULL
      on.exit({
        the$warnings_kept <- waiting
        nanoarrow::nanoarrow_pointer_release(holder$stream)
      })
      kept <- function(e) {
        the$failed_condition <- e
        NULL
      }
      warned <- function(w) {
        # Each batch may have the same one.
        if (!conditionMessage(w) %in% told) {
          told <<- c(told, conditionMessage(w))
          # An operator's warning, as of `n + 1L`, is ascribed to what evaluates it.
          if (is.call(w$call) && identical(w$call[[1L]], quote(rlang::eval_tidy))) w["call"] <- list(NULL)
          waiting <<- c(waiting, list(w))
        }
        rlang::cnd_muffle(w)
      }
      tryCatch(
        withCallingHandlers(if (rows) answer(rows) else logical(), warning = warned),
        error = kept,
        interrupt = kept
      )
    }
  )
}

#' Whether a condition holds for each row of `data`
#'
#' @param some The rows for which to ask again, one at a time. If a row gets another answer
#'   by itself, it depends on the others, and so on where a batch happens to end.
#' @noRd
holds_for <- function(condition, data, rows, some) {
  data <- unclass(data)[condition$columns]
  names(data) <- names(condition$columns)
  holds <- tryCatch(
    rlang::eval_tidy(condition$quo, data = data),
    error = function(e) {
      others <- setdiff(expression_vars(condition$quo), names(condition$columns))
      known <- vapply(others, rlang::env_has, NA, env = rlang::quo_get_env(condition$quo), inherit = TRUE)
      stop_reading(
        c(
          paste0("Could not evaluate ", as_written(condition$quo), " in R."),
          i = if (!all(known)) "A bare name is read as a column only if the table has a column of that name."
        ),
        parent = e
      )
    }
  )
  if (!is.logical(holds) || !is.null(dim(holds))) {
    stop_reading(paste0(
      as_written(condition$quo), " has to be TRUE or FALSE for each row, and is of class ",
      class(holds)[[1L]], "."
    ))
  }
  if (length(holds) != rows) {
    depends_on_rows(condition$quo, paste0("for ", counted(rows, "row"), " its answer has length ", length(holds)))
  }
  holds <- as.vector(holds)
  if (rows > 1L) {
    row <- function(x, i) if (is.data.frame(x)) x[i, , drop = FALSE] else x[i]
    alone <- lapply(some, function(i) {
      tryCatch(
        suppressWarnings(rlang::eval_tidy(condition$quo, data = lapply(data, row, i))),
        error = function(e) NULL
      )
    })
    same <- vapply(seq_along(some), function(i) identical(as.vector(alone[[i]]), holds[[some[[i]]]]), NA)
    if (!all(same)) {
      depends_on_rows(condition$quo, "a row gets another answer without the others")
    }
  }
  holds
}

#' Fail in the middle of a read, for `raise()` to tell
#' @noRd
stop_reading <- function(message, parent = NULL, class = "icebergr_error") {
  stop(structure(
    class = c("icebergr_failed_condition", "error", "condition"),
    list(message = message, call = NULL, parent = parent, as = class)
  ))
}

#' @noRd
give_warnings <- function() {
  kept <- the$warnings_kept
  the$warnings_kept <- NULL
  for (w in kept) warning(w)
}

#' Raise what stopped R from evaluating a condition, if `message` says that something did
#' @noRd
raise_failed_condition <- function(message, call) {
  failed <- the$failed_condition
  if (is.null(failed) || !grepl("a condition of the filter failed in R", message, fixed = TRUE)) {
    return(invisible())
  }
  the$failed_condition <- NULL
  if (inherits(failed, "interrupt")) {
    rlang::interrupt()
  }
  if (!inherits(failed, "icebergr_failed_condition")) {
    failed <- list(message = "Could not evaluate the filter in R.", parent = failed, as = "icebergr_error")
  }
  abort(failed$message, parent = failed$parent, class = failed$as, call = call)
}
