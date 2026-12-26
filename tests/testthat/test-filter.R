# The filter translator is pure R, so it is tested directly rather than through a
# scan. That keeps the pushdown logic under test even when the compiled library
# is unavailable, and it is where the fiddly cases live.

columns <- c("id", "amount", "label", "day", "ts", "flag")

tr <- function(expr, env = parent.frame()) {
  translate_filter(substitute(expr), columns, env)
}

js <- function(expr, env = parent.frame()) {
  filter_to_json(translate_filter(substitute(expr), columns, env))
}

test_that("comparisons translate to the matching predicate", {
  expect_equal(tr(id == 1L), list(op = "eq", col = "id", value = 1L))
  expect_equal(tr(id != 1L), list(op = "ne", col = "id", value = 1L))
  expect_equal(tr(amount < 2.5), list(op = "lt", col = "amount", value = 2.5))
  expect_equal(tr(amount <= 2.5), list(op = "lte", col = "amount", value = 2.5))
  expect_equal(tr(amount > 2.5), list(op = "gt", col = "amount", value = 2.5))
  expect_equal(tr(amount >= 2.5), list(op = "gte", col = "amount", value = 2.5))
})

test_that("a reversed comparison reverses the operator", {
  # 100 < amount means amount > 100, not amount < 100.
  expect_equal(tr(100 < amount), list(op = "gt", col = "amount", value = 100))
  expect_equal(tr(100 >= amount), list(op = "lte", col = "amount", value = 100))
  expect_equal(tr(1L == id), list(op = "eq", col = "id", value = 1L))
})

test_that("boolean operators nest", {
  out <- tr(id == 1L & amount > 2)
  expect_equal(out$op, "and")
  expect_length(out$args, 2L)
  expect_equal(out$args[[1L]]$op, "eq")
  expect_equal(out$args[[2L]]$op, "gt")

  expect_equal(tr(id == 1L | id == 2L)$op, "or")
  expect_equal(tr(!(id == 1L))$op, "not")
})

test_that("parentheses do not change the meaning", {
  expect_equal(tr((id == 1L)), tr(id == 1L))
})

test_that("null and NaN tests map to unary predicates", {
  expect_equal(tr(is.na(label)), list(op = "is_null", col = "label"))
  expect_equal(tr(is.nan(amount)), list(op = "is_nan", col = "amount"))
  # !is.na() becomes is_not_null directly rather than a negated is_null.
  expect_equal(tr(!is.na(label)), list(op = "is_not_null", col = "label"))
  expect_equal(tr(!is.nan(amount)), list(op = "is_not_nan", col = "amount"))
})

test_that("%in% becomes a set predicate", {
  out <- tr(id %in% c(1L, 2L, 3L))
  expect_equal(out$op, "in")
  expect_equal(out$col, "id")
  expect_equal(out$values, list(1L, 2L, 3L))
})

test_that("startsWith becomes a prefix predicate", {
  expect_equal(
    tr(startsWith(label, "a")),
    list(op = "starts_with", col = "label", value = "a")
  )
})

test_that("a bare name that is not a column is evaluated in the caller", {
  target <- 2024L
  expect_equal(tr(id == target), list(op = "eq", col = "id", value = 2024L))
})

test_that("a filter naming no column is rejected with a useful message", {
  other <- 1L
  expect_error(tr(other == 2L), class = "icebergr_unsupported_filter")
  expect_error(tr(other == 2L), "neither side")
})

test_that("unsupported constructs are refused rather than silently dropped", {
  expect_error(tr(sqrt(amount) > 2), class = "icebergr_unsupported_filter")
  expect_error(tr(grepl("x", label)), class = "icebergr_unsupported_filter")
  # A bare boolean column is not a comparison Iceberg can express.
  expect_error(tr(flag), class = "icebergr_unsupported_filter")
})

test_that("comparing against NA is an error pointing at is.na()", {
  expect_error(js(label == NA), "is.na")
})

test_that("%in% with NA is refused", {
  expect_error(tr(id %in% c(1L, NA)), "NA")
})

test_that("comparing against a vector suggests %in%", {
  expect_error(tr(id == c(1L, 2L)), "%in%")
})

test_that("an operator called in prefix form with too few arguments is reported", {
  # `> `(id) and `&`(id > 1) are valid calls that no infix spelling can produce,
  # and each used to index past the end of the call: "subscript out of bounds",
  # which says nothing about the filter.
  expect_error(tr(`>`(id)), class = "icebergr_unsupported_filter")
  # Named by the operator, not by deparse1(): R deparses `` `>`(id) `` as ">id",
  # which reads like a typo in the message rather than one in the filter.
  expect_error(tr(`>`(id)), "`>` takes 2 argument", fixed = TRUE)
  expect_error(tr(is.na()), "`is.na` takes 1 argument", fixed = TRUE)
  expect_error(tr(`&`(id > 1L)), class = "icebergr_unsupported_filter")
  expect_error(tr(`|`(id > 1L)), class = "icebergr_unsupported_filter")
  expect_error(tr(`%in%`(id)), class = "icebergr_unsupported_filter")
})

test_that("JSON output is well formed for the common shapes", {
  expect_equal(js(id == 1L), '{"op":"eq","col":"id","value":1}')
  expect_equal(js(label == "a"), '{"op":"eq","col":"label","value":"a"}')
  expect_equal(js(flag == TRUE), '{"op":"eq","col":"flag","value":true}')
  expect_equal(js(is.na(label)), '{"op":"is_null","col":"label"}')
  expect_equal(
    js(id == 1L & label == "a"),
    paste0(
      '{"op":"and","args":[{"op":"eq","col":"id","value":1},',
      '{"op":"eq","col":"label","value":"a"}]}'
    )
  )
})

test_that("strings are escaped so a quote cannot break the JSON", {
  expect_equal(js(label == 'a"b'), '{"op":"eq","col":"label","value":"a\\"b"}')
  expect_equal(js(label == "a\\b"), '{"op":"eq","col":"label","value":"a\\\\b"}')
  expect_equal(js(label == "a\nb"), '{"op":"eq","col":"label","value":"a\\nb"}')
})

test_that("control characters are escaped rather than emitted raw", {
  # JSON forbids an unescaped C0 control character, so one in a string literal
  # would otherwise produce a document the Rust side cannot parse. Written as an
  # octal escape so this file stays ASCII.
  expect_equal(js(label == "a\001b"), '{"op":"eq","col":"label","value":"a\\u0001b"}')
  expect_equal(js(label == "a\bb"), '{"op":"eq","col":"label","value":"a\\bb"}')
  expect_equal(js(label == "a\fb"), '{"op":"eq","col":"label","value":"a\\fb"}')
})

test_that("an infinite bound is written as JSON can hold it, and NaN is refused", {
  # "Inf" and "NaN" are not JSON tokens; emitting them fails obscurely in Rust.
  expect_equal(js(amount < Inf), '{"op":"lt","col":"amount","value":{"number":"Inf"}}')
  expect_equal(js(amount > -Inf), '{"op":"gt","col":"amount","value":{"number":"-Inf"}}')
  expect_equal(js(day < as.Date(Inf)), '{"op":"lt","col":"day","value":{"days":"Inf"}}')
  forever <- .POSIXct(-Inf, tz = "UTC")
  expect_equal(js(ts > forever), '{"op":"gt","col":"ts","value":{"instant":"-Inf"}}')
  expect_error(js(amount == NaN), "NaN")
  expect_error(js(amount == NaN), "is.nan")
})

test_that("a number is written to its last digit", {
  number <- function(x) sub('.*"value":(.*)}$', "\\1", filter_to_json(list(op = "eq", col = "x", value = x)))
  # As text, because as.numeric() rounds the last digit wrongly where R has no long double.
  expect_equal(number(0.1 + 0.2), "0.30000000000000004")
  expect_equal(number(1 / 3), "0.33333333333333331")
  expect_equal(number(1e-7), "0.000000099999999999999995")
  expect_equal(number(1e22), "10000000000000000000000")
  expect_equal(number(2^56 + 16), "72057594037927952")
  expect_equal(number(2^-1074), "4.9406564584124654e-324")
  expect_equal(number(.Machine$double.xmax), sprintf("%.0f", .Machine$double.xmax))
})

test_that("dates and times are counts since 1970, whatever the zone", {
  expect_equal(
    js(day == as.Date("2024-03-01")),
    '{"op":"eq","col":"day","value":{"days":"19783"}}'
  )
  # A date can lie within a day.
  expect_match(js(day == as.Date("2024-03-01") + 0.5), '{"days":"19783.5"}', fixed = TRUE)
  noon <- '{"instant":"1709294400000000"}'
  expect_match(js(ts > as.POSIXct("2024-03-01 12:00:00", tz = "UTC")), noon, fixed = TRUE)
  # 07:00 in New York is 12:00 UTC.
  expect_match(js(ts > as.POSIXct("2024-03-01 07:00:00", tz = "America/New_York")), noon, fixed = TRUE)
})

test_that("large integers are not silently truncated", {
  skip_if_not_installed("bit64")
  # Beyond 2^53 a double has already lost precision, so it must go as a string.
  big <- bit64::as.integer64("9007199254740993")
  expect_match(js(id == big), '"value":{"int64":"9007199254740993"}', fixed = TRUE)
})

test_that("factors compare as their labels", {
  expect_equal(
    js(label == factor("a", levels = c("a", "b"))),
    '{"op":"eq","col":"label","value":"a"}'
  )
})

test_that("literal TRUE and FALSE are accepted", {
  expect_equal(tr(TRUE), list(op = "always_true"))
  expect_equal(tr(FALSE), list(op = "always_false"))
})

test_that("the JSON string writer survives an NA rather than erroring", {
  # NA does not reach json_string() today -- json_scalar() rejects it first, and
  # op and col are never NA -- but the control-character sweep tests each
  # element with grepl(), and `if (NA)` is an error rather than FALSE. This
  # helper should not be the thing that breaks if that ever changes.
  expect_equal(json_string(NA_character_), "\"NA\"")
  expect_equal(json_string(c("a", NA)), c("\"a\"", "\"NA\""))
})

test_that("a column on the value side is refused, not read as a local variable", {
  # `amount` is a column, so `id > amount` compares two columns, which an
  # Iceberg predicate cannot express. The value side used to be evaluated in
  # the caller regardless: with a local `amount` in scope the filter silently
  # became `id > <that local>`, and without one it failed with "object not
  # found" beside advice saying the name was not a column.
  expect_error(tr(id > amount), "is a column of the table", class = "icebergr_unsupported_filter")
  amount <- 5
  expect_error(tr(id > amount), "is a column of the table")
  expect_error(tr(amount < id), "is a column of the table")
  expect_error(tr(id > amount + 1), "is a column of the table")
  expect_error(tr(id %in% c(amount, 1)), "is a column of the table")
  expect_error(tr(startsWith(label, label)), "is a column of the table")

  # Case-insensitive resolution counts a differently-cased name as the column.
  AMOUNT <- 5
  expect_error(
    translate_filter(quote(id > AMOUNT), columns, environment(), case_sensitive = FALSE),
    "is a column of the table"
  )
  expect_equal(tr(id > AMOUNT), list(op = "gt", col = "id", value = 5))

  # A local whose name is not a column still works, and the field of `x$field`
  # is a name rather than a reference to the column it happens to share.
  cutoff <- 5
  expect_equal(tr(id > cutoff), list(op = "gt", col = "id", value = 5))
  limits <- list(amount = 7)
  expect_equal(tr(id > limits$amount), list(op = "gt", col = "id", value = 7))
})

test_that("a timestamp goes out to the nearest microsecond, not truncated", {
  # The double nearest 2024-01-01 00:00:00.009690 UTC is 4.4e-8 s *below* it, which is
  # how that instant comes back from a table. Cut short it is a microsecond early, and
  # `ts == x` missed the very row that `x` was read from.
  x <- .POSIXct(1704067200.009689808, tz = "UTC")
  expect_lt(as.numeric(x) - 1704067200, 0.00969)
  expect_match(js(ts == x), '{"instant":"1704067200009690"}', fixed = TRUE)

  y <- .POSIXct(1704067259.9999998, tz = "UTC")
  expect_match(js(ts == y), '{"instant":"1704067260000000"}', fixed = TRUE)

  # Before 1970 as well.
  z <- as.POSIXct("1969-12-31 23:59:59", tz = "UTC") + 0.25
  expect_match(js(ts == z), '{"instant":"-750000"}', fixed = TRUE)
})

test_that("a POSIXlt is read in its own zone, as strptime() returns one", {
  # as.POSIXct(x, tz = "UTC") reads a POSIXlt's wall-clock fields *as* UTC.
  lt <- as.POSIXlt("2024-03-01 07:00:00", tz = "America/New_York")
  expect_match(js(ts > lt), '{"instant":"1709294400000000"}', fixed = TRUE)
  parsed <- strptime("2024-06-01 09:00:00", "%Y-%m-%d %H:%M:%S", tz = "America/New_York")
  expect_match(js(ts > parsed), '{"instant":"1717246800000000"}', fixed = TRUE)
})

test_that("%in% with NaN points at is.nan(), not at is.na()", {
  expect_error(tr(amount %in% c(1, NaN)), "is.nan")
  expect_error(tr(amount %in% c(1, NA)), "is.na")
})

test_that("a filter held in a variable is told how to pass it, not to add == TRUE", {
  # `filter` is captured unevaluated, so only the variable's name arrives. The
  # advice for a bare boolean column, to write `f == TRUE`, made no sense here.
  f <- quote(id > 1)
  expect_error(tr(f), "not a column of the table", class = "icebergr_unsupported_filter")
  expect_error(tr(f), "do.call")
  # A column that is not boolean gets the column advice.
  expect_error(tr(flag), "only a boolean column can stand on its own")
})

test_that("a boolean column on its own keeps the rows where it is TRUE", {
  bool <- function(expr, env = parent.frame()) {
    translate_filter(substitute(expr), columns, env, booleans = "flag")
  }
  expect_equal(bool(flag), list(op = "eq", col = "flag", value = TRUE))
  expect_equal(bool(!flag), list(op = "eq", col = "flag", value = FALSE))
  expect_equal(
    bool(flag & id > 1),
    list(op = "and", args = list(
      list(op = "eq", col = "flag", value = TRUE),
      list(op = "gt", col = "id", value = 1)
    ))
  )
})

test_that("the .data and .env pronouns settle column against variable", {
  id <- 10
  # A bare name that is a column is the column...
  expect_equal(tr(id > 5)$col, "id")
  # ...and .env reaches the variable of the same name, which a bare name cannot.
  expect_equal(tr(.data$id > .env$id), list(op = "gt", col = "id", value = 10))
  expect_equal(tr(.data[["amount"]] <= 3)$col, "amount")
  which_col <- "label"
  expect_equal(tr(.data[[which_col]] == "a")$col, "label")
  expect_error(tr(.data$nope > 1), "names no column", class = "icebergr_unsupported_filter")
  # A pronoun column on the value side is a column comparison, refused.
  expect_error(tr(id > .data$amount), "never with another column")
})

test_that("!! injects a value or a whole expression", {
  cutoff <- 3
  expect_equal(
    translate_filter(rlang::expr(id > !!cutoff), columns, environment()),
    list(op = "gt", col = "id", value = 3)
  )
  built <- rlang::quo(amount < 2)
  expect_equal(
    translate_filter(rlang::expr(id > 1 & !!built), columns, environment())$args[[2]],
    list(op = "lt", col = "amount", value = 2)
  )
})

test_that("a quosure in a filter keeps the environment that it was written in", {
  elsewhere <- local({
    limit <- 7
    rlang::quo(amount < limit)
  })
  limit <- 1
  # The whole condition, one of several, and negated.
  want <- list(op = "lt", col = "amount", value = 7)
  expect_equal(translate_filter(elsewhere, columns, environment()), want)
  mixed <- translate_filter(rlang::expr(id > limit & !!elsewhere), columns, environment())
  expect_equal(mixed$args, list(list(op = "gt", col = "id", value = 1), want))
  expect_equal(
    translate_filter(rlang::expr(!(!!elsewhere)), columns, environment()),
    list(op = "not", arg = want)
  )
  # As a column, on either side, and as a value.
  column <- rlang::quo(id)
  expect_equal(translate_filter(rlang::expr(!!column > limit), columns, environment())$col, "id")
  expect_equal(
    translate_filter(rlang::expr(limit < !!column), columns, environment()),
    list(op = "gt", col = "id", value = 1)
  )
  expect_equal(translate_filter(rlang::expr(is.na(!!column)), columns, environment())$op, "is_null")
  value <- local({
    limit <- 9
    rlang::quo(limit)
  })
  expect_equal(translate_filter(rlang::expr(id == !!value), columns, environment())$value, 9)
  # A message shows what was written, without a tilde.
  err <- expect_error(
    translate_filter(rlang::expr(!!column > !!rlang::quo(amount + 1)), columns, environment()),
    class = "icebergr_unsupported_filter"
  )
  expect_match(conditionMessage(err), "`amount` in `id > amount + 1` is a column", fixed = TRUE)
  err <- expect_error(
    translate_filter(rlang::expr(id > !!rlang::quo(nowhere_to_be_found)), columns, environment())
  )
  expect_match(conditionMessage(err), "Could not evaluate `nowhere_to_be_found`", fixed = TRUE)
})

test_that("a filter means the same whatever R prints as a decimal mark", {
  want <- js(amount > 1.5)
  withr::local_options(OutDec = ",")
  expect_equal(js(amount > 1.5), want)
  expect_match(js(ts > as.POSIXct(0.5, tz = "UTC")), '"instant":"500000"', fixed = TRUE)
  expect_match(js(day > as.Date(1.5)), '"days":"1.5"', fixed = TRUE)
})

test_that("a value that is not UTF-8 is refused, and text in another encoding is converted", {
  bad <- "caf\xe9"
  marked <- bad
  Encoding(marked) <- "bytes"
  expect_error(js(label == bad), "is not UTF-8")
  expect_error(js(label %in% c("a", marked)), "is not UTF-8")
  latin1 <- bad
  Encoding(latin1) <- "latin1"
  expect_equal(js(label == latin1), js(label == "caf\u00e9"))
})
