# dplyr verbs build lazy scans, pushed down as icebergr_scan() would push them.

skip_if_not_installed("dplyr")
skip_if_not_installed("tidyselect")

test_that("filter and select push down, and collect reads", {
  tbl <- local_fixture_table(rows = 10)
  q <- dplyr::select(dplyr::filter(tbl, id > 1000, amount > 900), id, amount)
  expect_s3_class(q, "icebergr_scan")
  expect_equal(q$select, c("id", "amount"))
  expect_match(q$filter_json, '"op":"and"', fixed = TRUE)
  got <- dplyr::collect(q)
  expect_named(got, c("id", "amount"))
  expect_true(all(got$id > 1000 & got$amount > 900))
  # The same plan as the equivalent icebergr_scan().
  direct <- icebergr_scan_plan(icebergr_scan(tbl, filter = id > 1000 & amount > 900))
  expect_equal(nrow(icebergr_scan_plan(q)), nrow(direct))
})

test_that("tidyselect helpers work, renames do not", {
  tbl <- local_fixture_table(rows = 5)
  q <- dplyr::select(tbl, dplyr::starts_with("re"), id)
  expect_equal(q$select, c("recorded_at", "id"))
  expect_error(dplyr::select(tbl, new = id), "cannot rename")
})

test_that("every tidyselect helper chooses what it chooses on the collected data", {
  d <- tibble::tibble(
    i = 1:2, x = c(1.5, 2), s = c("a", "b"), l = c(TRUE, FALSE), day = as.Date("2026-01-01") + 0:1,
    at = as.POSIXct("2026-01-01", tz = "UTC") + 0:1, st = tibble::tibble(i = 1:2), li = list(1, 2:3 / 2),
    amount = c(1, 2)
  )
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", d, types = c(amount = "decimal(30, 2)"))
  wanted <- rlang::exprs(
    where(is.numeric), where(is.character), where(is.logical), where(is.list), where(is.data.frame),
    where(~ inherits(.x, "Date")), where(function(x) inherits(x, "POSIXct")), !where(is.numeric),
    !where(is.character), where(is.numeric) & !i, starts_with("s"), ends_with("t"), contains("a"),
    matches("^.$"), everything(), last_col(), last_col(1), x:l, 2:3, -1, -s, !c(s, l), i, c(at, i),
    all_of(c("s", "day")), any_of(c("nope", "day"))
  )
  # The precision of a wide decimal is announced where it is read, not where it is chosen.
  assign("decimal_noted", NULL, envir = icebergr:::the)
  for (e in wanted) {
    want <- names(rlang::inject(dplyr::select(d, !!e)))
    expect_no_message(scan <- rlang::inject(dplyr::select(tbl, !!e)))
    expect_equal(scan$select, want, info = rlang::expr_text(e))
  }
  # A decimal is a number or text, whichever it is read as.
  withr::local_options(icebergr.decimal = "character")
  expect_equal(dplyr::select(tbl, where(is.character))$select, c("s", "amount"))
  # A selection of a selection, and of an earlier schema.
  expect_equal(dplyr::select(dplyr::select(tbl, l, x, s), where(is.character), 1)$select, c("s", "l"))
  first <- icebergr_snapshots(tbl)$snapshot_id[[1]]
  newer <- icebergr_update_schema(tbl, add = data.frame(more = 1.5))
  expect_equal(dplyr::select(newer, where(is.double))$select, c("x", "day", "at", "more"))
  expect_equal(dplyr::select(icebergr_scan(newer, snapshot_id = first), where(is.double))$select, c("x", "day", "at"))
})

test_that("filter() and its relatives keep the rows that they keep of the collected data", {
  n <- 600L
  data <- withr::with_seed(3, tibble::tibble(
    id = seq_len(n), x = sample(c(-2.5, 0, 1, 3, NA), n, TRUE), y = sample(c(-1, 1, 2, NA, NaN), n, TRUE),
    g = sample(c("apple", "avocado", "banana", NA), n, TRUE), b1 = sample(c(TRUE, FALSE, NA), n, TRUE),
    b2 = sample(c(TRUE, FALSE, NA), n, TRUE), place = tibble::tibble(lat = x * 10, tag = g)
  ))
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data[1:300, ])
  tbl <- icebergr_append(tbl, data[301:n, ])

  # For Iceberg, and then those that R has to evaluate.
  pushed <- rlang::exprs(
    if_any(c(x, y), is.na), if_all(c(x, y), is.na), if_any(c(x, y), ~ .x > 1), if_all(c(x, y), ~ . >= 1),
    if_all(c(x, y), function(v) v > 0), if_any(where(is.numeric), ~ .x > 2), if_any(starts_with("b")),
    if_all(starts_with("b")), !if_any(c(x, y), is.na), if_all(c(x, y), ~ between(.x, -1, 1)),
    if_any(all_of(c("x", "y")), ~ .x > 1), if_any(c(), is.na), if_all(c(), is.na), between(x, -1, 1),
    !between(x, -1, 1), dplyr::between(place$lat, 0, 10), xor(b1, b2), xor(x > 0, y > 0),
    grepl("^a", g), !grepl("^av", g), startsWith(place$tag, "ap"), x %in% c(1, NA), !(y %in% c(1, NA)),
    (x > 0) %in% TRUE, !((x > 0) %in% TRUE), is.finite(y), is.infinite(x)
  )
  local <- rlang::exprs(
    x > y, near(x, 1), coalesce(x, 0) > 0, case_when(x > 0 ~ TRUE, .default = FALSE), nchar(g) == 5L,
    if_any(c(x, y), ~ abs(.x) > 2), if_all(c(x, y), ~ .x^2 > 1), grepl("an", g), grepl("^A", g, ignore.case = TRUE),
    (x > 0) %in% FALSE, (x > 0) == (y > 0), is.na(x) | x > y, id %% 2L == 0L, if_else(b1, x > 0, y > 0),
    place$lat > y, is.na(x > 0)
  )
  agree <- function(scan, verb, filters) {
    for (filter in filters) {
      want <- rlang::inject(verb(data, !!filter))$id
      got <- suppressMessages(rlang::inject(verb(scan, !!filter)), classes = "icebergr_filter_in_r")
      expect_equal(dplyr::collect(got)$id, want, info = rlang::expr_text(filter))
    }
  }
  withr::local_package("dplyr", warn.conflicts = FALSE)
  agree(tbl, dplyr::filter, pushed)
  agree(icebergr_scan(tbl, unsupported = "local"), dplyr::filter, c(pushed, local))
  two <- dplyr::filter(tbl, x > 0, if_any(c(b1, b2)))
  expect_equal(dplyr::collect(two)$id, dplyr::filter(data, x > 0, if_any(c(b1, b2)))$id)

  skip_if_not_installed("dplyr", "1.2.0")
  agree(tbl, dplyr::filter_out, pushed)
  agree(icebergr_scan(tbl, unsupported = "local"), dplyr::filter_out, c(pushed, local))
  expect_equal(dplyr::collect(dplyr::filter_out(tbl, x > 0, b1))$id, dplyr::filter_out(data, x > 0, b1)$id)
  expect_error(dplyr::filter_out(tbl, x > 0, .by = g), "`filter_out(.by = )` needs all the rows", fixed = TRUE)
  expect_error(dplyr::filter_out(tbl, x = 1), "takes conditions, not named arguments")
})

test_that("a verb that needs the rows of a group says to collect them", {
  tbl <- local_fixture_table(rows = 5)
  expect_error(dplyr::slice_head(tbl, n = 2, by = event), "collect(x) |> slice_head(..., by = event)", fixed = TRUE)
  expect_error(dplyr::filter(tbl, id == 1, .by = event), "collect(x) |> filter(..., .by = event)", fixed = TRUE)
  expect_error(dplyr::slice_head(tbl, 2), "`n` must be explicitly named|must be empty")
  expect_error(dplyr::count(tbl, nope), "no column named `nope`")
})

test_that("slice_head, pull and count", {
  tbl <- local_fixture_table(rows = 10)
  expect_equal(nrow(dplyr::collect(dplyr::slice_head(tbl, n = 4))), 4L)
  expect_equal(sort(dplyr::pull(dplyr::filter(tbl, id < 4), id)), 1:3)
  expect_equal(dplyr::count(tbl)$n, 20)
  expect_equal(dplyr::count(dplyr::filter(tbl, id > 1000))$n, 10)
  by_event <- dplyr::count(tbl, event)
  expect_equal(sum(by_event$n), 20)
  expect_error(dplyr::filter(dplyr::slice_head(tbl, n = 2), id > 1), "before the limit")
})

test_that("pronouns and injection work through filter()", {
  tbl <- local_fixture_table(rows = 10)
  id <- 1005
  got <- dplyr::collect(dplyr::filter(tbl, .data$id > .env$id))
  expect_equal(sort(got$id), 1006:1010)
  got <- dplyr::collect(dplyr::filter(tbl, id > !!id))
  expect_equal(sort(got$id), 1006:1010)
})

test_that("a function hands a column on with {{ }}", {
  tbl <- local_fixture_table(rows = 10)
  above <- function(x, column, cutoff) dplyr::filter(x, {{ column }} > cutoff)
  within <- function(x, column, set) dplyr::filter(x, {{ column }} %in% set)
  known <- function(x, column) dplyr::filter(x, !is.na({{ column }}))
  not <- function(x, condition) dplyr::filter(x, !{{ condition }})
  both <- function(x, condition) dplyr::filter(x, {{ condition }}, id < 1009)
  ids <- function(x) sort(dplyr::pull(x, id))
  # Neither function has a variable of the table's name, and `cutoff` is not the caller's.
  cutoff <- 0
  expect_equal(ids(above(tbl, id, 1005)), 1006:1010)
  expect_equal(ids(above(tbl, .data$id, 1005)), 1006:1010)
  expect_equal(ids(within(tbl, id, c(2, 1003))), c(2, 1003))
  expect_equal(ids(known(tbl, event)), c(1:10, 1001:1010))
  expect_equal(ids(not(tbl, id > 3)), 1:3)
  from <- 1006
  expect_equal(ids(both(tbl, id >= from)), 1006:1008)
  # What is printed is what the caller wrote.
  expect_output(print(both(tbl, id >= from)), "id >= from & id < 1009", fixed = TRUE)
  err <- expect_error(above(tbl, amount * 2, 1), class = "icebergr_unsupported_filter")
  expect_match(conditionMessage(err), "`amount * 2 > cutoff` works something out from `amount`", fixed = TRUE)
})

test_that("pull(name = ) keeps names and values together, and takes a column in any form", {
  catalog <- local_directory_catalog()
  d <- data.frame(k = sprintf("k%03d", 1:300), v = 1:300, g = rep(1:3, 100))
  tbl <- icebergr_write(catalog, "db.t", d, partition_by = "g")
  want <- stats::setNames(d$v, d$k)
  expect_equal(dplyr::pull(tbl, v, name = k)[d$k], want)
  expect_equal(dplyr::pull(tbl, v, name = "k")[d$k], want)
  named <- function(x, value, name) dplyr::pull(x, {{ value }}, name = {{ name }})
  expect_equal(named(tbl, v, k)[d$k], want)
  self <- dplyr::pull(tbl, v, name = v)
  expect_equal(unname(self), as.integer(names(self)))
  expect_null(names(dplyr::pull(tbl, v)))
  expect_error(dplyr::pull(tbl, v, name = nope), "nope")
})

test_that("count() takes its groups and weights as dplyr does", {
  catalog <- local_directory_catalog()
  d <- data.frame(g = c("a", "b", "a", NA), h = c(1L, 1L, 2L, 2L), amount = c(1.5, 2, 3, 4))
  tbl <- icebergr_write(catalog, "db.t", d)
  same <- function(got, want) expect_equal(as.data.frame(got), as.data.frame(want))
  same(dplyr::count(tbl, g, wt = amount), dplyr::count(d, g, wt = amount))
  same(dplyr::count(tbl, g, wt = amount * 2), dplyr::count(d, g, wt = amount * 2))
  rate <- 3
  same(dplyr::count(tbl, g, h, wt = amount * rate + h), dplyr::count(d, g, h, wt = amount * rate + h))
  same(dplyr::count(tbl, wt = amount), dplyr::count(d, wt = amount))
  by <- function(x, group, weight) dplyr::count(x, {{ group }}, wt = {{ weight }}, name = "total")
  same(by(tbl, g, amount), by(d, g, amount))
  same(by(tbl, h, amount / 2), by(d, h, amount / 2))
  expect_error(dplyr::count(tbl, g, wt = nope), "no column named `nope`")
  expect_error(dplyr::count(tbl, h > 1), "groups by columns only")
})
