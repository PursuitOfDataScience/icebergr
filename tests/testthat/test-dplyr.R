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

test_that("tidyselect helpers work", {
  tbl <- local_fixture_table(rows = 5)
  q <- dplyr::select(tbl, dplyr::starts_with("re"), id)
  expect_equal(names(q), c("recorded_at", "id"))
  expect_error(dplyr::select(tbl, starts_with("zz")), "chose no columns")
})

test_that("columns are renamed and moved as in the collected data, by every way of reading", {
  d <- tibble::tibble(
    a = 1:6, b = letters[1:6], c = a * 1.5, day = as.Date("2026-01-01") + 0:5,
    st = data.frame(a = a * 10L, b = rev(b))
  )
  tbl <- icebergr_write(local_directory_catalog(), "db.t", d)
  withr::local_package("dplyr", warn.conflicts = FALSE)
  pipelines <- list(
    function(x) rename(x, when = day),
    function(x) rename(x, a = b, b = a),
    function(x) {
      x |>
        rename(a = b, b = a) |>
        filter(b > 2, a != "d")
    },
    function(x) {
      x |>
        filter(a > 2) |>
        rename(b = a, a = b) |>
        filter(b < 6) |>
        select(a, b)
    },
    function(x) {
      x |>
        select(x = a, day, c) |>
        filter(x > 1, c < 8)
    },
    function(x) {
      x |>
        select(b = a) |>
        filter(b > 4)
    },
    function(x) {
      x |>
        rename(place = st) |>
        filter(place$a > 20) |>
        select(place, a)
    },
    function(x) relocate(x, day),
    function(x) relocate(x, st, c, .before = b),
    function(x) relocate(x, where(is.numeric), .after = last_col()),
    function(x) relocate(x, when = day, .after = a),
    function(x) {
      x |>
        rename_with(toupper) |>
        filter(if_all(c(A, C), ~ .x > 2))
    },
    function(x) {
      x |>
        rename_with(~ paste0(.x, "_1"), starts_with("d")) |>
        relocate(day_1)
    },
    function(x) rename_with(x, function(n, by) paste0(by, n), .cols = c(a, b), by = "x_"),
    function(x) {
      x |>
        rename(n = a) |>
        slice_head(n = 2) |>
        select(m = n, everything())
    },
    function(x) {
      x |>
        select(-b) |>
        rename(b = c) |>
        relocate(b)
    }
  )
  for (pipeline in pipelines) {
    want <- pipeline(d)
    scan <- pipeline(tbl)
    about <- deparse1(body(pipeline))
    expect_s3_class(scan, "icebergr_scan")
    expect_equal(collect(scan), want, info = about)
    expect_equal(names(scan), names(want), info = about)
    expect_equal(as.data.frame(scan), as.data.frame(want), info = about)
    expect_equal(bind_rows(icebergr_scan_batches(scan, identity)), want, info = about)
    expect_equal(names(nanoarrow::as_nanoarrow_array_stream(scan)$get_schema()$children), names(want), info = about)
    expect_equal(icebergr_count(scan), nrow(want), info = about)
    # Nothing to read, and still the same columns.
    if (is.null(unclass(scan)$limit)) {
      none <- collect(filter(scan, FALSE))
      expect_equal(names(none), names(want), info = about)
      expect_equal(nrow(none), 0L)
    }
  }
})

test_that("a renamed scan can be evaluated in R, appended, and scanned for its metadata columns", {
  d <- data.frame(id = 1:20, name = rep(c("ant", "bee", "cicada", "dragonfly"), 5))
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", d)
  withr::local_package("dplyr", warn.conflicts = FALSE)
  scan <- icebergr_scan(tbl, unsupported = "local") |> rename(n = id, id = name)
  scan <- suppressMessages(filter(scan, nchar(id) > 3, n > 4L))
  want <- filter(rename(d, n = id, id = name), nchar(id) > 3, n > 4L)
  expect_equal(as.data.frame(scan), want)
  # Only what was asked for comes back, whatever R needed.
  expect_equal(as.data.frame(select(scan, k = n)), select(want, k = n))
  expect_output(print(select(scan, k = n)), "select:   k = id", fixed = TRUE)

  other <- icebergr_create_table(catalog, "db.other", data.frame(n = integer(), id = character()))
  other <- icebergr_append(other, scan)
  expect_equal(as.data.frame(icebergr_collect(other)), want)

  scan <- icebergr_scan(tbl, select = c("id", "_file", "_pos")) |> rename(file = "_file", row = "_pos")
  expect_equal(names(scan), c("id", "file", "row"))
  expect_equal(as.numeric(collect(filter(scan, id > 18L))$row), 18:19)
})

test_that("names for columns are checked", {
  tbl <- local_fixture_table(rows = 5)
  expect_error(dplyr::select(tbl, a = id, b = id), "`id` was chosen twice", fixed = TRUE)
  expect_error(dplyr::rename(tbl, day = id), "unique")
  expect_error(dplyr::rename(tbl, x = nope), "nope")
  expect_error(icebergr_scan(tbl, select = c(x = "id", x = "day")), "Two columns would be called `x`", fixed = TRUE)
  expect_error(icebergr_scan(tbl, select = c(day = "id", "day")), "Two columns would be called `day`", fixed = TRUE)
  expect_equal(names(icebergr_scan(tbl, select = c(day = "id", id = "day"))), c("day", "id"))
  # In one call, a filter is about the table's own names.
  got <- icebergr_collect(icebergr_scan(tbl, filter = id > 1003, select = c(day = "id", "event")))
  expect_equal(got$day, 1004:1005)
  # The old name is gone, as it is in dplyr.
  scan <- dplyr::rename(tbl, n = id)
  expect_error(dplyr::filter(scan, id > 3), "names a column of the table")
  expect_error(dplyr::filter(scan, .data$id > 3), "`.data$id` names no column", fixed = TRUE)
})

test_that("distinct() and tally() read the columns that they are about", {
  d <- data.frame(g = c("a", "b", "a", NA, "b"), h = c(1L, 1L, 1L, 2L, 1L), x = 1:5 / 2)
  tbl <- icebergr_write(local_directory_catalog(), "db.t", d)
  withr::local_package("dplyr", warn.conflicts = FALSE)
  same <- function(got, want) expect_equal(as.data.frame(got), as.data.frame(want))
  same(distinct(tbl, g), distinct(d, g))
  same(distinct(tbl, h, g), distinct(d, h, g))
  same(distinct(tbl, up = toupper(g)), distinct(d, up = toupper(g)))
  same(distinct(tbl, g, .keep_all = TRUE), distinct(d, g, .keep_all = TRUE))
  same(distinct(tbl), distinct(d))
  same(distinct(tbl, pick(starts_with("h"))), distinct(d, pick(starts_with("h"))))
  same(distinct(rename(tbl, k = g), k), distinct(rename(d, k = g), k))
  same(distinct(filter(tbl, x > 1), g), distinct(filter(d, x > 1), g))
  same(tally(tbl), tally(d))
  same(tally(tbl, wt = x, name = "sum"), tally(d, wt = x, name = "sum"))
  expect_error(distinct(tbl, nope), "`distinct()` found no column named `nope`", fixed = TRUE)
  read <- NULL
  local_mocked_bindings(start_scan = function(scan, ...) {
    read <<- scan$select
    stop("enough")
  })
  expect_error(distinct(tbl, up = toupper(g)), "enough")
  expect_equal(read, "g")
  expect_error(count(tbl, h, wt = x * 2), "enough")
  expect_equal(read, c("h", "x"))
  expect_error(count(tbl, 1), "enough")
  expect_equal(read, "g")
})

test_that("a verb that needs rows names two ways to go on, and one that changes a table its function", {
  tbl <- local_fixture_table(rows = 5)
  withr::local_package("dplyr", warn.conflicts = FALSE)
  other <- data.frame(id = 1L)
  for (x in list(tbl, icebergr_scan(tbl, limit = 3))) {
    needs <- list(
      arrange = quote(arrange(x, id)), mutate = quote(mutate(x, y = id)), summarise = quote(summarise(x, n = n())),
      group_by = quote(group_by(x, event)), slice_min = quote(slice_min(x, id)), slice_tail = quote(slice_tail(x)),
      left_join = quote(left_join(x, other, by = "id")), anti_join = quote(anti_join(x, other, by = "id")),
      transmute = quote(transmute(x, id)), add_count = quote(add_count(x, id)), reframe = quote(reframe(x, id))
    )
    for (verb in names(needs)) {
      err <- expect_error(eval(needs[[verb]]), class = "rlang_error", info = verb)
      expect_match(conditionMessage(err), paste0("collect(x) |> ", verb, "(...)"), fixed = TRUE)
      expect_match(conditionMessage(err), "icebergr_to_duckdb(x, con, \"t\")", fixed = TRUE)
      expect_equal(as.character(conditionCall(err)[[1L]]), verb)
    }
    expect_error(rows_upsert(x, other, by = "id"), "Use icebergr_upsert().", fixed = TRUE)
    expect_error(rows_append(x, other), "Use icebergr_append().", fixed = TRUE)
    expect_error(rows_delete(x, other, by = "id"), "Use icebergr_delete().", fixed = TRUE)
    expect_identical(ungroup(x), x)
  }
})

test_that("glimpse() shows values, and the number of rows if it is known", {
  tbl <- local_fixture_table(rows = 100)
  said <- capture.output(dplyr::glimpse(tbl, width = 60))
  expect_equal(said[1:2], c("Rows: 200", "Columns: 5"))
  expect_match(said[[3]], "^\\$ id +<int> 1, 2, 3")
  said <- capture.output(dplyr::glimpse(icebergr_scan(tbl, filter = id > 1000, select = c(n = "id")), width = 60))
  expect_equal(said[1:2], c("Rows: ??", "Columns: 1"))
  expect_match(said[[3]], "^\\$ n <int> 1001, 1002")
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
    expect_equal(names(scan), want, info = rlang::expr_text(e))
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
  # Before that, if_any() of no column was TRUE.
  if (packageVersion("dplyr") < "1.2.0") pushed <- setdiff(pushed, rlang::exprs(if_any(c(), is.na)))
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
  same(dplyr::count(tbl, h > 1), dplyr::count(d, h > 1))
  same(dplyr::count(tbl, big = amount > rate, g), dplyr::count(d, big = amount > rate, g))
  same(dplyr::count(tbl, .data[["g"]]), dplyr::count(d, .data[["g"]]))
  same(dplyr::count(tbl, dplyr::pick(dplyr::everything())), dplyr::count(d, dplyr::pick(dplyr::everything())))
})

test_that("a read that fails is an error of the verb that was called", {
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data.frame(id = 1:3, v = 4:6))
  file.remove(sub("^file://", "", icebergr_files(tbl)$file_path))
  called <- function(code) conditionCall(expect_error(code, class = "icebergr_error"))
  expect_equal(called(dplyr::collect(tbl)), quote(collect(tbl)))
  expect_equal(called(dplyr::pull(tbl, v)), quote(pull(tbl, v)))
  expect_equal(called(dplyr::distinct(tbl, v)), quote(distinct(tbl, v)))
  expect_equal(called(dplyr::collect(dplyr::filter(tbl, id > 1L)))[[1L]], quote(collect))
})
