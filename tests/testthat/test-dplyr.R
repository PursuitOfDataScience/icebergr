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
