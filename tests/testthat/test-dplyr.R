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
