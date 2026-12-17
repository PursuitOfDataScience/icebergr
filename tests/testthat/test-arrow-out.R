# Data leaving icebergr as Arrow: streams and batch callbacks.

test_that("a scan becomes a nanoarrow stream of Iceberg's own types", {
  tbl <- local_fixture_table(rows = 10)
  stream <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl, filter = id > 1000, select = c("id", "day")))
  expect_s3_class(stream, "nanoarrow_array_stream")
  df <- nanoarrow::convert_array_stream(stream)
  expect_equal(sort(df$id), 1001:1010)
  expect_equal(nanoarrow::as_nanoarrow_array_stream(tbl)$get_schema()$children$id$format, "i")
})

test_that("batches are processed one at a time, in bounded memory", {
  tbl <- local_fixture_table(rows = 50)
  sizes <- icebergr_scan_batches(icebergr_scan(tbl, batch_size = 20), nrow)
  expect_equal(sum(unlist(sizes)), 100L)
  expect_true(all(unlist(sizes) <= 20L))
  # Extra arguments go to `fun`, and a limit is honoured.
  firsts <- icebergr_scan_batches(icebergr_scan(tbl, batch_size = 20, limit = 30), function(b, col) b[[col]][[1]], col = "id")
  expect_lte(length(firsts), 2L)
  total <- icebergr_scan_batches(icebergr_scan(tbl, limit = 30), nrow)
  expect_equal(sum(unlist(total)), 30L)
})

test_that("batches can be Arrow arrays, and NULL results are kept in place", {
  tbl <- local_fixture_table(rows = 10)
  arrays <- icebergr_scan_batches(tbl, function(a) class(a)[[1]], as = "arrow")
  expect_true(all(unlist(arrays) == "nanoarrow_array"))
  nulls <- icebergr_scan_batches(tbl, function(b) NULL)
  expect_true(length(nulls) >= 2L)
  expect_true(all(vapply(nulls, is.null, logical(1))))
})

test_that("head() and limit read only as much as asked", {
  tbl <- local_fixture_table(rows = 10)
  expect_equal(nrow(icebergr_collect(head(tbl, 3))), 3L)
  expect_equal(nrow(icebergr_collect(head(icebergr_scan(tbl, limit = 2), 5))), 2L)
})
