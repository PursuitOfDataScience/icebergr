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

test_that("batches that nothing uses any more are let go while the scan goes on", {
  # 190 MB of text, of which R sees a pointer for each batch.
  data <- data.frame(id = 1:3000, text = strrep("x", 65536))
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data)
  gone <- 0L
  read <- icebergr_scan_batches(icebergr_scan(tbl, batch_size = 10), function(array) {
    reg.finalizer(array, function(x) gone <<- gone + 1L)
    gone
  }, as = "arrow")
  expect_length(read, 300L)
  expect_gt(read[[300L]], 100L)
})

test_that("a batch is let go once it is converted, and its text is not", {
  text <- c("a", NA, "\u00e9t\u00e9", strrep("long", 20))
  data <- tibble::tibble(id = 1:4, text = text, s = tibble::tibble(x = rev(text)))
  data$l <- list("b", NULL, text, character())
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data)
  stream <- scan_stream(icebergr_scan(tbl))
  ptype <- collect_ptype(stream$get_schema())
  array <- stream$get_next()
  batch <- convert_batch(array, ptype)
  # Else R finds the memory of its text only when it looks through everything, and a scan of a
  # large table took a gigabyte.
  expect_false(nanoarrow::nanoarrow_pointer_is_valid(array))
  rm(array, stream)
  gc()
  expect_identical(batch$text, text)
  expect_identical(batch$s$x, rev(text))
  expect_identical(as.list(batch$l), data$l)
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

test_that("whatever reads a limited scan gets that many rows", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.from", data.frame(id = 1:20))
  tbl <- icebergr_append(tbl, data.frame(id = 21:40))
  rows <- function(stream) sum(vapply(nanoarrow::collect_array_stream(stream), function(a) a$length, 1))
  for (limit in c(0, 1, 5, 20, 23, 40, 41, 1e12)) {
    want <- min(limit, 40)
    scan <- icebergr_scan(tbl, limit = limit, batch_size = 7)
    expect_equal(nrow(icebergr_collect(scan)), want)
    expect_equal(rows(nanoarrow::as_nanoarrow_array_stream(scan)), want)
    for (as in c("arrow", "tibble")) {
      sizes <- unlist(icebergr_scan_batches(scan, function(b) if (as == "arrow") b$length else nrow(b), as = as))
      expect_equal(sum(sizes), want)
      expect_true(all(sizes > 0))
    }
    if (limit > 0) {
      copy <- icebergr_write(catalog, paste0("db.to", format(limit, scientific = FALSE)), scan)
      expect_equal(icebergr_count(copy), want)
    }
  }
})

test_that("a table can be made from a scan, with the types it has", {
  catalog <- local_directory_catalog()
  from <- icebergr_write(catalog, "db.from",
    data.frame(id = c("f79c3e09-677c-4bbd-a479-3f349cb785e7", NA), amount = c(1.25, NA), n = 1:2),
    types = c(id = "uuid", amount = "decimal(38, 2)"), required = "n"
  )
  to <- icebergr_write(catalog, "db.to", from)
  expect_equal(icebergr_schema(to)$type, c("uuid", "decimal(38, 2)", "int"))
  expect_equal(icebergr_schema(to)$required, c(FALSE, FALSE, TRUE))
  expect_equal(icebergr_collect(to, decimal = "character"), icebergr_collect(from, decimal = "character"))
  # A stream can be read once. The second time there is nothing in it.
  stream <- nanoarrow::as_nanoarrow_array_stream(from)
  to <- icebergr_append(to, stream)
  expect_equal(icebergr_count(to), 4)
  expect_error(icebergr_append(to, stream), "released|already")
})
