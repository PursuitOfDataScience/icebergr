# The order in which rows come back, and files that several threads decode.

# A table in format version `version` that got one row of `data` with each append, or `rows`.
appended <- function(data, rows = 1L, version = 2, ...) {
  catalog <- local_directory_catalog(parent.frame())
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data, format_version = version, ...)
  for (at in split(seq_len(nrow(data)), (seq_len(nrow(data)) - 1L) %/% rows)) {
    tbl <- icebergr_append(tbl, data[at, , drop = FALSE])
  }
  tbl
}

test_that("rows come back in the order in which they were appended", {
  skip_on_cran()
  data <- data.frame(id = 1:40, side = rep(c("b", "a"), 20))
  for (version in 1:3) {
    tbl <- appended(data, version = version)
    expect_equal(icebergr_collect(tbl), data, ignore_attr = TRUE)
    expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl))), 40)
    expect_equal(icebergr_collect(icebergr_scan(tbl, limit = 7))$id, 1:7)
    expect_equal(icebergr_collect(icebergr_scan(tbl, filter = side == "a", limit = 7))$id, 2 * 1:7)
    expect_equal(as.data.frame(nanoarrow::as_nanoarrow_array_stream(tbl))$id, 1:40)
    seen <- NULL
    icebergr_scan_batches(tbl, function(batch) seen <<- c(seen, batch$id))
    expect_equal(seen, 1:40)
  }
  # Those of one append are in the order of their partitions.
  tbl <- appended(data, rows = 10, partition_by = "side")
  expect_equal(icebergr_collect(tbl)$id, unlist(lapply(0:3, function(i) 10 * i + c(2 * 1:5, 2 * 1:5 - 1))))
  # A new version of rows is as old as the change that made it.
  tbl <- suppressMessages(icebergr_delete(appended(data, rows = 10), id == 5))
  expect_equal(icebergr_collect(tbl)$id, c(11:40, setdiff(1:10, 5)))
})

test_that("small manifests become one when there are many of them", {
  data <- data.frame(id = 1:12)
  manifests <- function(...) {
    tbl <- appended(data, properties = c(...))
    expect_equal(icebergr_collect(tbl)$id, 1:12)
    expect_true(all(icebergr_snapshots(tbl)$operation == "append"))
    expect_equal(sum(icebergr_snapshots(tbl)$added_records), 12)
    nrow(icebergr_manifests(tbl))
  }
  expect_silent(few <- manifests("commit.manifest.min-count-to-merge" = "3"))
  expect_lte(few, 3)
  expect_equal(manifests(), 12)
  expect_equal(manifests("commit.manifest.min-count-to-merge" = "3", "commit.manifest-merge.enabled" = "false"), 12)
})

test_that("a limit opens no more files than it needs", {
  tbl <- appended(data.frame(id = 1:9), rows = 3)
  planned <- function(...) sum(icebergr_scan_plan(icebergr_scan(tbl, ...))$record_count)
  expect_equal(c(planned(), planned(limit = 3), planned(limit = 4), planned(limit = 100)), c(9, 3, 6, 9))
  # Which files have the rows that a filter wants is not known before they are read.
  expect_equal(planned(filter = id != 2, limit = 1), 9)
  unlink(icebergr_scan_plan(icebergr_scan(tbl))$data_file_path[[3]])
  expect_equal(icebergr_collect(icebergr_scan(tbl, limit = 6))$id, 1:6)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, limit = 0))), 0)
  expect_error(icebergr_collect(icebergr_scan(tbl, limit = 7)), class = "icebergr_error")
})

test_that("a file that several threads decode has the same rows in the same order", {
  skip_if_not_installed("bit64")
  skip_if_not_installed("blob")
  skip_if_not_installed("hms")
  n <- 3000L
  data <- tibble::as_tibble(lapply(edge_values(), function(x) rep(x, length.out = n)))
  # Long text is for other tests.
  data$string <- substr(data$string, 1, 20)
  data$id <- seq_len(n)
  data$x <- withr::with_seed(1, stats::runif(n))
  data$text <- sprintf("%.15f", data$x)
  data$list <- lapply(seq_len(n), function(i) if (i %% 7) seq_len(i %% 4))
  data$struct <- tibble::tibble(a = data$id, b = data$string)
  tbl <- appended(data,
    rows = 2000L,
    properties = c("write.parquet.row-group-size-bytes" = "8192", "write.parquet.page-row-limit" = "100")
  )
  # Several row groups in each file.
  expect_gt(min(icebergr_files(tbl)$file_size_in_bytes), 3 * 8192)
  scans <- list(
    icebergr_scan(tbl),
    icebergr_scan(tbl, select = rev(names(data))),
    icebergr_scan(tbl, select = "id"),
    icebergr_scan(tbl, select = c("_pos", "string", "_file", "id")),
    icebergr_scan(tbl, filter = id > 990 & string != "a" & x < 0.7),
    icebergr_scan(tbl, filter = is.na(int), select = c("double", "_pos")),
    icebergr_scan(tbl, filter = id < 0),
    icebergr_scan(tbl, limit = 2500),
    icebergr_scan(tbl, batch_size = 7, select = c("list", "id"))
  )
  whole <- lapply(scans, icebergr_collect)
  expect_equal(whole[[1]]$id, data$id)
  # Files are cut from four megabytes on.
  withr::local_envvar(ICEBERGR_TEST_LARGE_FILE = "0")
  expect_identical(lapply(scans, icebergr_collect), whole)
  streamed <- lapply(scans, function(scan) {
    parts <- list()
    icebergr_scan_batches(scan, function(batch) parts[[length(parts) + 1L]] <<- batch[["id"]])
    unlist(parts)
  })
  expect_equal(streamed[c(1, 2, 3, 5, 8, 9)], lapply(whole[c(1, 2, 3, 5, 8, 9)], `[[`, "id"))
})

test_that("an error in a file that is read ahead comes in its turn", {
  tbl <- appended(data.frame(id = 1:9), rows = 3)
  file <- icebergr_scan_plan(icebergr_scan(tbl))$data_file_path[[2]]
  writeLines(strrep("not Parquet ", 100), file)
  seen <- NULL
  error <- expect_error(
    icebergr_scan_batches(tbl, function(batch) seen <<- c(seen, batch$id)),
    class = "icebergr_error"
  )
  expect_equal(seen, 1:3)
  expect_match(conditionMessage(error), basename(file), fixed = TRUE)
  # What went before is fine, and so is the session.
  expect_equal(icebergr_collect(icebergr_scan(tbl, limit = 3))$id, 1:3)
})
