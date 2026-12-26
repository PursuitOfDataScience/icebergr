# A whole result as a tibble: read to its end in Rust, and handed over a few columns at a time.

many_rows <- function(n) {
  data <- tibble::tibble(
    id = seq_len(n),
    x = id / 3,
    # Text that repeats is converted at once, and text that differs when it is first used.
    few = rep_len(c("north", NA, "s\u00fcd", ""), n),
    many = replace(paste0("user \u00e9", id), seq(5, n, 7), NA),
    day = as.Date("2026-01-01") + id %% 300L,
    ok = rep_len(c(TRUE, FALSE, NA), n),
    s = tibble::tibble(a = id * 2L, b = paste0("b", id))
  )
  data$l <- lapply(seq_len(n), function(i) if (i %% 11L) paste0("l", seq_len(i %% 3L), i))
  data
}
plain <- function(x) {
  x <- as.list(x)
  x$l <- lapply(x$l, identity)
  x$s <- as.list(x$s)
  x
}

test_that("a result is the same however large its batches are", {
  data <- many_rows(5000)
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data, evolve = TRUE)
  for (batch_size in list(NULL, 7, 1024, 5000, 1e6)) {
    got <- icebergr_collect(icebergr_scan(tbl, batch_size = batch_size))
    expect_s3_class(got, c("tbl_df", "tbl", "data.frame"), exact = TRUE)
    expect_identical(names(got), names(data))
    expect_identical(plain(got), plain(data))
  }
  expect_identical(plain(icebergr_collect(icebergr_scan(tbl, limit = 3000))), plain(data[1:3000, ]))
  expect_identical(icebergr_collect(icebergr_scan(tbl, select = c("many", "id")))$many, data$many)
  none <- icebergr_collect(icebergr_scan(tbl, filter = id > 1e6))
  expect_identical(plain(none), plain(data[0, ]))
})

test_that("a column of text is an ordinary character vector", {
  n <- 20000
  data <- data.frame(id = seq_len(n), key = sprintf("key %05d", seq_len(n)))
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data)
  key <- function() icebergr_collect(tbl)$key

  # Used in part, changed, copied, and stored before it was used at all.
  x <- key()
  expect_identical(x[c(2, NA, 20000)], c("key 00002", NA, "key 20000"))
  y <- x
  y[[3]] <- "changed"
  expect_identical(x, data$key)
  expect_identical(y, replace(data$key, 3, "changed"))
  file <- withr::local_tempfile()
  saveRDS(key(), file)
  expect_identical(readRDS(file), data$key)
  expect_identical(unserialize(serialize(key(), NULL)), data$key)
  expect_identical(match(c("key 00007", "none"), key()), c(7L, NA))
  expect_identical(sort(rev(key())), data$key)
  expect_identical(vapply(split(key(), rep(1:2, n / 2)), length, 1L), c(`1` = 10000L, `2` = 10000L))

  # The table and its files are not needed any more.
  x <- key()
  unlink(file.path(sub("^file://", "", summary(tbl)$location)), recursive = TRUE)
  gc()
  expect_identical(x, data$key)
})

test_that("a column of text that has not been used can go to a forked process", {
  skip_on_os("windows")
  data <- data.frame(key = sprintf("key %05d", 1:20000))
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data)
  x <- icebergr_collect(tbl)$key
  got <- parallel::mclapply(1:2, function(i) x[seq(i, 20000, 2)], mc.cores = 2L)
  expect_identical(got, list(data$key[c(TRUE, FALSE)], data$key[c(FALSE, TRUE)]))
  expect_identical(x, data$key)
})

test_that("an error in a later batch is the error that it is", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3000))
  tbl <- icebergr_append(tbl, data.frame(id = 1:3000))
  files <- file.path(catalog$warehouse, parquet_files(catalog))
  expect_length(files, 2L)
  # Files are read in no particular order, so both of them end early.
  for (file in files) {
    bytes <- readBin(file, "raw", file.size(file))
    bytes[5:200] <- as.raw(0xff)
    writeBin(bytes, file)
  }
  expect_error(icebergr_collect(icebergr_scan(tbl, batch_size = 10)), class = "icebergr_error")
  expect_error(icebergr_scan_batches(icebergr_scan(tbl, batch_size = 10), nrow), class = "icebergr_error")
  file.remove(files)
  expect_error(icebergr_collect(tbl), "Failed to open file", class = "icebergr_error")
})

test_that("batches have fewer rows where rows are large, unless a size is asked for", {
  sizes <- function(tbl, ...) unlist(icebergr_scan_batches(icebergr_scan(tbl, ...), nrow))
  catalog <- local_directory_catalog()
  small <- icebergr_write(catalog, "db.small", data.frame(id = 1:10000))
  expect_identical(sizes(small), c(8192L, 1808L))
  expect_identical(sizes(small, batch_size = 6000), c(6000L, 4000L))
  long <- paste0(strrep("x", 5000), 1:1500)
  large <- icebergr_write(catalog, "db.large", data.frame(id = 1:1500, long = long), compression = "uncompressed")
  expect_identical(sizes(large), c(1024L, 476L))
  expect_identical(sizes(large, batch_size = 1200), c(1200L, 300L))
  expect_identical(sizes(small, limit = 5), 5L)
})
