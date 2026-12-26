# What icebergr writes, read by DuckDB, PyIceberg and Spark.
#
# A table that icebergr reads back correctly can still be one that nobody else can
# read, so these tests write tables of every kind and have
# tests/engines/read_back.py compare what the other engines see with the data
# frames they were written from. They run where ICEBERGR_TEST_PYTHON names a Python
# that has duckdb and pyiceberg. With ICEBERGR_TEST_SPARK_JAR as well, Spark reads
# the tables too.

test_that("every type and every way to partition reads the same elsewhere", {
  catalog <- local_directory_catalog()
  tables <- list()
  put <- function(name, data, ...) {
    icebergr_write(catalog, name, data, ...)
    tables[[name]] <<- data
  }

  at <- as.POSIXct("2026-01-02 03:04:05", tz = "UTC") + c(0, 86400.5, NA, -2e9)
  put("db.plain", data.frame(
    i = c(1L, -5L, NA, .Machine$integer.max),
    d = c(0.5, -2, NA, 1e6),
    b = c(TRUE, FALSE, NA, TRUE),
    s = c("a", "\u00e9t\u00e9", NA, ""),
    day = as.Date(c("2026-01-02", "1969-12-31", NA, "2400-02-29")),
    at = at
  ))
  put("db.iris", transform(iris, Species = as.character(Species)), partition_by = "Petal.Width")
  put("db.sorted", data.frame(id = 1:6, g = rep(c("x", "y"), 3)), sort_by = c("g", "desc(id)"))

  odd <- c("event type", "event-type", "\u00e9v\u00e9nement", "9col", "a.b")
  for (i in seq_along(odd)) {
    data <- data.frame(id = 1:4, x = c("ab", "abc", NA, "b"))
    names(data)[[2]] <- odd[[i]]
    put(paste0("db.odd", i), data, partition_by = paste0("truncate(2, `", odd[[i]], "`)"))
  }
  for (transform in c("year(at)", "month(at)", "day(at)", "hour(at)", "bucket(4, id)", "void(id)", "id", "at")) {
    name <- paste0("db.by_", gsub("[^a-z0-9]+", "_", transform))
    put(name, data.frame(id = 1:4, at = at), partition_by = transform)
  }
  put("db.v1", data.frame(id = 1:3, g = c("a", "b", NA)), partition_by = "g", format_version = 1)
  put("db.zipped", data.frame(id = 1:3), properties = c("write.metadata.compression-codec" = "gzip"))
  put("db.nested", tibble::tibble(
    id = 1:3,
    s = tibble::tibble(x = c(1.5, NA, 2), t = tibble::tibble(y = c("a", NA, "c"))),
    l = list(c("a", "b"), character(), NULL),
    # No NULL here: PyIceberg reads one as an empty list, whoever wrote it.
    ls = list(data.frame(n = 1:2), data.frame(n = 3L), data.frame(n = 4:6))
  ), types = c("s.x" = "float", "ls.element.n" = "long"), doc = c("s.t.y" = "a letter"))

  expect_engines_agree(catalog$warehouse, tables)
})

test_that("a table that was changed after its first rows reads the same elsewhere", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.grown", data.frame(id = 1:2, old = c("a", "b")))
  tbl <- icebergr_update_schema(tbl, add = data.frame(new = double()), drop = "old")
  tbl <- icebergr_append(tbl, data.frame(id = 3L, new = 0.5))
  more <- tibble::tibble(id = 4L, new = 1, place = tibble::tibble(lat = 1.5))
  icebergr_append(tbl, more, evolve = TRUE)
  tables <- list(db.grown = tibble::tibble(id = 1:4, new = c(NA, NA, 0.5, 1), lat = c(NA, NA, NA, 1.5)))
  # A struct that is null is one null, not a struct of them.
  tables$db.grown$place <- ifelse(is.na(tables$db.grown$lat), NA, "{lat: 1.5}")
  tables$db.grown$lat <- NULL
  expect_engines_agree(catalog$warehouse, tables)
})

test_that("the table's settings are those of its Parquet files", {
  python <- Sys.getenv("ICEBERGR_TEST_PYTHON")
  skip_if(!nzchar(python), "ICEBERGR_TEST_PYTHON names no Python")
  catalog <- local_directory_catalog()
  data <- data.frame(id = seq_len(20000), x = seq_len(20000) / 8)
  looked <- function(...) {
    name <- paste0("db.", basename(tempfile("t")))
    tbl <- icebergr_write(catalog, name, data, ...)
    file <- sub("^file://", "", icebergr_files(tbl)$file_path)
    code <- paste(
      "import sys, pyarrow.parquet as pq; m = pq.ParquetFile(sys.argv[1]).metadata;",
      "c = m.row_group(0).column(0);",
      "print(m.num_row_groups, c.compression, c.has_dictionary_page)"
    )
    system2(python, c("-I", "-c", shQuote(code), shQuote(file)), stdout = TRUE)
  }
  expect_equal(looked(), "1 ZSTD True")
  small <- looked(properties = c(
    "write.parquet.row-group-size-bytes" = "65536", "write.parquet.compression-codec" = "gzip"
  ))
  expect_match(small, "^[1-9][0-9]* GZIP True$")
  expect_gt(as.integer(sub(" .*", "", small)), 1L)
  expect_match(looked(compression = "snappy", properties = c("write.parquet.compression-codec" = "gzip")), "SNAPPY")
})
