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

  expect_engines_agree(catalog$warehouse, tables)
})

test_that("a table that was changed after its first rows reads the same elsewhere", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.grown", data.frame(id = 1:2, old = c("a", "b")))
  tbl <- icebergr_update_schema(tbl, add = data.frame(new = double()), drop = "old")
  tbl <- icebergr_append(tbl, data.frame(id = 3L, new = 0.5))
  tables <- list(db.grown = data.frame(id = 1:3, new = c(NA, NA, 0.5)))
  expect_engines_agree(catalog$warehouse, tables)
})
