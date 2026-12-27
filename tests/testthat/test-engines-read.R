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

  # Columns that are renamed, widened and moved, in files from before and after.
  for (version in 1:2) {
    name <- paste0("db.reshaped_v", version)
    first <- tibble::tibble(
      cust = 1:3, x = c(0.5, NA, 2), amount = c("1.25", NA, "-3.50"), Petal.Width = c("a", "b", NA),
      s = tibble::tibble(a = 1:3, b = c("p", "q", "r"))
    )
    tbl <- icebergr_write(catalog, name, first,
      types = c(x = "float", amount = "decimal(6, 2)"), format_version = version, sort_by = "cust"
    )
    tbl <- icebergr_update_schema(tbl,
      rename = c(customer = "cust", width = "Petal.Width", s.first = "s.a"),
      types = c(customer = "long", x = "double", amount = "decimal(20, 2)", s.first = "long"),
      move = c(width = "first", s.b = "first"), doc = c(customer = "a number"), add = data.frame(z = 1L)
    )
    tbl <- icebergr_append(tbl, tibble::tibble(
      width = "c", customer = 2^40, x = 0.1, amount = "123456789012.25",
      s = tibble::tibble(b = "t", first = 2^41), z = 7L
    ))
    tables[[name]] <- tibble::tibble(
      width = c("a", "b", NA, "c"), customer = c("1", "2", "3", "1099511627776"), x = c(0.5, NA, 2, 0.1),
      amount = c("1.25", NA, "-3.50", "123456789012.25"),
      s = sprintf("{b: %s, first: %s}", c("p", "q", "r", "t"), c("1", "2", "3", "2199023255552")),
      z = c(NA, NA, NA, 7L)
    )

    # Files with four ways to be partitioned, one of them not at all.
    name <- paste0("db.repartitioned_v", version)
    data <- data.frame(id = 1:16, day = as.Date("2026-01-20") + 0:15, g = rep(c("aa", "ab", "b", NA), 4))
    part <- split(data, rep(1:4, each = 4))
    tbl <- icebergr_write(catalog, name, part[[1]], partition_by = c("day(day)", "g"), format_version = version)
    tbl <- icebergr_update_partitions(tbl, add = c("month(day)", "bucket(4, id)"), drop = "day(day)")
    tbl <- icebergr_append(tbl, part[[2]])
    tbl <- icebergr_update_partitions(tbl, drop = icebergr_partitions(tbl)$name[icebergr_partitions(tbl)$transform != "void"])
    tbl <- icebergr_append(tbl, part[[3]])
    tbl <- icebergr_update_partitions(tbl, add = c("truncate(1, g)", "day(day)"))
    tbl <- icebergr_append(tbl, part[[4]])
    tables[[name]] <- data
    # And a column that partitioned it is gone.
    if (version == 2) {
      name <- "db.without_its_partition"
      tbl <- icebergr_write(catalog, name, part[[1]], partition_by = "g")
      tbl <- icebergr_update_schema(icebergr_update_partitions(tbl, drop = "g"), drop = "g")
      icebergr_append(tbl, part[[2]][c("id", "day")])
      tables[[name]] <- data[1:8, c("id", "day")]
    }
  }

  # A state that was gone back to, and what was added to that.
  tbl <- icebergr_write(catalog, "db.back", data.frame(id = 1:2))
  first <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_create_tag(tbl, "first", keep_for = as.difftime(100, units = "days"))
  tbl <- icebergr_create_branch(tbl, "audit", keep_snapshots = 3)
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  tbl <- icebergr_append(icebergr_rollback(tbl, first), data.frame(id = 4L))
  tables$db.back <- data.frame(id = c(1:2, 4L))

  # In format version 1 a field that is dropped has the type of its column from then on, a
  # date where the months before it were numbers. DuckDB takes a field's type from the last
  # manifest, and reads such a table or not by the order of its manifests.
  expect_engines_agree(catalog$warehouse, tables, skip = list(db.repartitioned_v1 = "DuckDB"))
})

test_that("a table whose rows were changed reads the same elsewhere", {
  skip_if_not_installed("bit64")
  catalog <- local_directory_catalog()
  tables <- skip <- list()
  # At random, as in test-model.R.
  first <- as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_FIRST", "1"))
  for (seed in first - 1L + 1:12) {
    name <- paste0("db.played", seed)
    tbl <- play_with_a_table(catalog, name, seed, steps = 15)$tbl
    # In R a struct without a value is one whose fields have none.
    tables[[name]] <- icebergr_collect(tbl, decimal = "character")
    tables[[name]][] <- lapply(tables[[name]], function(x) {
      if (is.data.frame(x)) sub("^[{]a: None, b: None[}]$", NA, as_engine_text(x)) else x
    })
    # See above: a partition field that was dropped in format version 1.
    if (any(icebergr_partitions(tbl)$transform == "void")) skip[[name]] <- "DuckDB"
  }
  expect_engines_agree(catalog$warehouse, tables, skip = skip)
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

test_that("files that were added read the same elsewhere", {
  python <- Sys.getenv("ICEBERGR_TEST_PYTHON")
  skip_if(!nzchar(python), "ICEBERGR_TEST_PYTHON names no Python")
  script <- test_path("..", "engines", "parquet_files.py")
  skip_if(!file.exists(script), "tests/engines is not in the built package")
  dir <- withr::local_tempdir()
  expect_equal(system2(python, shQuote(c("-I", script, dir))), 0)

  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tables <- list()
  # `like` has the columns. What `after` makes of the table is what the others are to see.
  put <- function(name, files, like, ..., after = identity) {
    tbl <- icebergr_create_table(catalog, name, like, ...)
    files <- list.files(dir, files, full.names = TRUE)
    files <- c(files[!dir.exists(files)], list.files(files[dir.exists(files)], recursive = TRUE, full.names = TRUE))
    tbl <- after(suppressMessages(icebergr_add_files(tbl, files)))
    expect_equal(nrow(icebergr_check(tbl)), 0)
    tables[[name]] <<- icebergr_collect(tbl, decimal = "character")
    tbl
  }

  put("db.types", "^types", foreign_types())
  put("db.groups", "^groups", data.frame(id = 1L, name = "", x = 1))
  put("db.changed", "^groups", data.frame(id = 1L, name = "", x = 1), after = function(tbl) {
    tbl <- suppressMessages(icebergr_delete(tbl, id == 2))
    tbl <- icebergr_update_schema(tbl, rename = c(label = "name"), types = c(id = "long"))
    icebergr_append(tbl, data.frame(id = 7, label = "new", x = NaN))
  })
  put("db.spark", "^int96", data.frame(id = 1L, at = Sys.time()))
  sales <- data.frame(region = "", day = Sys.Date(), id = 1L, amount = 1)
  for (writer in c("hive", "duckdb")) {
    tbl <- put(paste0("db.", writer), paste0("^", writer), sales, partition_by = c("region", "day"))
    expect_setequal(icebergr_collect(tbl)$region, c("north", "a/b=c", NA))
    expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = region == "a/b=c"))$id), 3:4)
  }
  put("db.v1", "^hive", sales, partition_by = c("region", "day"), format_version = 1)
  put("db.part", "^part", data.frame(id = 1L, amount = 1, kind = "", sold = Sys.Date(), gone = ""),
    partition_by = c("bucket(4, kind)", "month(sold)", "truncate(10, id)")
  )

  # Spark has no times of day.
  expect_engines_agree(catalog$warehouse, tables, skip = list(db.types = "Spark"))
})
