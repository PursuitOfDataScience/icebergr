# Tables that changed after data was written to them: columns renamed, widened,
# moved and added. Each of these returned wrong rows or wrong values without an error
# on iceberg-rust 0.11, so each test reads files from before and after the change
# together. test-engines.R reads tables that Spark and PyIceberg changed.

test_that("renamed and moved columns keep their own values", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(paid = c(10, 20), refund = c(1, 2), k = 1:2))

  # Names, types and positions no longer line up with the file. Only the field ids do.
  tbl <- icebergr_update_schema(tbl, rename = c(payment = "paid"), move = c(refund = "first"))
  tbl <- icebergr_append(tbl, data.frame(refund = 3, payment = 30, k = 3L))
  got <- icebergr_collect(tbl)
  expect_named(got, c("refund", "payment", "k"))
  got <- got[order(got$k), ]
  expect_equal(got$payment, c(10, 20, 30))
  expect_equal(got$refund, c(1, 2, 3))
  got <- icebergr_collect(icebergr_scan(tbl, select = c("payment", "refund"), filter = k == 1L))
  expect_equal(got$payment, 10)
  expect_equal(got$refund, 1)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = payment > 15))$k), 2:3)
  expect_error(icebergr_scan(tbl, filter = paid > 15), "paid")
})

test_that("two columns that swapped names keep their own values", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(a = 1:3, b = 11:13))
  tbl <- icebergr_update_schema(tbl, rename = c(b = "a", a = "b"))
  got <- icebergr_collect(tbl)
  expect_equal(sort(got$b), 1:3)
  expect_equal(sort(got$a), 11:13)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = a > 11L))$b), 2:3)
})

test_that("a name can be used again for another column", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, x = c("a", "b")))
  tbl <- icebergr_update_schema(tbl, drop = "x", add = data.frame(x = double()))
  expect_equal(icebergr_schema(tbl)$field_id, c(1L, 3L))
  tbl <- icebergr_append(tbl, data.frame(id = 3L, x = 0.5))
  got <- icebergr_collect(tbl)
  expect_equal(got$x[order(got$id)], c(NA, NA, 0.5))
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = !is.na(x)))$id, 3L)
})

test_that("filters on a widened column keep the rows written before it", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  n <- 3000L
  # Several row groups in a file, and several pages in each: every kind of statistics
  # was written with the narrower type.
  tbl <- icebergr_create_table(
    catalog, "db.t", data.frame(id = integer(), x = double(), d = character()),
    types = c(x = "float", d = "decimal(6, 2)"),
    properties = c(
      "write.parquet.row-group-size-bytes" = "8192", "write.parquet.page-row-limit" = "100"
    )
  )
  before <- data.frame(id = seq_len(n), x = seq_len(n) / 4, d = sprintf("%.2f", seq_len(n) / 4))
  before$x[c(5, 2000)] <- NA
  tbl <- icebergr_append(tbl, before)
  tbl <- icebergr_update_schema(tbl, types = c(id = "long", x = "double", d = "decimal(20, 2)"))
  expect_equal(icebergr_schema(tbl)$type, c("long", "double", "decimal(20, 2)"))
  after <- data.frame(id = c(2^33, 7000), x = c(0.1, NA), d = c("123456789012.25", NA))
  tbl <- icebergr_append(tbl, after)
  data <- rbind(before, after)
  data$d <- as.numeric(data$d)
  expect_filters_agree(tbl, data, rlang::exprs(
    id < 2^31, id != 2, id %in% c(1, 1500, 2^33), !(id %in% c(1, 1500, 2^33)), id >= 2999,
    id == 2^33, id > 2^33, id <= 1.5,
    x < 2, x == 2.5, x == 0.1, x != 2.5, x > 749.75, is.na(x), !is.na(x) & x <= 0.25,
    d == 2.5, d > 749, d <= 0.25, d %in% c(100.25, 123456789012.25), is.na(d)
  ))
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = id < 2^31)), n + 1)
  got <- icebergr_collect(tbl)
  got <- got[order(as.numeric(got$id)), ]
  expect_equal(got$x, data$x[order(data$id)])
})

test_that("a widened column that partitions the table still prunes to its rows", {
  catalog <- local_directory_catalog()
  data <- data.frame(id = c(1L, 2L, 3L, 25L, -7L, NA))
  for (by in c("id", "bucket(4, id)", "truncate(10, id)")) {
    name <- paste0("db.", basename(tempfile("t")))
    tbl <- icebergr_write(catalog, name, data, partition_by = by)
    tbl <- icebergr_update_schema(tbl, types = c(id = "long"))
    tbl <- icebergr_append(tbl, data.frame(id = c(3, 2^33)))
    all <- data.frame(id = c(data$id, 3, 2^33))
    expect_filters_agree(tbl, all, rlang::exprs(
      id == 3, id >= 3, id < 3, id != 3, id %in% c(-7, 2^33), id == 2^33, is.na(id), !is.na(id)
    ))
    # Pruned as well as right: the files that have a 3, or are in one partition with it.
    expect_lte(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = id == 2^33))), 2L)
  }
  expect_equal(nrow(icebergr_check(tbl)), 0L)
})

test_that("columns whose names have a dot change like any other", {
  catalog <- local_directory_catalog()
  data <- transform(iris[c(1, 60, 120), ], Species = as.character(Species))
  rownames(data) <- NULL
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.iris", data, types = c(Petal.Width = "float"))
  data$Petal.Width <- c(0.25, 1.5, 2)
  tbl <- icebergr_append(tbl, data)
  tbl <- icebergr_update_schema(
    tbl,
    add = data.frame(Petal.Area = double()), drop = "Sepal.Width",
    rename = c(Petal.Size = "Petal.Length", width = "Petal.Width"), types = c(width = "double"),
    move = c(Species = "before:Sepal.Length", Petal.Area = "after:Species"),
    doc = c(Petal.Size = "in cm")
  )
  expect_equal(icebergr_schema(tbl)$name, c("Species", "Petal.Area", "Sepal.Length", "Petal.Size", "width"))
  expect_equal(icebergr_schema(tbl)$doc[[4]], "in cm")
  got <- icebergr_collect(icebergr_scan(tbl, filter = Petal.Size > 2))
  expect_setequal(got$Species, c("versicolor", "virginica"))
  got <- icebergr_collect(tbl)
  expect_setequal(got$width, data$Petal.Width)
})

test_that("a field inside a column is renamed, widened, moved and documented", {
  catalog <- local_directory_catalog()
  data <- tibble::tibble(
    k = 1:3,
    st = tibble::tibble(a = 1:3, b = c("x", NA, "z")),
    ls = list(data.frame(n = 1:2, m = c("p", "q")), NULL, data.frame(n = 3L, m = NA_character_))
  )
  tbl <- icebergr_write(catalog, "db.t", data)
  tbl <- icebergr_update_schema(
    tbl,
    rename = c(st.first = "st.a", count = "ls.element.n"),
    types = c(st.first = "long", ls.element.count = "long"),
    move = c(st.b = "first"),
    doc = c(st.first = "It was a.")
  )
  expect_equal(icebergr_schema(tbl)$type, c(
    "int", "struct<b: string, first: long>", "list<struct<count: long, m: string>>"
  ))
  tbl <- icebergr_append(tbl, tibble::tibble(
    k = 4L, st = tibble::tibble(b = "w", first = 2^33), ls = list(data.frame(count = 2^34, m = "r"))
  ))
  got <- icebergr_collect(tbl)
  got <- got[order(got$k), ]
  expect_named(got$st, c("b", "first"))
  expect_equal(got$st$b, c("x", NA, "z", "w"))
  expect_equal(as.numeric(got$st$first), c(1:3, 2^33))
  expect_equal(as.numeric(got$ls[[1]]$count), 1:2)
  expect_null(got$ls[[2]])
  expect_equal(as.numeric(got$ls[[4]]$count), 2^34)
  # And a field that goes, with one that comes.
  tbl <- icebergr_update_schema(tbl, drop = "st.b", add = data.frame(b = logical()), parent = "st")
  got <- icebergr_collect(tbl)
  expect_equal(icebergr_schema(tbl)$type[[2]], "struct<first: long, b: boolean>")
  expect_equal(got$st$b, rep(NA, 4L))
})

test_that("a column can have missing values from now on, and identify rows or not", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = 1L, x = 1), required = c("id", "x"))
  tbl <- icebergr_update_schema(tbl, identifier = "id")
  expect_equal(icebergr_schema(tbl)$identifier, c(TRUE, FALSE))
  expect_error(icebergr_append(tbl, data.frame(id = 1L, x = NA_real_)), "\"x\"")
  tbl <- icebergr_update_schema(tbl, optional = "x")
  expect_equal(icebergr_schema(tbl)$required, c(TRUE, FALSE))
  tbl <- icebergr_append(tbl, data.frame(id = 1:2, x = c(NA, 1)))
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(x))), 1)
  expect_error(icebergr_update_schema(tbl, drop = "id"), "identifies the table's rows")
  tbl <- icebergr_update_schema(tbl, drop = "id", identifier = character())
  expect_equal(icebergr_schema(tbl)$name, "x")
  expect_false(any(icebergr_schema(tbl)$identifier))
})

test_that("an earlier state shows the columns that it had", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, note = c("a", "b")))
  first <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_update_schema(tbl, rename = c(text = "note"), types = c(id = "long"))
  tbl <- icebergr_append(tbl, data.frame(id = 3, text = "c"))
  then <- icebergr_collect(icebergr_scan(tbl, snapshot_id = first, filter = note == "b"))
  expect_identical(as.data.frame(then), data.frame(id = 2L, note = "b"))
  expect_equal(icebergr_schema(tbl, first)$name, c("id", "note"))
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = text == "b"))), 1L)
})

test_that("a table goes back to the columns that it had before", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, note = c("a", "b")))
  for (i in 1:2) {
    tbl <- icebergr_update_schema(tbl, rename = c(text = "note"))
    tbl <- icebergr_update_schema(tbl, rename = c(note = "text"))
  }
  expect_equal(icebergr_schema(tbl)$name, c("id", "note"))
  expect_setequal(icebergr_collect(tbl)$note, c("a", "b"))
  # Two schemas, though there were four changes.
  json <- paste(readLines(tbl$metadata_location, warn = FALSE), collapse = "")
  expect_length(gregexpr('"schema-id":', json, fixed = TRUE)[[1]], 2L + 1L)
})

test_that("a change of columns that cannot be read is refused in R", {
  tbl <- local_fixture_table(rows = 2)
  expect_error(icebergr_update_schema(tbl, rename = "id"), "`rename` must be a fully named")
  expect_error(icebergr_update_schema(tbl, doc = NA), "`doc` must be a fully named character vector.", fixed = TRUE)
  expect_error(icebergr_update_schema(tbl, doc = c("a", NA)), "`doc` must be a fully named")
  expect_error(icebergr_update_schema(tbl, types = c(id = NA)), "`types` must be a fully named")
  expect_error(icebergr_update_schema(tbl, move = c(id = "up")), "Cannot read \"up\" in `move`")
  expect_error(icebergr_update_schema(tbl, move = c(id = "after:")), "Cannot read \"after:\" in `move`")
  expect_error(icebergr_update_schema(tbl, move = c(id = "first:day")), "Cannot read \"first:day\" in `move`")
  expect_error(icebergr_update_schema(tbl, parent = "id"), "which has none")
  expect_error(icebergr_update_schema(tbl, add = "id"), "must be a data frame, or an Arrow schema")
  # A name that is neither in the table nor new is not passed over.
  expect_error(icebergr_update_schema(tbl, doc = c(idd = "x")), "Cannot document \"idd\"")
  expect_error(icebergr_update_schema(tbl, types = c(idd = "long")), "Cannot change the type of \"idd\"")
  expect_error(
    icebergr_update_schema(tbl, add = data.frame(z = 1L), types = c(idd = "long")),
    "Cannot change the type of \"idd\""
  )
  # A name with a colon in it can be what a column goes beside.
  tbl <- icebergr_update_schema(tbl, add = stats::setNames(data.frame(1L), "a:b"))
  tbl <- icebergr_update_schema(tbl, move = c(id = "after:a:b"))
  expect_equal(utils::tail(icebergr_schema(tbl)$name, 2L), c("a:b", "id"))
})

test_that("a new column's type and documentation are found by either of its names", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", tibble::tibble(id = 1L, st = tibble::tibble(a = 1L)))
  tbl <- icebergr_update_schema(
    tbl,
    add = data.frame(b = double(), c = double(), a.b = double()), parent = "st",
    types = c(b = "float", st.c = "float", id = "long"), doc = c(st.b = "one", c = "two", st.a = "three")
  )
  expect_equal(icebergr_schema(tbl)$type, c("long", "struct<a: int, b: float, c: float, a.b: double>"))
  json <- paste(readLines(tbl$metadata_location, warn = FALSE), collapse = "")
  for (doc in c("one", "two", "three")) expect_match(json, paste0('"doc":"', doc, '"'), fixed = TRUE)
})

test_that("a field added inside a struct leaves the older files readable", {
  catalog <- local_directory_catalog()
  first <- tibble::tibble(k = 1:2, st = tibble::tibble(a = 1:2, b = c("x", "y")))
  tbl <- icebergr_write(catalog, "db.t", first)
  tbl <- icebergr_update_schema(tbl, add = data.frame(c = numeric()), parent = "st")
  # Before any file has the field, and after one has.
  got <- icebergr_collect(tbl)
  expect_equal(got$st$b[order(got$k)], c("x", "y"))
  expect_true(all(is.na(got$st$c)))
  tbl <- icebergr_append(
    tbl, tibble::tibble(k = 3L, st = tibble::tibble(a = 3L, b = "z", c = 0.5))
  )
  got <- icebergr_collect(tbl)
  got <- got[order(got$k), ]
  expect_named(got$st, c("a", "b", "c"))
  expect_equal(got$st$a, 1:3)
  expect_equal(got$st$b, c("x", "y", "z"))
  expect_equal(got$st$c, c(NA, NA, 0.5))
})

test_that("a filter on a field of a struct has the rows from before the field was changed", {
  catalog <- local_directory_catalog()
  first <- tibble::tibble(id = 1:4, st = tibble::tibble(a = c(1L, 5L, NA, 7L), b = c("x", "y", "z", NA)))
  tbl <- icebergr_write(catalog, "db.t", first)
  tbl <- icebergr_update_schema(tbl, add = data.frame(c = numeric()), parent = "st")
  tbl <- icebergr_update_schema(tbl, rename = c(st.n = "st.a"), types = c(st.n = "long"), move = c(st.b = "last"))
  later <- tibble::tibble(id = 5:6, st = tibble::tibble(n = c(2^33, 1), c = c(0.5, NA), b = c("x", "w")))
  tbl <- icebergr_append(tbl, later)
  data <- tibble::tibble(id = 1:6, st = tibble::tibble(
    n = c(first$st$a, later$st$n), c = c(rep(NA, 4L), later$st$c), b = c(first$st$b, later$st$b)
  ))
  # In a file without the field it is missing.
  expect_filters_agree(tbl, data, rlang::exprs(
    st$n > 1, st$n > 2^32, st$n == 5, !(st$n > 1), is.na(st$n), st$n %in% c(7, 2^33), !(st$n %in% c(7, 2^33)),
    st$c < 1, st$c <= 0.5, st$c > 0, !(st$c > 0), st$c != 2, is.na(st$c), !is.na(st$c), is.nan(st$c),
    st$c %in% 0.5, !(st$c %in% 0.5), st$c %in% c(0.5, NA), st$b == "x", !startsWith(st$b, "x"),
    st$c > 0 | st$n < 6, st$b == "x" & is.na(st$c)
  ))
  # A field that is gone, and one that has taken its name.
  tbl <- icebergr_update_schema(tbl, drop = "st.b", add = data.frame(b = integer()), parent = "st")
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(st$b))), 6)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = st$b < 100L)), 0)
  # The state before that still has it.
  before <- icebergr_snapshots(tbl)$snapshot_id[[2L]]
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = st$b == "x", snapshot_id = before))$id, c(1L, 5L))
})

test_that("day partitions of times before 1970 are found by a filter", {
  catalog <- local_directory_catalog()
  at <- as.POSIXct(c("1969-12-30 12:00:00", "1969-12-31 23:59:59", "1970-01-01 00:00:01"), tz = "UTC") + 0.5
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, at = at), partition_by = "day(at)")
  for (i in 1:3) {
    one <- at[[i]]
    expect_equal(icebergr_collect(icebergr_scan(tbl, filter = at == one))$id, i)
    expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = at <= one))$id), 1:i)
    expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = at >= one))$id), i:3)
    # Pruned as well as right: one day is one file.
    expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = at == one))), 1L)
  }
})

test_that("times before 1970 can partition a table and be listed as bounds", {
  catalog <- local_directory_catalog()
  at <- as.POSIXct(c("1969-12-31 23:59:59", "1901-01-01 00:00:00", "1970-01-02 00:00:00"), tz = "UTC")
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, at = at), partition_by = "at")
  files <- icebergr_files(tbl)
  expect_equal(nrow(files), 3L)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = at < !!at[[3]]))$id), 1:2)
})

test_that("a prefix with an accent finds its truncate partition", {
  catalog <- local_directory_catalog()
  city <- c("\u00c9vry", "\u00c9vian", "Evry", "\u00c9pinal", "\u4e0a\u6d77\u5e02\u533a", NA)
  tbl <- icebergr_write(
    catalog, "db.t", data.frame(id = seq_along(city), city = city),
    partition_by = "truncate(3, city)"
  )
  ids <- function(scan) sort(icebergr_collect(scan)$id)
  for (prefix in c("\u00c9", "\u00c9v", "\u00c9vr", "\u00c9vry", "E", "\u4e0a", "\u4e0a\u6d77\u5e02\u533a")) {
    expect_equal(
      ids(icebergr_scan(tbl, filter = startsWith(city, !!prefix))),
      which(startsWith(city, prefix)),
      info = prefix
    )
  }
  expect_equal(ids(icebergr_scan(tbl, filter = city == "\u00c9vian")), 2L)
})

test_that("a decimal column under a truncate partition can be filtered", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  price <- c("1.05", "1.99", "12.34", "-3.21", NA)
  tbl <- icebergr_create_table(
    catalog, "db.t", data.frame(id = integer(), price = character()),
    types = c(price = "decimal(9, 2)"), partition_by = "truncate(100, price)"
  )
  tbl <- icebergr_append(tbl, data.frame(id = 1:5, price = price))
  ids <- function(scan) sort(icebergr_collect(scan)$id)
  value <- as.numeric(price)
  expect_equal(ids(icebergr_scan(tbl, filter = price > 1.5)), which(value > 1.5))
  expect_equal(ids(icebergr_scan(tbl, filter = price <= 1.05)), which(value <= 1.05))
  expect_equal(ids(icebergr_scan(tbl, filter = price == 12.34)), 3L)
  expect_equal(ids(icebergr_scan(tbl, filter = price < 0)), 4L)
})

test_that("rows are still selected right where row group statistics cannot decide", {
  # iceberg-rust 0.11 dropped every row of an ordering comparison on a decimal,
  # and could not read the page index of a uuid or fixed column at all, so row
  # selection used to be turned off for them.
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  n <- 5000L
  uuids <- sprintf("00000000-0000-4000-8000-%012x", sample.int(n))
  tbl <- icebergr_create_table(
    catalog, "db.t", data.frame(id = integer(), d = character(), u = character()),
    types = c(d = "decimal(12, 3)", u = "uuid"),
    properties = c("write.parquet.page-row-limit" = "100")
  )
  d <- sprintf("%.3f", (seq_len(n) * 7919) %% 10007 / 8)
  tbl <- icebergr_append(tbl, data.frame(id = seq_len(n), d = d, u = uuids))
  ids <- function(scan) sort(icebergr_collect(scan)$id)
  value <- as.numeric(d)
  expect_equal(ids(icebergr_scan(tbl, filter = d > 1200)), which(value > 1200))
  expect_equal(ids(icebergr_scan(tbl, filter = d <= 3.125)), which(value <= 3.125))
  expect_equal(ids(icebergr_scan(tbl, filter = d == 100.5)), which(value == 100.5))
  one <- uuids[[17]]
  expect_equal(ids(icebergr_scan(tbl, filter = u == one)), 17L)
  expect_equal(ids(icebergr_scan(tbl, filter = u %in% !!uuids[c(3, 4000)])), c(3L, 4000L))
  expect_equal(length(ids(icebergr_scan(tbl, filter = u != one))), n - 1L)
})

# Edit a table's newest metadata file by hand and register the result.
edit_metadata <- function(warehouse, table, edit) {
  files <- list.files(warehouse, pattern = "metadata\\.json$", recursive = TRUE, full.names = TRUE)
  newest <- files[order(file.mtime(files))][length(files)]
  json <- paste(readLines(newest, warn = FALSE), collapse = "")
  replaced <- edit(json)
  stopifnot(!identical(replaced, json))
  path <- file.path(dirname(newest), metadata_file_name())
  writeLines(replaced, path)
  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, sub("[.][^.]*$", "", table))
  icebergr_register_table(reopened, table, path)
}

test_that("an append keeps the tags, branches and retention settings it finds", {
  for (version in 1:3) {
    warehouse <- withr::local_tempdir("refs")
    catalog <- icebergr_catalog("memory", warehouse = warehouse)
    icebergr_create_namespace(catalog, "db")
    tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = integer()), format_version = version)
    tbl <- icebergr_append(tbl, data.frame(id = 1:3))
    id <- icebergr_snapshots(tbl)$snapshot_id[[1]]
    refs <- sprintf(
      paste0(
        '"refs":{"main":{"snapshot-id":%s,"type":"branch","min-snapshots-to-keep":7,',
        '"max-snapshot-age-ms":86400000},"v1.0":{"snapshot-id":%s,"type":"tag","max-ref-age-ms":1000},',
        '"audit":{"snapshot-id":%s,"type":"branch"}}'
      ),
      id, id, id
    )
    tbl <- edit_metadata(warehouse, "db.t", function(json) {
      if (grepl('"refs":', json, fixed = TRUE)) {
        sub('"refs":\\{.*?\\}\\}', refs, json, perl = TRUE)
      } else {
        sub("^\\{", paste0("{", refs, ","), json)
      }
    })
    tbl <- icebergr_append(tbl, data.frame(id = 4L))
    after <- icebergr_refs(tbl)
    expect_setequal(after$name, c("main", "v1.0", "audit"))
    expect_equal(after$min_snapshots_to_keep[after$name == "main"], 7)
    expect_equal(icebergr_collect(icebergr_scan(tbl, ref = "v1.0"))$id, 1:3)
    expect_equal(sort(icebergr_collect(tbl)$id), 1:4)
    json <- paste(readLines(tbl$metadata_location, warn = FALSE), collapse = "")
    expect_match(json, '"max-snapshot-age-ms":86400000', fixed = TRUE)
    expect_match(json, '"max-ref-age-ms":1000', fixed = TRUE)
  }
})

# Turn a table's newest metadata into a v3 table whose schema has `fields`.
as_v3 <- function(warehouse, table, fields, last_column_id) {
  edit_metadata(warehouse, table, function(json) {
    json <- sub('"format-version":[0-9]+', '"format-version":3', json)
    sub("^\\{", '{"next-row-id":0,', json)
  })
  with_schema(warehouse, table, fields, last_column_id)
}

test_that("a filter sees the default value of a column its files lack", {
  warehouse <- withr::local_tempdir("defaults")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", data.frame(id = 1:3))
  tbl <- as_v3(warehouse, "db.t", sprintf(
    '[%s,{"id":2,"name":"n","required":false,"type":"int","initial-default":7,"write-default":7}]',
    schema_field(1, "id", "int")
  ), 2)
  expect_equal(icebergr_collect(tbl)$n, rep(7L, 3L))
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = n == 7L))), 3L)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = n > 7L))), 0L)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = is.na(n)))), 0L)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = !is.na(n)))), 3L)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = n == 7L)), 3)
})

test_that("a filter on a field with a default is refused inside a struct, where it is not seen", {
  warehouse <- withr::local_tempdir("defaults")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", tibble::tibble(id = 1:3, st = tibble::tibble(a = 1:3)))
  field <- '{"id":4,"name":"n","required":false,"type":"int","initial-default":7,"write-default":7}'
  struct <- sprintf('{"type":"struct","fields":[%s,%s]}', schema_field(3, "a", "int"), field)
  tbl <- as_v3(warehouse, "db.t", sprintf(
    '[%s,{"id":2,"name":"st","required":false,"type":%s}]', schema_field(1, "id", "int"), struct
  ), 4)
  read <- function(...) icebergr_collect(icebergr_scan(tbl, ..., select = "id"))$id
  expect_error(read(filter = st$n == 7L), "have its default instead", class = "icebergr_error")
  expect_error(read(filter = is.na(st$n)), "have its default instead", class = "icebergr_error")
  expect_equal(read(filter = st$a == 2L), 2L)
  # Nor is the column itself read, so R cannot see it either.
  expect_error(icebergr_collect(tbl), "initial-default of nested field n is not supported", class = "icebergr_error")
})

test_that("a v3 table opens with a column of a type R has no value for", {
  for (type in c("unknown", "geometry", "geography")) {
    warehouse <- withr::local_tempdir(type)
    catalog <- icebergr_catalog("memory", warehouse = warehouse)
    icebergr_create_namespace(catalog, "db")
    seed_table(catalog, "db.t", data.frame(id = 1:3))
    tbl <- as_v3(warehouse, "db.t", sprintf(
      "[%s,%s]", schema_field(1, "id", "int"), schema_field(2, "shape", type)
    ), 2)
    expect_equal(icebergr_schema(tbl)$name, c("id", "shape"), info = type)
    expect_match(icebergr_schema(tbl)$type[[2]], type, info = type)
    expect_equal(sort(icebergr_collect(icebergr_scan(tbl, select = "id"))$id), 1:3, info = type)
    expect_equal(icebergr_collect(icebergr_scan(tbl, filter = id == 2L, select = "id"))$id, 2L, info = type)
    # A comparison is refused by name; whether there is a value can be asked.
    expect_error(
      icebergr_collect(icebergr_scan(tbl, filter = shape == "x", select = "id")), "shape",
      info = type
    )
    expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(shape))), 3, info = type)
  }
})
