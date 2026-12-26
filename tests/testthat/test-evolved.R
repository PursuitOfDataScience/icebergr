# Tables that changed after data was written to them: columns renamed, widened,
# moved and added, by icebergr or by another engine. Each of these returned
# wrong rows or wrong values without an error on iceberg-rust 0.11, so each test
# reads files from before and after the change together.
#
# The changes icebergr cannot make itself are made with with_schema(), which
# edits the metadata as another engine would. test-engines.R reads tables that
# Spark and PyIceberg really changed.

test_that("renamed and moved columns keep their own values", {
  warehouse <- withr::local_tempdir("moved")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", data.frame(paid = c(10, 20), refund = c(1, 2), k = 1:2))

  # `paid` becomes `payment` and `refund` moves first, so that names, types and
  # positions no longer line up with the file. Only the field ids do.
  tbl <- with_schema(warehouse, "db.t", sprintf(
    "[%s,%s,%s]",
    schema_field(2, "refund", "double"),
    schema_field(1, "payment", "double"),
    schema_field(3, "k", "int")
  ), 3)
  tbl <- icebergr_append(tbl, data.frame(refund = 3, payment = 30, k = 3L))
  got <- icebergr_collect(tbl)
  got <- got[order(got$k), ]
  expect_equal(got$payment, c(10, 20, 30))
  expect_equal(got$refund, c(1, 2, 3))
  got <- icebergr_collect(icebergr_scan(tbl, select = c("payment", "refund"), filter = k == 1L))
  expect_equal(got$payment, 10)
  expect_equal(got$refund, 1)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = payment > 15))$k), 2:3)
})

test_that("two columns that swapped names keep their own values", {
  warehouse <- withr::local_tempdir("swapped")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", data.frame(a = 1:3, b = 11:13))
  tbl <- with_schema(warehouse, "db.t", sprintf(
    "[%s,%s]", schema_field(1, "b", "int"), schema_field(2, "a", "int")
  ), 2)
  got <- icebergr_collect(tbl)
  expect_equal(sort(got$b), 1:3)
  expect_equal(sort(got$a), 11:13)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = a > 11L))$b), 2:3)
})

test_that("filters on a widened column keep the rows written before it", {
  warehouse <- withr::local_tempdir("widened")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(
    catalog, "db.t", data.frame(id = integer(), x = numeric()),
    types = c(x = "float")
  )
  icebergr_append(tbl, data.frame(id = 1:3, x = c(0.5, 1.5, 2.5)))
  tbl <- with_schema(warehouse, "db.t", sprintf(
    "[%s,%s]", schema_field(1, "id", "long"), schema_field(2, "x", "double")
  ), 2)
  tbl <- icebergr_append(tbl, data.frame(id = 2^33, x = 3.5))
  ids <- function(scan) sort(as.numeric(icebergr_collect(scan)$id))
  expect_equal(ids(icebergr_scan(tbl, filter = id < 2^31)), 1:3)
  expect_equal(ids(icebergr_scan(tbl, filter = id != 2)), c(1, 3, 2^33))
  expect_equal(ids(icebergr_scan(tbl, filter = id %in% c(1, 2^33))), c(1, 2^33))
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = id < 2^31)), 3)
  expect_equal(ids(icebergr_scan(tbl, filter = x < 2)), 1:2)
  expect_equal(ids(icebergr_scan(tbl, filter = x == 2.5)), 3)
})

test_that("a widened column that partitions the table still prunes to its rows", {
  warehouse <- withr::local_tempdir("widepart")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  icebergr_write(catalog, "db.t", data.frame(id = 1:3), partition_by = "id")
  tbl <- with_schema(warehouse, "db.t", sprintf("[%s]", schema_field(1, "id", "long")), 1)
  tbl <- icebergr_append(tbl, data.frame(id = c(3, 2^33)))
  ids <- function(scan) sort(as.numeric(icebergr_collect(scan)$id))
  expect_equal(ids(icebergr_scan(tbl, filter = id == 3)), c(3, 3))
  expect_equal(ids(icebergr_scan(tbl, filter = id >= 3)), c(3, 3, 2^33))
  expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = id == 3))), 2L)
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

test_that("fields that moved inside a struct keep their own values", {
  warehouse <- withr::local_tempdir("movedfield")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_write(
    catalog, "db.t", tibble::tibble(k = 1:2, st = tibble::tibble(a = 1:2, b = 11:12))
  )
  # k is field 1, st 2, and its fields a and b are 3 and 4.
  expect_equal(icebergr_schema(tbl)$field_id, 1:2)
  struct <- sprintf(
    '{"id":2,"name":"st","required":false,"type":{"type":"struct","fields":[%s,%s]}}',
    schema_field(4, "b", "int"), schema_field(3, "a", "long")
  )
  tbl <- with_schema(warehouse, "db.t", sprintf("[%s,%s]", schema_field(1, "k", "int"), struct), 4)
  got <- icebergr_collect(tbl)
  got <- got[order(got$k), ]
  expect_named(got$st, c("b", "a"))
  expect_equal(as.numeric(got$st$a), 1:2)
  expect_equal(got$st$b, 11:12)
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
  for (version in 1:2) {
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
