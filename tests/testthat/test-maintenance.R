# Metadata-only maintenance: properties, schema, expiry, format, sort order.

test_that("properties are set and removed in one commit each", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  tbl <- icebergr_update_properties(tbl, set = c(owner = "data", "commit.retry.num-retries" = 7))
  props <- icebergr_properties(tbl)
  expect_equal(props$value[props$name == "commit.retry.num-retries"], "7")
  tbl <- icebergr_update_properties(tbl, unset = "owner")
  expect_false("owner" %in% icebergr_properties(tbl)$name)
  # Visible to a fresh handle, so it really was committed.
  expect_true("commit.retry.num-retries" %in% icebergr_properties(icebergr_table(catalog, "db.t"))$name)
})

test_that("reserved and contradictory property changes are refused", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  expect_error(icebergr_update_properties(tbl, set = c("format-version" = "1")), "icebergr_upgrade_format")
  expect_error(icebergr_update_properties(tbl, set = c(a = "1"), unset = "a"), "both name")
  expect_error(icebergr_update_properties(tbl, set = c("x", "y")), "fully named")
  expect_identical(icebergr_update_properties(tbl), tbl)
})

test_that("table properties given at creation are recorded", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = 1L),
    properties = c("write.parquet.compression-codec" = "snappy")
  )
  expect_equal(icebergr_properties(tbl)$value, "snappy")
  expect_error(
    icebergr_create_table(catalog, "db.u", data.frame(id = 1L), properties = c(uuid = "x")),
    "reserves that key"
  )
})

test_that("columns are added as optional and dropped without rewriting data", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, legacy = c("a", "b")))
  tbl <- icebergr_update_schema(tbl,
    add = data.frame(score = double(), tag = character()), drop = "legacy",
    doc = c(score = "the score")
  )
  schema <- icebergr_schema(tbl)
  expect_equal(schema$name, c("id", "score", "tag"))
  expect_equal(schema$doc[schema$name == "score"], "the score")
  expect_false(any(schema$required[schema$name %in% c("score", "tag")]))
  tbl <- icebergr_append(tbl, data.frame(id = 3L, score = 1.5, tag = "new"))
  got <- icebergr_collect(tbl)
  got <- got[order(got$id), ]
  expect_equal(got$score, c(NA, NA, 1.5))
  expect_false("legacy" %in% names(got))
})

test_that("schema changes that cannot work are refused", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  expect_error(icebergr_update_schema(tbl, add = data.frame(id = 1L)), "already has")
  expect_error(icebergr_update_schema(tbl, add = data.frame(x = 1L), types = c(x = "nope")), "not an Iceberg primitive type")
  expect_error(icebergr_update_schema(tbl, drop = "nope"))
  expect_identical(icebergr_update_schema(tbl), tbl)
})

test_that("a new column can be given an Iceberg type R cannot infer", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  tbl <- icebergr_update_schema(tbl, add = data.frame(amount = character()), types = c(amount = "decimal(10, 2)"))
  expect_equal(icebergr_schema(tbl)$type[[2]], "decimal(10, 2)")
})

test_that("expiring snapshots by id removes exactly those", {
  tbl <- local_fixture_table(rows = 5)
  history <- icebergr_snapshots(tbl)
  expect_equal(nrow(history), 2L)
  tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = history$snapshot_id[[1]])
  expect_equal(icebergr_snapshots(tbl)$snapshot_id, history$snapshot_id[[2]])
  # Data written by the expired snapshot is still part of the current one.
  expect_equal(nrow(icebergr_collect(tbl)), 10L)
  # And time travel to it now says it is gone.
  expect_error(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]]), "not in this table's history")
})

test_that("the current snapshot is never expired", {
  tbl <- local_fixture_table(rows = 5)
  current <- icebergr:::rs_table_current_snapshot(tbl$ptr)
  expect_error(icebergr_expire_snapshots(tbl, snapshot_ids = current))
  kept <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 3600)
  expect_equal(icebergr_snapshots(kept)$snapshot_id, current)
})

test_that("naming ids alone does not also expire by age", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  for (i in 2:4) tbl <- icebergr_append(tbl, data.frame(id = i))
  history <- icebergr_snapshots(tbl)
  # Make the table's own age limit tiny: an age-based run would now expire all
  # but the newest.
  tbl <- icebergr_update_properties(tbl, set = c("history.expire.max-snapshot-age-ms" = 1))
  tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = history$snapshot_id[[2]])
  expect_equal(nrow(icebergr_snapshots(tbl)), nrow(history) - 1L)
  # "table" opts into that setting; retain_last still keeps two.
  tbl <- icebergr_expire_snapshots(tbl, older_than = "table", retain_last = 2)
  expect_equal(nrow(icebergr_snapshots(tbl)), 2L)
})

test_that("expiry arguments are checked", {
  tbl <- local_fixture_table(rows = 5)
  expect_error(icebergr_expire_snapshots(tbl, retain_last = 0), "at least 1")
  expect_error(icebergr_expire_snapshots(tbl, older_than = "yesterday"), "POSIXct or Date")
})

test_that("a format version 1 table upgrades to 2 and stays readable", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = 1L), format_version = 1)
  tbl <- icebergr_append(tbl, data.frame(id = 1:2))
  expect_output(print(tbl), "format:   v1")
  tbl <- icebergr_upgrade_format(tbl, 2)
  expect_output(print(tbl), "format:   v2")
  expect_equal(nrow(icebergr_collect(tbl)), 2L)
  expect_identical(icebergr_upgrade_format(tbl, 2), tbl)
  expect_error(icebergr_upgrade_format(tbl, 3), "must be 2")
  expect_error(icebergr_create_table(catalog, "db.u", data.frame(id = 1L), format_version = 3), "1 or 2")
})

test_that("sort orders are replaced, and data frames are written in that order", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L, s = "x"))
  tbl <- icebergr_update_sort_order(tbl, c("desc(id)", "s"))
  order_spec <- icebergr_sort_order(tbl)
  expect_equal(order_spec$source_name, c("id", "s"))
  expect_equal(order_spec$direction, c("desc", "asc"))
  expect_equal(order_spec$null_order, c("last", "first"))
  tbl <- icebergr_append(tbl, data.frame(id = c(2L, 9L, NA, 5L), s = c("b", "a", "c", "d")))
  newest <- icebergr_files(tbl)
  newest <- newest[newest$added_snapshot_id == icebergr:::rs_table_current_snapshot(tbl$ptr), ]
  expect_equal(nrow(newest), 1L)
  got <- icebergr_collect(icebergr_scan(tbl, filter = id != 1L | is.na(id)))
  expect_equal(got$id, c(9L, 5L, 2L, NA))
  tbl <- icebergr_update_sort_order(tbl, NULL)
  expect_equal(nrow(icebergr_sort_order(tbl)), 0L)
})

test_that("data frames are sorted by value, whatever the column's class", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(g = character(), n = double()),
    sort_by = c("g", "desc(n)")
  )
  # Levels in reverse alphabetical order: the sort follows the labels.
  data <- data.frame(g = factor(c("a", "b", "a"), levels = c("b", "a")), n = c(-3, 5, 9007199254740993))
  sorted <- icebergr:::sort_for_table(tbl, data)
  expect_equal(as.character(sorted$g), c("a", "a", "b"))
  expect_equal(sorted$n, c(9007199254740993, -3, 5))
  skip_if_not_installed("bit64")
  big <- data.frame(g = "a", n = bit64::as.integer64(c("-3", "-9007199254740993", "5")))
  sorted <- icebergr:::sort_for_table(tbl, big)
  expect_equal(as.character(sorted$n), c("5", "-3", "-9007199254740993"))
})

test_that("sort_by is checked", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  proto <- data.frame(id = integer())
  expect_error(icebergr_create_table(catalog, "db.t", proto, sort_by = "sideways(id)"), "Cannot read")
  expect_error(icebergr_create_table(catalog, "db.t", proto, sort_by = "desc(id, nulls = 'middle')"), "Cannot read")
  expect_error(icebergr_create_table(catalog, "db.t", proto, sort_by = c("id", "desc(id)")), "more than once")
  tbl <- icebergr_create_table(catalog, "db.t", proto, sort_by = "desc(id, nulls = 'first')")
  expect_equal(icebergr_sort_order(tbl)$null_order, "first")
})
