# Partitioned tables: created from R, appended to with partition values
# computed per row, and pruned on read.

test_that("partition_by speaks Spark SQL's spelling and names fields as Java does", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.events",
    data.frame(id = integer(), at = Sys.time()[0], label = character(), d = as.Date(character()), y = as.Date(character())),
    partition_by = c("bucket(16, id)", "days(at)", "truncate(2, label)", "month(d)", by_year = "year(y)")
  )
  parts <- icebergr_partitions(tbl)
  expect_equal(parts$name, c("id_bucket", "at_day", "label_trunc", "d_month", "by_year"))
  expect_equal(parts$transform, c("bucket[16]", "day", "truncate[2]", "month", "year"))
  # Two time transforms of one column are redundant, and Iceberg refuses them.
  expect_error(
    icebergr_create_table(catalog, "db.t2", data.frame(d = as.Date(character())), partition_by = c("month(d)", "year(d)")),
    "redundant"
  )
  expect_true(all(parts$is_default))
})

test_that("a bad partition spec is refused before the table is created", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  proto <- data.frame(id = integer(), label = character())
  expect_error(icebergr_create_table(catalog, "db.t", proto, partition_by = "nope(id)"), "Cannot read")
  expect_error(icebergr_create_table(catalog, "db.t", proto, partition_by = "bucket(0, id)"), "positive whole number")
  expect_error(icebergr_create_table(catalog, "db.t", proto, partition_by = "day(label)"), "does not apply")
  expect_error(icebergr_create_table(catalog, "db.t", proto, partition_by = "missing"), "no such column")
  expect_error(
    icebergr_create_table(catalog, "db.t", proto, partition_by = c("id", "identity(id)")),
    "more than one partition field the name"
  )
  expect_false(icebergr_table_exists(catalog, "db.t"))
})

test_that("an append writes one set of files per partition, with Hive-style paths", {
  catalog <- local_directory_catalog()
  events <- data.frame(id = 1:6, label = rep(c("a", "b", "c"), 2))
  tbl <- icebergr_write(catalog, "db.events", events, partition_by = "label")
  files <- parquet_files(catalog)
  expect_setequal(basename(dirname(files)), c("label=a", "label=b", "label=c"))
  expect_equal(sort(icebergr_collect(tbl)$id), 1:6)
  plan <- icebergr_scan_plan(icebergr_scan(tbl, filter = label == "b"))
  expect_equal(plan$partition, "label=b")
  expect_equal(plan$record_count, 2)
})

test_that("partition values agree with the Iceberg specification's", {
  catalog <- local_directory_catalog()
  # The spec's Appendix B: murmur3 of int 34 is 2017239379, and the bucket is
  # (hash & Integer.MAX_VALUE) %% n. Days before 1970 floor, as in Java.
  tbl <- icebergr_write(
    catalog, "db.t",
    data.frame(id = 34L, d = as.Date("1969-12-31"), s = "iceberg"),
    partition_by = c("bucket(16, id)", "day(d)", "truncate(3, s)")
  )
  part <- icebergr_files(tbl)$partition
  expect_equal(part, paste0("id_bucket=", 2017239379 %% 16, "/d_day=1969-12-31/s_trunc=ice"))
})

test_that("timestamps partition by their UTC instant, before the epoch too", {
  catalog <- local_directory_catalog()
  at <- as.POSIXct(c("1969-12-31 23:30:00", "1970-01-01 00:30:00"), tz = "UTC")
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, at = at), partition_by = "hour(at)")
  parts <- sort(icebergr_files(tbl)$partition)
  expect_equal(parts, c("at_hour=1969-12-31-23", "at_hour=1970-01-01-00"))
  tbl <- icebergr_write(catalog, "db.u", data.frame(id = 1:2, at = at), partition_by = "day(at)")
  expect_equal(sort(icebergr_files(tbl)$partition), c("at_day=1969-12-31", "at_day=1970-01-01"))
})

test_that("too many partitions in one append is refused, leaving nothing behind", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L, k = 0L), partition_by = "k")
  before <- parquet_files(catalog)
  expect_error(
    icebergr_append(tbl, data.frame(id = 1:50, k = 1:50), max_partitions = 10),
    "more than 10 partitions"
  )
  expect_equal(parquet_files(catalog), before)
  expect_equal(nrow(icebergr_snapshots(icebergr_reload(tbl))), 1L)
})

test_that("partitioned tables prune whole files on the source column", {
  catalog <- local_directory_catalog()
  days <- as.Date("2024-01-01") + 0:9
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:10, day = days), partition_by = "day(day)")
  all_plan <- icebergr_scan_plan(icebergr_scan(tbl))
  one <- icebergr_scan_plan(icebergr_scan(tbl, filter = day == as.Date("2024-01-05")))
  expect_equal(nrow(all_plan), 10L)
  expect_equal(nrow(one), 1L)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = day >= as.Date("2024-01-09")))$id), 9:10)
})

test_that("_partition and _spec_id can be selected", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, g = c("x", "y")), partition_by = "g")
  got <- icebergr_collect(icebergr_scan(tbl, select = c("id", "_partition", "_spec_id")))
  got <- got[order(got$id), ]
  expect_equal(got$`_partition`$g, c("x", "y"))
  expect_equal(got$`_spec_id`, c(0L, 0L))
})

# A partition field's name is written into Avro manifests, which hold only
# letters, digits and `_`. iceberg-rust writes any other name as it is and then
# cannot read its own manifest, so an append reported success and left a table
# that nothing could open again.
awkward_names <- c("Petal.Width", "event type", "event-type", "\u00e9v\u00e9nement", "9col")

test_that("a column whose name Avro cannot hold can be partitioned by, with every transform", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  values <- list(
    identity = c("a", "b", "a"),
    bucket = c(1L, 2L, 3L),
    truncate = c("aa", "ab", "ba"),
    year = as.Date(c("2023-05-01", "2024-05-01", "2024-06-01")),
    month = as.Date(c("2023-05-01", "2024-05-01", "2024-06-01")),
    day = as.Date(c("2023-05-01", "2024-05-01", "2024-06-01")),
    hour = as.POSIXct(c("2023-05-01 01:00", "2024-05-01 02:00", "2024-05-01 02:30"), tz = "UTC")
  )
  spelling <- c(
    identity = "`%s`", bucket = "bucket(4, `%s`)", truncate = "truncate(1, `%s`)",
    year = "year(`%s`)", month = "month(`%s`)", day = "day(`%s`)", hour = "hour(`%s`)"
  )
  i <- 0L
  for (column in awkward_names) {
    for (transform in names(values)) {
      i <- i + 1L
      table <- paste0("db.t", i)
      data <- data.frame(id = 1:3, x = values[[transform]])
      names(data)[[2L]] <- column
      label <- paste(transform, "of", encodeString(column))
      tbl <- icebergr_write(catalog, table, data, partition_by = sprintf(spelling[[transform]], column))
      tbl <- icebergr_append(tbl, data)

      # A fresh handle, so that the manifests are read from disk.
      again <- icebergr_table(catalog, table)
      got <- icebergr_collect(again)
      expect_equal(names(got), c("id", column), label = label)
      expect_equal(sort(got$id), rep(1:3, each = 2L), label = label)
      expect_equal(got[[column]], values[[transform]][got$id], label = label)
      one <- values[[transform]][[2L]]
      expect_equal(
        unique(icebergr_collect(icebergr_scan(again, filter = .data[[!!column]] == !!one))$id), 2L,
        label = paste("filter on", label)
      )
      expect_match(icebergr_partitions(again)$name, "^[A-Za-z_][A-Za-z0-9_]*$", label = label)
      expect_gt(nrow(icebergr_files(again)), 0L)
    }
  }
})

test_that("a partition field's default name keeps Avro's letters and says so when it clashes", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.iris", iris, partition_by = "Petal.Width")
  expect_equal(icebergr_partitions(tbl)$name, "Petal_Width")
  expect_equal(icebergr_partitions(tbl)$source_name, "Petal.Width")
  expect_equal(
    icebergr_count(icebergr_scan(icebergr_table(catalog, "db.iris"), filter = Petal.Width > 2)),
    sum(iris$Petal.Width > 2)
  )

  both <- data.frame(a.b = 1:2, a_b = 3:4)
  expect_error(icebergr_create_table(catalog, "db.t", both, partition_by = "a.b"), "the name of another column")
  expect_error(
    icebergr_create_table(catalog, "db.t", both, partition_by = c("a.b", "bucket(2, a_b)", x = "a_b")),
    "the name of another column"
  )
  expect_error(
    icebergr_create_table(catalog, "db.t", data.frame(a.b = 1L, `a-b` = 2L, check.names = FALSE),
      partition_by = c("a.b", "a-b")
    ),
    "more than one partition field the name"
  )
  tbl <- icebergr_write(catalog, "db.t", both, partition_by = c(by_ab = "a.b"))
  expect_equal(sort(icebergr_collect(tbl)$a_b), 3:4)

  # A name the caller chose is refused rather than changed.
  expect_error(
    icebergr_create_table(catalog, "db.u", both, partition_by = c("my field" = "a_b")),
    "cannot hold"
  )
  expect_false(icebergr_table_exists(catalog, "db.u"))
})

test_that("a table another engine partitioned by such a name refuses an append and stays readable", {
  warehouse <- withr::local_tempdir("foreign")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  icebergr_create_table(catalog, "db.t", data.frame(id = integer(), kind = character()))
  tbl <- partitioned_table(
    warehouse, "db.t",
    list(list(source_id = 2L, field_id = 1000L, transform = "identity", name = "event-type"))
  )
  row <- data.frame(id = 1L, kind = "a")
  expect_error(icebergr_append(tbl, row), "event-type", class = "icebergr_partition_name")
  expect_error(
    icebergr_append(tbl, cbind(row, extra = 1), evolve = TRUE),
    class = "icebergr_partition_name"
  )
  expect_length(list.files(warehouse, pattern = "\\.parquet$", recursive = TRUE), 0L)
  after <- icebergr_reload(tbl)
  expect_equal(icebergr_count(after), 0)
  expect_equal(icebergr_schema(after)$name, c("id", "kind"))
})

test_that("a column can be named as it is in partition_by and sort_by", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  proto <- data.frame(`event-type` = character(), `day(at)` = integer(), `next` = integer(), check.names = FALSE)
  tbl <- icebergr_create_table(catalog, "db.t", proto,
    partition_by = c("event-type", "day(at)", "next"), sort_by = c("event-type", "desc(`next`)")
  )
  expect_equal(icebergr_partitions(tbl)$source_name, c("event-type", "day(at)", "next"))
  expect_equal(icebergr_partitions(tbl)$name, c("event_type", "day_at_", "next"))
  expect_equal(icebergr_sort_order(tbl)$source_name, c("event-type", "next"))
  tbl <- icebergr_update_sort_order(tbl, "event-type")
  expect_equal(icebergr_sort_order(tbl)$source_name, "event-type")
  expect_error(icebergr_create_table(catalog, "db.u", proto, partition_by = "day(event-type)"), "backticks")
})
