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
# letters, digits and `_`, so any other name has to be escaped there. 0.3.0 wrote
# it as it was: the append reported success and left a table that could not be
# read again.
awkward_names <- c("Petal.Width", "event type", "event-type", "\u00e9v\u00e9nement", "9col")

test_that("a column whose name Avro cannot hold can be partitioned by, with every transform", {
  skip_on_cran()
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
      expect_match(icebergr_partitions(again)$name, column, fixed = TRUE, label = label)
      expect_gt(nrow(icebergr_files(again)), 0L)
    }
  }
})

test_that("a partition can have any name and any value, though both are in a path", {
  catalog <- local_directory_catalog()
  # Iceberg leaves dots and "*" as they are, and Windows has no directory of such a name.
  values <- c(
    "x/y", "x=y", "", " ", "..", "a+b", "a%2Fb", "a\nb", "a#?&b", "a\\b", "null", NA, "\u00e9",
    "\U0001f600", "*", "etc...", "Inc."
  )
  d <- data.frame(id = seq_along(values), key = values)
  for (name in c("a/b", "a=b", "a%2Fb", "..", "a\nb")) {
    names(d)[2] <- name
    table <- paste0("db.t", match(name, c("a/b", "a=b", "a%2Fb", "..", "a\nb")))
    tbl <- icebergr_write(catalog, table, d, partition_by = paste0("`", name, "`"))
    expect_length(unique(icebergr_files(tbl)$file_path), nrow(d))
    got <- icebergr_collect(tbl)
    expect_identical(got[[name]][order(got$id)], values)
    for (i in which(!is.na(values))) {
      found <- icebergr_collect(icebergr_scan(tbl, filter = .data[[!!name]] == !!values[i]))
      expect_equal(found$id, i, info = encodeString(paste(name, values[i])))
    }
    icebergr_drop_table(catalog, table, purge = TRUE)
  }
  expect_equal(parquet_files(catalog), character())
})

test_that("partition fields are named as Java names them, and say so when a name is taken", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.iris", iris, partition_by = "Petal.Width")
  expect_equal(icebergr_partitions(tbl)$name, "Petal.Width")
  expect_equal(icebergr_partitions(tbl)$source_name, "Petal.Width")
  expect_equal(
    icebergr_count(icebergr_scan(icebergr_table(catalog, "db.iris"), filter = Petal.Width > 2)),
    sum(iris$Petal.Width > 2)
  )

  both <- data.frame(a.b = 1:2, a.b_bucket = 3:4)
  expect_error(
    icebergr_create_table(catalog, "db.t", both, partition_by = "bucket(2, a.b)"),
    "the name of a column"
  )
  expect_error(
    icebergr_create_table(catalog, "db.t", both, partition_by = c("a.b", a.b = "a.b_bucket")),
    "more than one partition field the name"
  )
  # A name of the caller's own can hold anything, too.
  tbl <- icebergr_write(catalog, "db.t", both, partition_by = c("my field" = "bucket(2, a.b)"))
  expect_equal(icebergr_partitions(tbl)$name, "my field")
  expect_equal(sort(icebergr_collect(icebergr_table(catalog, "db.t"))$a.b_bucket), 3:4)
})

test_that("names that would be the same in a manifest are refused, and nothing is written", {
  warehouse <- withr::local_tempdir("same")
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  data <- data.frame(1L, 2L)
  names(data) <- c("a-b", "a_x2Db")
  tbl <- icebergr_create_table(catalog, "db.t", data, partition_by = c("a-b", "a_x2Db"))
  expect_error(icebergr_append(tbl, data), "same Avro name")
  expect_length(list.files(warehouse, pattern = "\\.parquet$", recursive = TRUE), 0L)
  expect_equal(icebergr_count(icebergr_table(catalog, "db.t")), 0)
})

test_that("a column can be named as it is in partition_by and sort_by", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  proto <- data.frame(`event-type` = character(), `day(at)` = integer(), `next` = integer(), check.names = FALSE)
  tbl <- icebergr_create_table(catalog, "db.t", proto,
    partition_by = c("event-type", "day(at)", "next"), sort_by = c("event-type", "desc(`next`)")
  )
  expect_equal(icebergr_partitions(tbl)$source_name, c("event-type", "day(at)", "next"))
  expect_equal(icebergr_partitions(tbl)$name, c("event-type", "day(at)", "next"))
  expect_equal(icebergr_sort_order(tbl)$source_name, c("event-type", "next"))
  tbl <- icebergr_update_sort_order(tbl, "event-type")
  expect_equal(icebergr_sort_order(tbl)$source_name, "event-type")
  expect_error(icebergr_create_table(catalog, "db.u", proto, partition_by = "day(event-type)"), "backticks")
})

test_that("filters on times before 1970 agree with R, whatever the partitioning", {
  skip_on_cran()
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  # In microseconds: the first and last moments of days and hours around 1970, with
  # and without a fraction of a second. 0.3.0 put the last second of a day into the
  # next one, where a filter did not look for it.
  us <- c(
    -172800000000 - 250000, -86400000000 - 500000, -86400000001, -86400000000,
    -3600000001, -3599999999, -500000, -1, 0, 500000
  )
  at <- as.POSIXct(us / 1e6, origin = "1970-01-01", tz = "UTC")
  edges <- as.POSIXct(c("1969-12-30", "1969-12-31", "1969-12-31 23:00:00", "1970-01-01"), tz = "UTC")
  for (type in c("timestamp", "timestamptz")) {
    for (by in c("day(at)", "hour(at)")) {
      name <- paste0("db.", type, sub("\\(.*", "", by))
      tbl <- icebergr_write(catalog, name, data.frame(id = seq_along(at), at = at),
        partition_by = by, types = c(at = type)
      )
      held <- icebergr_collect(tbl)$at
      for (edge in c(as.list(edges), as.list(held))) {
        for (op in c("<", ">=", "==")) {
          expect_equal(
            icebergr_count(icebergr_scan(tbl, filter = !!call(op, quote(at), edge))),
            sum(match.fun(op)(as.numeric(held), as.numeric(edge))),
            label = paste(type, by, op, format(edge, "%F %H:%M:%OS6"))
          )
        }
      }
    }
  }
})

test_that("a table is partitioned in another way from now on, and filters find all rows", {
  catalog <- local_directory_catalog()
  data <- data.frame(
    id = 1:40, day = as.Date("2025-12-20") + 0:39, code = rep(c("aa1", "ab2", "b3", NA), 10)
  )
  part <- split(data, rep(1:5, each = 8))
  for (version in 1:3) {
    tbl <- icebergr_write(catalog, paste0("db.v", version), part[[1]],
      partition_by = c("day(day)", "code"), format_version = version
    )
    tbl <- icebergr_update_partitions(tbl, add = "month(day)", drop = "day(day)")
    tbl <- icebergr_append(tbl, part[[2]])
    tbl <- icebergr_update_partitions(tbl,
      add = c("bucket(4, id)", "truncate(1, code)"), drop = c("code", "month(day)")
    )
    tbl <- icebergr_append(tbl, part[[3]])
    tbl <- icebergr_update_partitions(tbl, drop = c("id_bucket_4", "code_trunc_1"))
    expect_output(print(tbl), "partitioned by: <unpartitioned>", fixed = TRUE)
    expect_equal(summary(tbl)$partitioned_by, character())
    tbl <- icebergr_append(tbl, part[[4]])
    tbl <- icebergr_update_partitions(tbl, add = "code")
    tbl <- icebergr_append(tbl, part[[5]])

    expect_equal(summary(tbl)$partitioned_by, "identity(code)")
    live <- subset(icebergr_partitions(tbl), transform != "void")
    expect_equal(live$name, "code")
    # In format version 2 it is the field that the table had at first.
    expect_equal(live$field_id, if (version == 1) 1005L else 1001L)
    counts <- unique(icebergr_partitions(tbl, all = TRUE)[c("spec_id", "data_files")])
    files <- icebergr_files(tbl)
    expect_equal(counts$data_files, as.vector(table(files$spec_id)[as.character(counts$spec_id)]))
    expect_equal(sum(files$record_count), 40)

    expect_filters_agree(tbl, data, rlang::exprs(
      day == as.Date("2025-12-22"), day < as.Date("2025-12-31"), day >= as.Date("2026-01-10"),
      day != as.Date("2026-01-01"), day %in% as.Date(c("2025-12-20", "2026-01-05", "2026-01-28")),
      code == "aa1", code != "aa1", startsWith(code, "a"), is.na(code), !is.na(code),
      id == 20, id %in% c(1, 9, 17, 25, 33), code == "b3" & day > as.Date("2026-01-01"),
      code == "b3" | id < 4
    ))
    # Whatever a file is partitioned by, a filter on that skips it.
    planned <- function(...) nrow(icebergr_scan_plan(icebergr_scan(tbl, ...)))
    expect_equal(planned(filter = day == as.Date("2025-12-22")), 1L)
    expect_equal(planned(filter = day == as.Date("2025-12-29")), 1L)
    expect_lt(planned(filter = code == "b3"), nrow(files) / 2)
    expect_equal(nrow(icebergr_check(tbl)), 0L)
  }
  said <- paste(utils::capture.output(print(tbl)), collapse = "\n")
  expect_match(said, "  partitioned by: identity(code)\n    8 files are by day(day), identity(code)\n", fixed = TRUE)
  expect_match(said, "files are by bucket(4, id), truncate(1, code)\n    1 file is unpartitioned", fixed = TRUE)
})

test_that("a change of the partitioning is one that Iceberg can make, or says what is wrong", {
  catalog <- local_directory_catalog()
  data <- transform(iris[1:4, ], Species = as.character(Species), at = as.Date("2026-01-01"))
  tbl <- icebergr_write(catalog, "db.iris", data, partition_by = "Petal.Width")
  expect_error(icebergr_update_partitions(tbl, drop = "month(at)"), "Its partition fields are: Petal.Width")
  expect_error(icebergr_update_partitions(tbl, drop = "nope("), "no such partition field|Cannot read")
  expect_error(icebergr_update_partitions(tbl, add = "Petal.Width"), "already partitioned by Petal.Width")
  expect_error(icebergr_update_partitions(tbl, add = "nope"), "no such column")
  expect_error(icebergr_update_partitions(tbl, add = "day(Species)"), "does not apply to string columns")
  expect_error(icebergr_update_partitions(tbl, add = c(Species = "day(at)")), "the name of a column")
  expect_error(
    icebergr_update_partitions(tbl, add = c(Petal.Width = "truncate(1, Petal.Width)"), drop = "Petal.Width"),
    "the name of a column"
  )
  expect_error(icebergr_update_partitions(tbl, add = c("day(at)", "days(at)")), "more than one partition field")
  # Nothing is asked for, or nothing changes.
  expect_identical(icebergr_update_partitions(tbl), tbl)
  same <- icebergr_update_partitions(tbl, add = "Petal.Width", drop = "Petal.Width")
  expect_equal(same$metadata_location, tbl$metadata_location)

  # As it is written, or by its name.
  tbl <- icebergr_update_partitions(tbl, add = c("truncate(1, Species)", when = "day(at)"), drop = "identity(Petal.Width)")
  expect_equal(icebergr_partitions(tbl)$name, c("Species_trunc_1", "when"))
  tbl <- icebergr_update_partitions(tbl, drop = c("when", "truncate(1, Species)"))
  expect_equal(nrow(icebergr_partitions(tbl)), 0L)
  # The column is free to go now.
  tbl <- icebergr_update_schema(tbl, drop = c("Petal.Width", "at"))
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = Species == "setosa"))), 4L)
})

test_that("columns change after the one that a table was partitioned by is gone", {
  data <- data.frame(id = 1:4, x = c("a", "b", "a", "b"))
  # Manifests are put together with every commit. A change that leaves a table that cannot be read
  # is refused in a directory, and goes through in memory.
  often <- c("commit.manifest.min-count-to-merge" = "2")
  for (catalog in list(local_directory_catalog(), local_catalog())) {
    for (version in 1:3) {
      tbl <- icebergr_write(catalog, paste0("db.wider", version), data,
        partition_by = "x", format_version = version, properties = often
      )
      for (i in 1:2) tbl <- icebergr_append(tbl, transform(data, id = id + 4L * i))
      tbl <- icebergr_update_partitions(tbl, drop = "x")
      tbl <- icebergr_update_schema(tbl, drop = "x")
      tbl <- icebergr_update_schema(tbl, types = c(id = "long"))
      for (i in 13:14) tbl <- icebergr_append(tbl, data.frame(id = i))
      expect_equal(sort(as.numeric(icebergr_collect(tbl)$id)), 1:14)
      expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = id == 14))), 1L)
      expect_equal(icebergr_check(tbl)$problem, character())

      # Its name is free for another column, and for a partition by that one.
      tbl <- icebergr_update_schema(tbl, add = data.frame(x = integer()))
      tbl <- icebergr_append(tbl, data.frame(id = 15, x = 15L))
      tbl <- icebergr_update_partitions(tbl, add = "bucket(2, id)")
      tbl <- icebergr_append(tbl, data.frame(id = 16, x = 16L))
      tbl <- icebergr_update_partitions(tbl, add = "x", drop = "bucket(2, id)")
      tbl <- icebergr_append(tbl, data.frame(id = 17, x = 17L))
      expect_equal(subset(icebergr_partitions(tbl), transform != "void")$name, "x")
      tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
      got <- icebergr_collect(tbl)
      expect_equal(got$x[order(as.numeric(got$id))], c(rep(NA, 14), 15:17))
      expect_equal(as.numeric(icebergr_collect(icebergr_scan(tbl, filter = x == 16L))$id), 16)
      expect_equal(icebergr_check(tbl)$problem, character())
    }
  }
})

test_that("rows go where the table is partitioned when they were read, whoever changed it since", {
  catalog <- local_directory_catalog()
  opened <- icebergr_write(catalog, "db.t", data.frame(id = 1:2, x = c("a", "b")), partition_by = "x")
  now <- icebergr_update_partitions(opened, add = "bucket(2, id)", drop = "x")
  tbl <- icebergr_append(opened, data.frame(id = 3:4, x = c("a", "b")))
  expect_equal(icebergr_partitions(tbl)$name, "id_bucket_2")
  expect_equal(unique(icebergr_files(tbl)$spec_id), 0L)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = x == "a"))$id), c(1L, 3L))
  # The files have no place once their column is gone.
  icebergr_update_schema(tbl, drop = "x")
  files <- parquet_files(catalog)
  expect_error(icebergr_append(opened, data.frame(id = 5:6, x = c("a", "b"))), "dropped a column that the rows were partitioned by")
  expect_equal(parquet_files(catalog), files)
})
