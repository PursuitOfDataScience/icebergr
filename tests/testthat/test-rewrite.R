# Deletes, overwrites and upserts. test-model.R does them at random; here is what each of them
# promises.

# A table partitioned by `g`, with a file for each of its values.
sales <- data.frame(
  id = 1:6, g = rep(c("a", "b", NA), each = 2), x = c(-1, 2, NA, 4, NaN, 6)
)
local_sales <- function(..., env = parent.frame()) {
  icebergr_write(local_directory_catalog(env = env), "db.t", sales, ...)
}

in_order <- function(tbl, ..., by = "id") {
  got <- as.data.frame(icebergr_collect(icebergr_scan(tbl, ...)))
  got <- got[do.call(order, unname(as.list(got[c(by, setdiff(names(got), by))]))), , drop = FALSE]
  rownames(got) <- NULL
  got
}

# The numbers that a change says, and the table after it.
said <- function(code) {
  numbers <- NULL
  tbl <- withCallingHandlers(code, icebergr_rows_changed = function(m) {
    numbers <<- unlist(unclass(m)[c("deleted", "added", "updated", "unchanged", "left_out", "files_rewritten", "files_removed")])
    rlang::cnd_muffle(m)
  })
  list(tbl = tbl, numbers = numbers)
}

data_files <- function(tbl) sort(icebergr_files(tbl)$file_path)
on_disk <- function(tbl) list.files(tbl$catalog$warehouse, recursive = TRUE)

# --- Deletes ----------------------------------------------------------------------

test_that("rows go for which the condition is TRUE, and those stay for which it is NA", {
  tbl <- local_sales()
  expect_message(after <- icebergr_delete(tbl, x < 3), "Deleted 2 rows", class = "icebergr_rows_changed")
  expect_equal(in_order(after)$id, 3:6)
  # The handle that was passed in, and the snapshot it is at, are as they were.
  expect_equal(in_order(tbl)$id, 1:6)
  history <- icebergr_snapshots(after)
  expect_equal(history$operation, c("append", "overwrite"))
  # The one file of the table was written again without the two.
  expect_equal(history$added_records, c(6, 4))
  expect_equal(history$deleted_records, c(0, 6))
  expect_equal(history$total_records, c(6, 4))
  expect_equal(in_order(after, snapshot_id = history$snapshot_id[[1]])$id, 1:6)
  expect_equal(in_order(suppressMessages(icebergr_delete(after, is.na(x))))$id, c(4L, 6L))

  one <- said(icebergr_delete(local_sales(), id == 1 | g == "b"))
  expect_equal(one$numbers, c(deleted = 3, files_rewritten = 1, files_removed = 0))
  expect_equal(in_order(one$tbl), sales[c(2, 5, 6), ], ignore_attr = "row.names")
})

test_that("a delete needs a condition, and TRUE is for all rows", {
  tbl <- local_sales()
  expect_error(icebergr_delete(tbl), "Say which rows to delete")
  expect_error(icebergr_delete(tbl, NULL), "`where = TRUE` deletes every row")
  expect_error(icebergr_delete(tbl, nothing > 1), "neither side", class = "icebergr_unsupported_filter")
  expect_error(icebergr_delete(tbl, NA), class = "icebergr_unsupported_filter")
  error <- expect_error(icebergr_delete(tbl, x == NA), "compared a column against NA")
  expect_equal(as.character(error$call[[1]]), "icebergr_delete")
  error <- tryCatch(icebergr_delete(tbl), error = identity)
  expect_equal(as.character(error$call[[1]]), "icebergr_delete")

  all <- said(icebergr_delete(tbl, TRUE))
  expect_equal(all$numbers, c(deleted = 6, files_rewritten = 0, files_removed = 1))
  expect_equal(icebergr_count(all$tbl), 0)
  expect_equal(names(icebergr_collect(all$tbl)), names(sales))
  # And there is something to append to.
  expect_equal(in_order(icebergr_append(all$tbl, sales))$id, 1:6)
})

test_that("a delete that finds nothing commits nothing", {
  tbl <- local_sales()
  expect_message(same <- icebergr_delete(tbl, id > 100), "nothing was changed", class = "icebergr_rows_changed")
  expect_identical(same, tbl)
  expect_message(same <- icebergr_delete(tbl, FALSE), "No row matches")
  expect_equal(icebergr_reload(tbl)$metadata_location, tbl$metadata_location)
  # Also of a table that never had a row.
  empty <- icebergr_create_table(tbl$catalog, "db.empty", sales)
  expect_message(same <- icebergr_delete(empty, TRUE), "No row matches")
  expect_equal(nrow(icebergr_snapshots(same)), 0L)
})

test_that("only files with rows that go are written again, or read", {
  tbl <- local_sales(partition_by = "g")
  before <- data_files(tbl)
  expect_length(before, 3L)
  one <- said(icebergr_delete(tbl, id == 3))
  expect_equal(one$numbers, c(deleted = 1, files_rewritten = 1, files_removed = 0))
  expect_length(intersect(data_files(one$tbl), before), 2L)

  # A partition that goes whole is not read: here it cannot be.
  tbl <- local_sales(partition_by = "g")
  before <- data_files(tbl)
  gone <- before[grepl("g=b", before)]
  writeLines("not a Parquet file", sub("^file:(//)?", "", gone))
  # A file that has to be read, and cannot, is an error that names it, and nothing is left behind.
  files <- on_disk(tbl)
  expect_error(icebergr_delete(tbl, id == 3), basename(gone), class = "icebergr_error")
  expect_equal(on_disk(tbl), files)
  whole <- said(icebergr_delete(tbl, g == "b"))
  expect_equal(whole$numbers, c(deleted = 2, files_rewritten = 0, files_removed = 1))
  expect_equal(data_files(whole$tbl), setdiff(before, gone))
  expect_equal(in_order(whole$tbl)$id, c(1:2, 5:6))
  # That of the NA rows is one as well.
  expect_equal(said(icebergr_delete(whole$tbl, is.na(g)))$numbers, c(deleted = 2, files_rewritten = 0, files_removed = 1))
})

test_that("a condition finds its rows in any row group and in any batch of them", {
  skip_on_cran()
  n <- 300000L
  data <- data.frame(id = seq_len(n), x = rep_len(c(1.5, NA, -2, 0, 7), n), s = as.character(seq_len(n) %% 1000))
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data,
    properties = c("write.parquet.row-group-size-bytes" = "200000", "write.parquet.page-row-limit" = "1000")
  )
  expect_length(data_files(tbl), 1L)
  gone <- with(data, which(x == 7 & id > 150000 | s == "77" | id %in% c(1L, n)))
  one <- said(icebergr_delete(tbl, x == 7 & id > 150000 | s == "77" | id %in% c(1L, n)))
  expect_equal(one$numbers[["deleted"]], length(gone))
  got <- icebergr_collect(one$tbl)
  # In the order that they were in.
  expect_equal(as.data.frame(got), data[-gone, ], ignore_attr = "row.names")
  expect_equal(icebergr_check(one$tbl)$problem, character())
  expect_equal(icebergr_count(icebergr_scan(one$tbl, filter = id <= 1000)), sum(data$id[-gone] <= 1000))
})

test_that("a file that is written again is still in its order, and in its partition", {
  tbl <- local_sales(partition_by = "g", sort_by = "desc(id)")
  order <- unique(icebergr_files(tbl)$sort_order_id)
  expect_gt(order, 0L)
  tbl <- icebergr_append(tbl, data.frame(id = 7:9, g = "a", x = 1))
  tbl <- suppressMessages(icebergr_delete(tbl, id %in% c(1, 8)))
  files <- icebergr_files(tbl)
  expect_equal(unique(files$sort_order_id), order)
  expect_length(grep("g=a/", files$file_path, fixed = TRUE), 2L)
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = id > 6))$id, c(9L, 7L))

  # What stays, stays where it was, also if the table is partitioned otherwise by now.
  specs <- with(files, stats::setNames(spec_id, file_path))
  tbl <- icebergr_update_partitions(tbl, add = "bucket(2, id)", drop = "g")
  tbl <- suppressMessages(icebergr_delete(tbl, id == 3))
  expect_equal(unique(icebergr_files(tbl)$spec_id), unique(unname(specs)))
  # But for one that the table has no column for any more.
  tbl <- icebergr_update_schema(tbl, drop = "g")
  tbl <- suppressMessages(icebergr_delete(tbl, id == 7))
  expect_equal(in_order(tbl)$id, c(2L, 4:6, 9L))
  expect_equal(sort(unique(icebergr_files(tbl)$spec_id)), 0:1)
  expect_equal(icebergr_check(tbl)$problem, character())
})

test_that("rows whose partition was of missing values stay in a table without that column", {
  rows <- data.frame(id = 1:6, g = c("a", "a", NA, NA, "b", "b"), day = as.Date("2026-01-01") + c(0, NA, 0, NA, 0, NA))
  for (catalog in list(local_directory_catalog(), local_catalog())) {
    for (version in c(2, 3)) {
      name <- paste0("db.gone", version)
      tbl <- suppressMessages(icebergr_write(catalog, name, rows,
        partition_by = c("g", "days(day)"), format_version = version
      ))
      tbl <- icebergr_update_partitions(tbl, add = "bucket(2, id)", drop = c("g", "day_day"))
      tbl <- icebergr_update_schema(tbl, drop = c("g", "day"))
      tbl <- icebergr_append(tbl, data.frame(id = 7:9))
      for (id in c(3, 4, 6)) tbl <- suppressMessages(icebergr_delete(tbl, id == !!id))
      tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = c(1L, 10L)), by = "id"))
      tbl <- icebergr_table(catalog, name)
      expect_equal(in_order(tbl)$id, c(1:2, 5L, 7:10))
      expect_equal(icebergr_check(tbl)$problem, character())
    }
  }
})

test_that("how the files are written is up to the table and the call", {
  tbl <- local_sales(properties = c("write.parquet.compression-codec" = "gzip", "write.data.path" = NULL))
  tbl <- suppressMessages(icebergr_delete(tbl, id == 1, properties = c(reason = "asked for")))
  summary <- icebergr_snapshots(tbl)$summary[[2]]
  expect_match(summary, '"reason":"asked for"', fixed = TRUE)
  expect_match(summary, '"engine-name":"icebergr"', fixed = TRUE)
  expect_error(icebergr_delete(tbl, id == 2, properties = c("deleted-records" = "7")), "cannot set")
  expect_error(icebergr_delete(tbl, id == 2, compression = "zip"), "`compression` must be NULL")
  expect_error(icebergr_delete(tbl, id == 2, conflict = "ignore"), "must be one of")
})

# --- Other writers ----------------------------------------------------------------

# Every way to change rows, on those with `g == "a"`.
changes_of_a <- list(
  delete = function(tbl, ...) icebergr_delete(tbl, g == "a", ...),
  overwrite = function(tbl, ...) icebergr_overwrite(tbl, data.frame(id = 100L, g = "a", x = 0), where = g == "a", ...),
  dynamic = function(tbl, ...) icebergr_overwrite(tbl, data.frame(id = 100L, g = "a", x = 0), partitions = "dynamic", ...),
  upsert = function(tbl, ...) icebergr_upsert(tbl, data.frame(id = 1:2, g = "a", x = 0), by = c("id", "g"), ...)
)

test_that("what another writer does elsewhere in the table is kept", {
  for (name in names(changes_of_a)) {
    opened <- local_sales(partition_by = "g")
    now <- icebergr_append(opened, data.frame(id = 7L, g = "b", x = 1))
    now <- suppressMessages(icebergr_delete(now, id == 3))
    now <- icebergr_update_schema(now, add = data.frame(more = 1L), rename = c(y = "x"))
    now <- suppressMessages(icebergr_upsert(now, data.frame(id = 5L, more = 8L), by = "id"))
    if (name %in% c("overwrite", "dynamic", "upsert")) {
      # The rows are written with the columns that the handle knows, by their ids.
      expect_error(changes_of_a[[name]](opened), "the table's columns have changed", class = "icebergr_concurrent_commit")
      now <- icebergr_update_schema(now, rename = c(x = "y"))
    } else {
      expect_error(changes_of_a[[name]](opened), "the table's columns have changed", class = "icebergr_concurrent_commit")
      now <- icebergr_update_schema(now, rename = c(x = "y"))
    }
    files <- on_disk(opened)
    tbl <- suppressMessages(changes_of_a[[name]](opened))
    got <- in_order(tbl)
    expect_equal(got$id[got$g %in% "b"], c(4L, 7L), info = name)
    expect_equal(got$more[got$id == 5], 8L, info = name)
    expect_equal(nrow(icebergr_snapshots(tbl)), 5L)
    expect_equal(icebergr_check(tbl)$problem, character())
  }
})

test_that("a call whose result is not kept is one of the reasons for a conflict", {
  tbl <- local_sales()
  suppressMessages(icebergr_delete(tbl, id == 1))
  error <- expect_error(icebergr_delete(tbl, id == 2), "have changed since", class = "icebergr_concurrent_commit")
  expect_match(conditionMessage(error), "whose result was not assigned", fixed = TRUE)
  # An overwrite of all rows is about all of them as well.
  expect_error(icebergr_overwrite(tbl, sales), "have changed since", class = "icebergr_concurrent_commit")
})

test_that("rows that another writer has changed or added are not touched unseen", {
  for (name in names(changes_of_a)) {
    change <- changes_of_a[[name]]
    opened <- local_sales(partition_by = "g")
    before <- in_order(opened)
    other <- list(
      icebergr_append(opened, data.frame(id = 1L, g = "a", x = 50)),
      suppressMessages(icebergr_delete(opened, id == 2, conflict = "retry"))
    )
    now <- in_order(other[[2]])
    files <- on_disk(opened)
    error <- expect_error(change(opened), "the rows that this is about, .* have changed", class = "icebergr_concurrent_commit")
    expect_match(conditionMessage(error), "icebergr_reload()", fixed = TRUE)
    expect_equal(on_disk(opened), files, info = name)
    expect_equal(in_order(icebergr_reload(opened)), now, info = name)

    # On the table as it is by then, it is what a new handle would have done.
    tbl <- suppressMessages(change(opened, conflict = "retry"))
    got <- in_order(tbl)
    expect_equal(got$x[got$g %in% "a"], switch(name,
      delete = double(),
      upsert = c(0, 0),
      0
    ), info = name)
    expect_equal(got[!got$g %in% "a", ], before[!before$g %in% "a", ], ignore_attr = "row.names", info = name)
    expect_length(icebergr_check(tbl)$problem, 0L)
    expect_equal(in_order(opened), before)
  }
})

test_that("a change is not made again to a table with other columns, or to another table", {
  for (name in names(changes_of_a)) {
    change <- function(tbl) changes_of_a[[name]](tbl, conflict = "retry")
    opened <- local_sales(partition_by = "g")
    # `x` is a new column by now, and what it was has another name.
    now <- icebergr_update_schema(opened, rename = c(old = "x"))
    now <- icebergr_append(icebergr_update_schema(now, add = data.frame(x = 1)), data.frame(id = 1L, g = "a", old = 1, x = 2))
    expect_error(change(opened), "the table's columns have changed", class = "icebergr_concurrent_commit")
    expect_equal(icebergr_reload(opened)$metadata_location, now$metadata_location)

    icebergr_drop_table(opened$catalog, "db.t", purge = TRUE)
    new <- icebergr_write(opened$catalog, "db.t", sales)
    expect_error(change(opened), "dropped and created again", class = "icebergr_concurrent_commit")
    expect_equal(in_order(icebergr_reload(new)), sales)
  }
})

test_that("a column that another writer adds is NA in rows that are written again and again", {
  opened <- local_sales(partition_by = "g")
  now <- icebergr_append(opened, cbind(sales[1, ], more = 5L), evolve = TRUE)
  now <- suppressMessages(icebergr_overwrite(opened, sales[1:2, ], where = g == "a", conflict = "retry"))
  expect_equal(in_order(now)$more, rep(NA_integer_, 6))
  # An upsert says nothing about it, so it is what it was.
  tbl <- suppressMessages(icebergr_upsert(now, data.frame(id = 2L, more = 6L), by = "id"))
  tbl <- suppressMessages(icebergr_upsert(opened, data.frame(id = 2L, g = "a", x = 9), by = "id", conflict = "retry"))
  expect_equal(in_order(tbl)[2, c("x", "more")], data.frame(x = 9, more = 6L), ignore_attr = "row.names")
})

test_that("a stream cannot be written twice, so it is not retried", {
  tbl <- local_sales(partition_by = "g")
  stream <- function() nanoarrow::as_nanoarrow_array_stream(sales[1, ])
  expect_error(icebergr_overwrite(tbl, stream(), conflict = "retry"), "can be read only once")
  expect_error(icebergr_upsert(tbl, stream(), by = "id", conflict = "retry"), "can be read only once")
  expect_equal(in_order(suppressMessages(icebergr_overwrite(tbl, stream()))), sales[1, ])
})

# --- Overwrites -------------------------------------------------------------------

test_that("an overwrite replaces all rows, those of a condition, or whole partitions", {
  new <- data.frame(id = 10:12, g = c("a", "c", "c"), x = 0)
  parted <- function() local_sales(partition_by = "g", env = parent.frame())
  all <- said(icebergr_overwrite(parted(), new))
  expect_equal(in_order(all$tbl), new)
  expect_equal(all$numbers, c(deleted = 6, added = 3, files_rewritten = 0, files_removed = 3))
  expect_equal(in_order(suppressMessages(icebergr_overwrite(parted(), new, where = TRUE))), new)

  # The rows of `data` need not fit the condition.
  some <- said(icebergr_overwrite(parted(), new, where = id == 3))
  expect_equal(in_order(some$tbl)$id, c(1:2, 4:6, 10:12))
  expect_equal(some$numbers, c(deleted = 1, added = 3, files_rewritten = 1, files_removed = 0))

  parts <- said(icebergr_overwrite(parted(), new, partitions = "dynamic"))
  expect_equal(in_order(parts$tbl)$id, c(3:6, 10:12))
  expect_equal(parts$numbers, c(deleted = 2, added = 3, files_rewritten = 0, files_removed = 1))
  # The rows without a value are a partition too.
  na <- said(icebergr_overwrite(parts$tbl, data.frame(id = 20L, g = NA_character_, x = 1), partitions = "dynamic"))
  expect_equal(in_order(na$tbl)$id, c(3:4, 10:12, 20L))
  # Every state before is still there.
  history <- icebergr_snapshots(na$tbl)$snapshot_id
  expect_equal(in_order(na$tbl, snapshot_id = history[[1]])$id, 1:6)
  expect_equal(in_order(na$tbl, snapshot_id = history[[2]])$id, c(3:6, 10:12))

  tbl <- parted()
  expect_error(icebergr_overwrite(tbl, new, where = id == 3, partitions = "dynamic"), "not both")
  expect_error(icebergr_overwrite(tbl, new, partitions = "all"), "must be \"dynamic\"")
  expect_error(icebergr_overwrite(tbl, new[1:2]), "missing column \"x\"")
  expect_error(icebergr_overwrite(tbl, cbind(new, z = 1)), "that the table does not: z")
})

test_that("whole partitions are replaced only if it is clear which these are", {
  tbl <- local_sales()
  expect_error(icebergr_overwrite(tbl, sales, partitions = "dynamic"), "not partitioned")
  tbl <- icebergr_update_partitions(tbl, add = "g")
  files <- on_disk(tbl)
  expect_error(icebergr_overwrite(tbl, sales, partitions = "dynamic"), "before it was partitioned as it is now")
  expect_equal(on_disk(tbl), files)
  tbl <- suppressMessages(icebergr_overwrite(tbl, sales))
  expect_equal(in_order(suppressMessages(icebergr_overwrite(tbl, sales[1, ], partitions = "dynamic")))$id, c(1L, 3:6))
})

test_that("0 and -0 are the same partition", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, x = c(0, -0, 1)), partition_by = "x")
  expect_length(data_files(tbl), 3L)
  tbl <- suppressMessages(icebergr_overwrite(tbl, data.frame(id = 4L, x = -0), partitions = "dynamic"))
  expect_equal(in_order(tbl)$id, 3:4)
})

test_that("an overwrite with no rows deletes, or does nothing for partitions", {
  tbl <- local_sales(partition_by = "g")
  none <- sales[0, ]
  expect_message(after <- icebergr_overwrite(tbl, none, where = g == "a"), "Deleted 2 rows, and `data` has none to add")
  expect_equal(in_order(after)$id, 3:6)
  expect_message(after <- icebergr_overwrite(after, none), "Deleted 4 rows")
  expect_equal(icebergr_count(after), 0)
  expect_message(same <- icebergr_overwrite(after, none), "nothing was changed")
  expect_identical(same, after)
  expect_message(after <- icebergr_overwrite(after, sales), "Added 6 rows. There was none to replace.", fixed = TRUE)
  expect_warning(same <- icebergr_overwrite(after, none, partitions = "dynamic"), "no rows", class = "icebergr_no_rows")
  expect_identical(same, after)
})

test_that("new columns come with an overwrite, in the same commit", {
  tbl <- local_sales()
  new <- cbind(sales[1:2, ], note = c("p", NA))
  expect_error(icebergr_overwrite(tbl, new), "that the table does not: note")
  after <- suppressMessages(icebergr_overwrite(tbl, new, where = id <= 3, evolve = TRUE))
  expect_equal(in_order(after)$note, c("p", rep(NA, 4)))
  expect_equal(nrow(icebergr_snapshots(after)), 2L)
  expect_equal(icebergr_check(after)$problem, character())
})

test_that("icebergr_write() overwrites a table, or makes it", {
  for (catalog in list(local_directory_catalog(), local_catalog())) {
    expect_no_message(tbl <- icebergr_write(catalog, "db.t", sales, mode = "overwrite", partition_by = "g"))
    expect_equal(in_order(tbl), sales)
    expect_message(tbl <- icebergr_write(catalog, "db.t", sales[2:3, ], mode = "overwrite"), "Replaced 6 rows with 2")
    expect_equal(in_order(tbl)$id, 2:3)
    expect_equal(icebergr_partitions(tbl)$name, "g")
    expect_warning(
      suppressMessages(icebergr_write(catalog, "db.t", sales, mode = "overwrite", partition_by = "id")),
      "had no effect"
    )
    expect_error(icebergr_write(catalog, "db.t", sales, mode = "create"), "\"overwrite\" to replace")
    expect_error(icebergr_write(catalog, "db.t", sales, max_partitions = 2), "more than 2 partitions")
  }
})

test_that("an error in creating the table names the function that was called, and not its code", {
  error <- tryCatch(
    icebergr_write(local_directory_catalog(), "db.t", sales, partition_by = "nope"),
    error = identity
  )
  expect_equal(as.character(error$call[[1]]), "icebergr_write")
})

# --- Upserts ----------------------------------------------------------------------

test_that("a row takes the place of the one with its key, or is added", {
  tbl <- local_sales()
  new <- data.frame(id = c(2L, 7L), g = c("z", NA), x = c(NA, 1))
  one <- said(icebergr_upsert(tbl, new, by = "id"))
  expect_equal(in_order(one$tbl), rbind(sales[1, ], new[1, ], sales[3:6, ], new[2, ]), ignore_attr = "row.names")
  expect_equal(one$numbers, c(
    deleted = 1, added = 1, updated = 1, unchanged = 0, left_out = 0, files_rewritten = 1, files_removed = 0
  ))
  # Again, and there is nothing to do.
  expect_message(same <- icebergr_upsert(one$tbl, new, by = "id"), "already has 2 rows")
  expect_identical(same, one$tbl)

  only <- said(icebergr_upsert(local_sales(), new, by = "id", insert = FALSE))
  expect_equal(in_order(only$tbl)$id, 1:6)
  expect_equal(only$numbers[c("added", "updated", "left_out")], c(added = 0, updated = 1, left_out = 1))
  only <- said(icebergr_upsert(local_sales(), new, by = "id", update = FALSE))
  expect_equal(in_order(only$tbl)$g[c(2, 7)], c("a", NA))
  expect_equal(only$numbers[c("added", "updated", "left_out")], c(added = 1, updated = 0, left_out = 1))
  tbl <- local_sales()
  expect_error(icebergr_upsert(tbl, new, by = "id", update = FALSE, insert = FALSE), "nothing to do")
  expect_warning(same <- icebergr_upsert(tbl, new[0, ], by = "id"), "no rows", class = "icebergr_no_rows")
  expect_identical(same, tbl)
})

test_that("the key is the table's identifier unless another is given", {
  tbl <- local_sales()
  expect_error(icebergr_upsert(tbl, sales), "identifier columns")
  # Which has to be required, so it is made with the table.
  catalog <- tbl$catalog
  tbl <- icebergr_create_table(catalog, "db.u", sales, required = "id")
  tbl <- icebergr_append(icebergr_update_schema(tbl, identifier = "id"), sales)
  tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = 6:7, g = "q", x = 0)))
  expect_equal(in_order(tbl)$g, c("a", "a", "b", "b", NA, "q", "q"))

  expect_error(icebergr_upsert(tbl, sales, by = "nope"), "not a column of the table: \"nope\"")
  expect_error(icebergr_upsert(tbl, sales, by = c("id", "id")), "more than once")
  expect_error(icebergr_upsert(tbl, sales, by = c(id = "x")), "must name columns")
  expect_error(icebergr_upsert(tbl, sales, by = 1), "must name columns")
  expect_error(icebergr_upsert(tbl, sales, by = character()), "must name columns")
  expect_error(icebergr_upsert(tbl, sales[-1], by = "id"), "missing column \"id\", by which")
  nested <- icebergr_write(catalog, "db.n", tibble::tibble(id = 1L, l = list(1:2), s = tibble::tibble(a = 1L)))
  expect_error(icebergr_upsert(nested, sales, by = c("id", "l")), "by \"l\", which is a list")
  expect_error(icebergr_upsert(nested, sales, by = "s"), "by \"s\", which is a struct")
  error <- tryCatch(icebergr_upsert(tbl, sales, by = "nope"), error = identity)
  expect_equal(as.character(error$call[[1]]), "icebergr_upsert")
})

test_that("a key has a value in every row of the data, and one row for each", {
  tbl <- local_sales()
  files <- on_disk(tbl)
  data <- data.frame(id = c(8L, 9L, 9L), g = "a", x = c(0, NA, NaN))
  expect_error(icebergr_upsert(tbl, data, by = "id"), "more than one row with id = 9: rows 2 and 3")
  expect_error(icebergr_upsert(tbl, data[1:2, ], by = c("id", "x")), "\"x\" is NA in row 2")
  expect_error(icebergr_upsert(tbl, data[c(1, 3), ], by = "x"), "\"x\" is NaN in row 2")
  # 0 and -0 are the same key, as they are the same number.
  expect_error(icebergr_upsert(tbl, data.frame(id = 1:2, g = "a", x = c(0, -0)), by = "x"), "more than one row")
  expect_equal(on_disk(tbl), files)
  zeros <- icebergr_write(tbl$catalog, "db.zeros", data.frame(x = c(0, -0, 1), n = 1:3))
  zeros <- suppressMessages(icebergr_upsert(zeros, data.frame(x = -0, n = 9L), by = "x"))
  expect_equal(in_order(zeros, by = "x")$n, c(9L, 3L))
})

test_that("rows are found by keys of any type, few or many, and of several columns", {
  n <- 1500L
  at <- as.POSIXct("1969-12-01", tz = "UTC") + (seq_len(n) - 700) * 1234.5
  data <- data.frame(
    int = seq_len(n) - 700L, dbl = (seq_len(n) - 700) / 8, chr = paste0("k", seq_len(n), "\u00e9"),
    day = as.Date("1970-01-01") + seq_len(n) - 700, at = at, dec = (seq_len(n) - 700) / 4,
    lng = (seq_len(n) - 700) * 2^33, flt = (seq_len(n) - 700) / 2, lgl = seq_len(n) %% 2 == 0, value = 0
  )
  types <- c(dec = "decimal(12, 2)", lng = "long", flt = "float")
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data[seq(1, n, 2), ], types = types)
  tbl <- icebergr_append(tbl, data[seq(2, n, 4), ])
  first <- icebergr_snapshots(tbl)$snapshot_id[[2]]
  there <- c(seq(1, n, 2), seq(2, n, 4))
  for (by in c(as.list(setdiff(names(data), c("lgl", "value"))), list(c("lgl", "chr"), c("day", "int", "dec")))) {
    for (rows in list(c(4L, 5L, 6L), 1:1000)) {
      new <- transform(data[rows, ], value = 1)
      one <- said(icebergr_upsert(icebergr_rollback(tbl, first), new, by = by))
      tbl <- one$tbl
      info <- paste(c(by, length(rows)), collapse = " ")
      expect_equal(one$numbers[["updated"]], sum(rows %in% there), info = info)
      expect_equal(one$numbers[["added"]], sum(!rows %in% there), info = info)
      got <- icebergr_collect(one$tbl)
      expect_setequal(got$int[got$value == 1], new$int)
      expect_equal(anyDuplicated(got$int), 0L)
      expect_equal(nrow(got), length(union(rows, there)))
    }
  }
})

test_that("one row takes the place of several that have its key", {
  tbl <- local_sales()
  tbl <- icebergr_append(tbl, sales[1:2, ])
  one <- said(icebergr_upsert(tbl, sales[1, ], by = "id"))
  expect_equal(one$numbers[c("deleted", "updated")], c(deleted = 2, updated = 1))
  expect_equal(in_order(one$tbl)$id, c(1L, 2L, 2L, 3:6))
})

test_that("a column that the data does not have keeps its value", {
  tbl <- local_sales(partition_by = "g")
  one <- said(icebergr_upsert(tbl, data.frame(x = c(10, 70), id = c(1L, 7L)), by = "id"))
  expect_equal(in_order(one$tbl), rbind(transform(sales, x = c(10, x[-1])), data.frame(id = 7L, g = NA, x = 70)))
  # The same column again is no change, whatever the others are.
  expect_equal(said(icebergr_upsert(one$tbl, data.frame(id = 1L, x = 10), by = "id"))$numbers[["unchanged"]], 1)
  expect_equal(said(icebergr_upsert(one$tbl, data.frame(id = 1:3), by = "id"))$numbers[["unchanged"]], 3)

  # With another column to come.
  tbl <- local_sales()
  tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = 4:5, note = c("p", NA)), by = "id", evolve = TRUE))
  expect_equal(in_order(tbl), cbind(sales, note = c(NA, NA, NA, "p", NA, NA)))

  # Which of several rows it would be from cannot be known.
  twice <- icebergr_append(tbl, cbind(sales[1, ], note = NA))
  expect_error(icebergr_upsert(twice, data.frame(id = 1L, x = 3), by = "id"), "more than one row with id = 1")
  # Nor is there a value where one is needed.
  strict <- icebergr_create_table(tbl$catalog, "db.strict", sales[c(1, 2)], required = "g")
  strict <- icebergr_append(strict, data.frame(id = 1L, g = "a"))
  expect_error(icebergr_upsert(strict, data.frame(id = 1:2), by = "id"), "missing column \"g\", which every row")
  expect_equal(said(icebergr_upsert(strict, data.frame(id = 1L), by = "id"))$numbers[["unchanged"]], 1)
})

test_that("nested columns are compared, kept and written again", {
  data <- tibble::tibble(
    id = 1:4,
    l = list(c("a", "b"), character(), NULL, "c"),
    s = tibble::tibble(x = c(1.5, NA, 2, 3), t = tibble::tibble(y = c("p", NA, "q", "r")))
  )
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data)
  expect_equal(said(icebergr_upsert(tbl, data, by = "id"))$numbers[["unchanged"]], 4)
  new <- data[2:3, ]
  new$l[[1]] <- NA_character_
  new$s$t$y[[2]] <- "z"
  one <- said(icebergr_upsert(tbl, new, by = "id"))
  expect_equal(one$numbers[["updated"]], 2)
  tbl <- one$tbl
  got <- icebergr_collect(tbl)
  got <- got[order(got$id), ]
  expect_equal(lapply(got$l, identity), list(c("a", "b"), NA_character_, NULL, "c"))
  expect_equal(got$s$t$y, c("p", NA, "z", "r"))
  # Kept, where the data does not have them.
  tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = c(1L, 9L), n = 5L), by = "id", evolve = TRUE))
  got <- icebergr_collect(tbl)
  got <- got[order(got$id), ]
  expect_equal(lapply(got$l, identity), list(c("a", "b"), NA_character_, NULL, "c", NULL))
  expect_equal(got$s$t$y, c("p", NA, "z", "r", NA))
  expect_equal(got$n, c(5L, NA, NA, NA, 5L))
})

# --- Branches ---------------------------------------------------------------------

test_that("rows can be written to a branch, checked there and published", {
  for (version in 1:3) {
    tbl <- local_sales(partition_by = "g", format_version = version)
    expect_error(icebergr_append(tbl, sales, branch = "audit"), "no branch \"audit\"", class = "icebergr_not_found")
    tbl <- icebergr_create_branch(tbl, "audit")
    tbl <- icebergr_append(tbl, data.frame(id = 7:8, g = "a", x = c(1, NA)), branch = "audit")
    tbl <- suppressMessages(icebergr_delete(tbl, id == 1, branch = "audit"))
    tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = 3L, x = 33), by = "id", branch = "audit"))
    tbl <- suppressMessages(icebergr_overwrite(tbl, data.frame(id = 9L, g = "c", x = 0), where = is.na(g), branch = "audit"))
    expect_equal(in_order(tbl), sales)
    expect_equal(in_order(icebergr_table(tbl$catalog, "db.t")), sales)
    staged <- in_order(tbl, ref = "audit")
    expect_equal(staged$id, c(2:4, 7:9))
    expect_equal(staged$x[[2]], 33)

    tbl <- icebergr_fast_forward(tbl, "main", to = "audit")
    expect_equal(in_order(tbl), staged)
    expect_equal(icebergr_fast_forward(tbl, "main", to = "audit")$metadata_location, tbl$metadata_location)
    expect_equal(icebergr_check(tbl)$problem, character())
    expect_equal(summary(tbl)$total_records, 6)
    # `main` is a branch like any other to write to, and so is the current state.
    tbl <- icebergr_append(tbl, sales[1, ], branch = "main")
    expect_equal(in_order(tbl)$id, c(1:4, 7:9))
  }
})

test_that("a branch goes forward only to what has all that it has", {
  tbl <- icebergr_create_branch(local_sales(), "audit")
  tbl <- icebergr_append(tbl, sales[1, ], branch = "audit")
  tbl <- icebergr_append(tbl, sales[2, ])
  expect_error(icebergr_fast_forward(tbl, "main", to = "audit"), "would be lost", class = "icebergr_concurrent_commit")
  expect_error(icebergr_fast_forward(tbl, "main", to = "nope"), "no branch or tag \"nope\"", class = "icebergr_not_found")
  expect_error(icebergr_fast_forward(tbl, "nope", to = "main"), "no branch \"nope\"", class = "icebergr_not_found")
  expect_error(icebergr_fast_forward(tbl, "main", to = ""), "`to` must not be empty")
  # Any branch can be moved, and to a tag as well, and a tag stays where it is.
  tbl <- icebergr_create_tag(tbl, "v1")
  tbl <- icebergr_create_branch(tbl, "old", snapshot_id = icebergr_snapshots(tbl)$snapshot_id[[1]], keep_snapshots = 3)
  tbl <- icebergr_fast_forward(tbl, "old", to = "v1")
  refs <- icebergr_refs(tbl)
  expect_equal(refs$snapshot_id[refs$name == "old"], refs$snapshot_id[refs$name == "v1"])
  expect_equal(refs$min_snapshots_to_keep[refs$name == "old"], 3)
  expect_error(icebergr_fast_forward(tbl, "v1", to = "main"), "is a tag")
  expect_error(icebergr_append(tbl, sales, branch = "v1"), "is a tag")
})

test_that("the first rows of a table can go to a branch once there is a state to start from", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", sales)
  expect_equal(in_order(icebergr_append(tbl, sales, branch = "main")), sales)
})

test_that("what another writer does to one branch is not in the way of another", {
  opened <- icebergr_create_branch(local_sales(), "audit")
  icebergr_append(opened, data.frame(id = 1L, g = "a", x = 1))
  tbl <- suppressMessages(icebergr_delete(opened, id == 1, branch = "audit"))
  expect_equal(in_order(tbl)$id, c(1L, 1:6))
  expect_equal(in_order(tbl, ref = "audit")$id, 2:6)
  expect_error(icebergr_delete(opened, id == 1), "have changed since", class = "icebergr_concurrent_commit")
})
