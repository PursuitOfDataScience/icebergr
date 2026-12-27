# Reading only the rows that were appended after a snapshot. test-model.R does it between the
# states of tables that it changes at random, and test-engines.R between those of Spark's tables.

now <- function(tbl) with(icebergr_refs(tbl), snapshot_id[name == "main"])
ids <- function(tbl, ...) icebergr_collect(icebergr_scan(tbl, ...))$id
rows_of_append <- function(i) data.frame(id = as.integer(10 * i + 1:2), x = as.numeric(i))
ids_of_appends <- function(i) as.integer(rbind(10 * i + 1, 10 * i + 2))

# A table that two rows were appended to `n` times, and the snapshot that each of those made.
appended <- function(n, ..., catalog = local_directory_catalog(env = env), env = parent.frame()) {
  tbl <- icebergr_write(catalog, "db.t", rows_of_append(1), ...)
  for (i in seq_len(n)[-1L]) tbl <- icebergr_append(tbl, rows_of_append(i))
  list(tbl = tbl, at = icebergr_snapshots(tbl)$snapshot_id)
}

test_that("a read after a snapshot is of the rows that were appended since", {
  t <- appended(4)
  for (i in 1:4) {
    expect_equal(ids(t$tbl, after = t$at[[i]]), ids_of_appends(seq_len(4)[-seq_len(i)]))
  }
  # Up to a state of the past too, however it is given.
  since <- function(...) ids(t$tbl, after = t$at[[1L]], ...)
  expect_equal(since(snapshot_id = t$at[[3L]]), ids_of_appends(2:3))
  expect_equal(since(as_of = icebergr_snapshots(t$tbl)$timestamp[[3L]]), ids_of_appends(2:3))
  tagged <- icebergr_create_tag(t$tbl, "then", snapshot_id = t$at[[2L]])
  expect_equal(ids(tagged, after = t$at[[1L]], ref = "then"), ids_of_appends(2))
  expect_equal(ids(tagged, after = t$at[[1L]], ref = "main"), ids_of_appends(2:4))

  # A handle shows the table as it was when it was opened, and so does a read of it.
  expect_equal(nrow(icebergr_snapshots(icebergr_append(t$tbl, rows_of_append(5)))), 5L)
  expect_equal(since(), ids_of_appends(2:4))
})

test_that("a program that reads what is new each time has seen every row once", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", rows_of_append(1), partition_by = "bucket(2, id)")
  copy <- NULL
  last <- NULL
  for (i in 2:5) {
    # The first time, with nothing to go on from, that is all of them.
    copy <- icebergr_write(catalog, "db.copy", icebergr_scan(tbl, after = last))
    last <- now(tbl)
    tbl <- icebergr_append(tbl, rows_of_append(i))
    if (i == 3) tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  }
  expect_equal(sort(ids(copy)), ids_of_appends(1:4))
  expect_equal(sort(ids(tbl, after = last)), ids_of_appends(5))
})

test_that("it goes with everything else that a scan can do", {
  t <- appended(4)
  scan <- function(...) icebergr_scan(t$tbl, after = t$at[[1L]], ...)
  expect_equal(icebergr_collect(scan(select = "x"))$x, rep(c(2, 3, 4), each = 2))
  expect_equal(icebergr_collect(scan(filter = x > 2 & id != 32L))$id, c(31L, 41L, 42L))
  expect_equal(icebergr_collect(scan(limit = 3))$id, c(21L, 22L, 31L))
  expect_equal(icebergr_count(scan()), 6)
  expect_equal(icebergr_count(scan(filter = x < 3)), 2)
  expect_equal(icebergr_count(icebergr_scan(t$tbl, after = t$at[[4L]])), 0)
  suppressMessages(expect_equal(icebergr_collect(scan(filter = id %% 2L == 1L, unsupported = "local"))$id, c(21L, 31L, 41L)))
  expect_equal(unlist(icebergr_scan_batches(scan(), function(batch) batch$id)), ids_of_appends(2:4))
  expect_equal(as.data.frame(nanoarrow::as_nanoarrow_array_stream(scan()))$id, ids_of_appends(2:4))

  files <- icebergr_files(t$tbl)$file_path
  read <- icebergr_scan_plan(scan())$data_file_path
  expect_length(read, 3L)
  expect_true(all(read %in% files))
  expect_equal(nrow(icebergr_scan_plan(scan(filter = x == 3))), 1L)
  expect_output(print(scan()), paste0("after: +", t$at[[1L]], " .what was appended since."))

  # No rows are a table with the same columns.
  none <- icebergr_collect(icebergr_scan(t$tbl, after = t$at[[4L]]))
  expect_equal(none, icebergr_collect(t$tbl)[0L, ])

  # The scan of a session that has ended.
  saved <- withr::local_tempfile()
  saveRDS(scan(filter = x > 3), saved)
  expect_equal(icebergr_collect(readRDS(saved))$id, ids_of_appends(4))

  skip_if_not_installed("dplyr")
  expect_equal(dplyr::collect(dplyr::filter(scan(), x == 3, id > 31L))$id, 32L)
})

test_that("files that were put together since have nothing new in them", {
  t <- appended(3)
  compacted <- suppressMessages(icebergr_compact(t$tbl, files = icebergr_files(t$tbl)$file_path, dry_run = FALSE))
  expect_equal(icebergr_snapshots(compacted)$operation, c(rep("append", 3L), "replace"))
  expect_equal(nrow(icebergr_files(compacted)), 1L)
  expect_equal(ids(compacted, after = t$at[[3L]]), integer())
  # The rows are read from the files that they came in, which are there as long as the snapshots.
  expect_equal(ids(compacted, after = t$at[[1L]]), ids_of_appends(2:3))
  more <- icebergr_append(compacted, rows_of_append(4))
  expect_equal(ids(more, after = t$at[[1L]]), ids_of_appends(2:4))
  expect_equal(ids(more, after = now(compacted)), ids_of_appends(4))

  # Manifests that were merged name the files of several snapshots.
  merging <- appended(5, properties = c("commit.manifest.min-count-to-merge" = "2"))
  expect_lt(nrow(icebergr_manifests(merging$tbl)), 5L)
  for (i in 1:5) {
    expect_equal(ids(merging$tbl, after = merging$at[[i]]), ids_of_appends(seq_len(5)[-seq_len(i)]))
  }
})

test_that("the rows have the columns of the state that is read", {
  t <- appended(2)
  tbl <- icebergr_update_schema(t$tbl, add = data.frame(new = character()), rename = c(value = "x"))
  tbl <- icebergr_append(tbl, data.frame(id = 31L, value = 3, new = "a"))
  expect_equal(
    as.data.frame(icebergr_collect(icebergr_scan(tbl, after = t$at[[1L]]))),
    data.frame(id = c(21L, 22L, 31L), value = c(2, 2, 3), new = c(NA, NA, "a"))
  )
  expect_equal(ids(tbl, after = t$at[[1L]], filter = is.na(new) | value > 2), c(21L, 22L, 31L))
  # As it was then.
  then <- icebergr_collect(icebergr_scan(tbl, after = t$at[[1L]], snapshot_id = t$at[[2L]]))
  expect_equal(as.data.frame(then), rows_of_append(2))
  tbl <- icebergr_update_schema(tbl, drop = "value", types = c(id = "long"))
  expect_named(icebergr_collect(icebergr_scan(tbl, after = t$at[[1L]])), c("id", "new"))
  expect_equal(as.integer(ids(tbl, after = t$at[[1L]], filter = id > 21L)), c(22L, 31L))
})

test_that("a change of rows that were there is an error, which says whose it is and how to go on", {
  data <- data.frame(id = c(11L, 90L), x = 0)
  changes <- list(
    # A whole file, and one row of it.
    "deleted rows" = function(tbl) icebergr_delete(tbl, id < 20L),
    "deleted or replaced rows" = function(tbl) icebergr_delete(tbl, id == 12L),
    "deleted or replaced rows" = function(tbl) icebergr_upsert(tbl, data, by = "id"),
    "deleted or replaced rows" = function(tbl) icebergr_overwrite(tbl, data, where = id < 20L)
  )
  for (i in seq_along(changes)) {
    named <- names(changes)[[i]]
    t <- appended(2)
    tbl <- suppressMessages(changes[[i]](t$tbl))
    by <- now(tbl)
    tbl <- icebergr_append(tbl, rows_of_append(3))
    err <- expect_error(icebergr_scan(tbl, after = t$at[[2L]]), class = "icebergr_not_incremental", info = named)
    expect_s3_class(err, "icebergr_error")
    said <- conditionMessage(err)
    expect_match(said, paste0("napshot ", by, " ", named, ", so the rows appended after ", t$at[[2L]]), info = named)
    expect_match(said, "Read the whole table once", fixed = TRUE, info = named)
    expect_match(said, paste0("`after = \"", by, "\"`"), fixed = TRUE, info = named)
    expect_equal(err$call[[1L]], quote(icebergr_scan))
    # What it advises.
    expect_equal(ids(tbl, after = by), ids_of_appends(3), info = named)
    expect_equal(ids(tbl, after = t$at[[1L]], snapshot_id = t$at[[2L]]), ids_of_appends(2), info = named)
    # The first change, if there are several.
    again <- suppressMessages(icebergr_delete(tbl, id == 31L))
    expect_error(icebergr_scan(again, after = t$at[[2L]]), paste("napshot", by), info = named)
  }
})

test_that("every change that only adds rows counts as an append", {
  t <- appended(1)
  tbl <- suppressMessages(icebergr_upsert(t$tbl, rows_of_append(2), by = "id"))
  tbl <- suppressMessages(icebergr_overwrite(tbl, rows_of_append(3), where = id == 0L))
  tbl <- suppressMessages(icebergr_update_schema(tbl, drop = "x"))
  tbl <- suppressMessages(icebergr_add_files(tbl, foreign_file("ids")))
  expect_equal(ids(tbl, after = t$at[[1L]]), c(ids_of_appends(2:3), 1:3))
})

test_that("a snapshot that did not lead to the state is an error", {
  t <- appended(3)
  refused <- function(tbl, ..., says) {
    expect_error(icebergr_scan(tbl, ...), says, class = "icebergr_not_incremental")
  }
  # A later one.
  refused(t$tbl, after = t$at[[3L]], snapshot_id = t$at[[2L]], says = "did not lead to the state")
  # One that was rolled back.
  tbl <- icebergr_append(icebergr_rollback(t$tbl, t$at[[2L]]), rows_of_append(4))
  refused(tbl, after = t$at[[3L]], says = "was rolled back")
  expect_equal(ids(tbl, after = t$at[[1L]]), ids_of_appends(c(2, 4)))

  # Of another branch, whose own rows are found.
  tbl <- icebergr_create_branch(tbl, "side", snapshot_id = t$at[[1L]])
  tbl <- icebergr_append(tbl, rows_of_append(5), branch = "side")
  side <- with(icebergr_refs(tbl), snapshot_id[name == "side"])
  expect_equal(ids(tbl, after = t$at[[1L]], ref = "side"), ids_of_appends(5))
  refused(tbl, after = side, says = "is on another branch")
  refused(tbl, after = t$at[[2L]], ref = "side", says = "is on another branch")

  refused(tbl, after = "123", says = "not in this table's history")
  empty <- icebergr_create_table(tbl$catalog, "db.empty", data.frame(id = 1L))
  refused(empty, after = "123", says = "not in this table's history")

  refused(tbl, after = 123, says = "napshot 123 is not in this table's history")
  expect_error(icebergr_scan(tbl, after = "yesterday"), "yesterday")
  expect_error(icebergr_scan(tbl, after = 1.5), "`after` must be a whole number")
  expect_error(icebergr_scan(tbl, after = 2^60), "`after` is too large to be represented exactly")
  expect_error(icebergr_scan(tbl, after = c("1", "2")), "`after` must be a single snapshot id")
})

test_that("what an expired snapshot was followed by can be read if the next one is there", {
  t <- appended(4)
  tbl <- suppressMessages(icebergr_expire_snapshots(t$tbl, snapshot_ids = t$at[[1L]]))
  expect_equal(ids(tbl, after = t$at[[1L]]), ids_of_appends(2:4))
  tbl <- suppressMessages(icebergr_expire_snapshots(tbl, snapshot_ids = t$at[[2L]], delete_files = TRUE))
  expect_error(
    icebergr_scan(tbl, after = t$at[[1L]]), "expired together with one that came after it",
    class = "icebergr_not_incremental"
  )
  expect_equal(ids(tbl, after = t$at[[2L]]), ids_of_appends(3:4))
  # Files that only an expired snapshot read are gone, and those of the others are not.
  tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  tbl <- suppressMessages(icebergr_expire_snapshots(tbl, snapshot_ids = t$at[3:4], delete_files = TRUE))
  expect_error(icebergr_scan(tbl, after = t$at[[2L]]), class = "icebergr_not_incremental")
  expect_equal(ids(tbl, after = t$at[[4L]]), integer())
  expect_equal(ids(icebergr_append(tbl, rows_of_append(5)), after = t$at[[4L]]), ids_of_appends(5))
})

test_that("a table in format 1 is read so too, unless a snapshot does not say what it did", {
  t <- appended(3, format_version = 1)
  expect_equal(ids(t$tbl, after = t$at[[1L]]), ids_of_appends(2:3))

  metadata <- sub("^file:(//)?", "", t$tbl$metadata_location)
  json <- paste(readLines(metadata, warn = FALSE), collapse = "")
  said <- regmatches(json, gregexpr("\"summary\":[{][^}]*[}],?", json))[[1L]]
  expect_length(said, 3L)
  # Which only the first format leaves to the writer.
  silent <- file.path(dirname(metadata), metadata_file_name())
  writeLines(gsub("\"summary\":[{][^}]*[}],?", "", json), silent)
  catalog <- icebergr_catalog("memory", warehouse = t$tbl$catalog$warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_register_table(catalog, "db.t", silent)
  expect_equal(ids(tbl), ids_of_appends(1:3))
  expect_error(
    icebergr_scan(tbl, after = t$at[[1L]]), paste("napshot", t$at[[2L]], "does not say what it changed"),
    class = "icebergr_not_incremental"
  )
  expect_equal(ids(tbl, after = t$at[[3L]]), integer())
})
