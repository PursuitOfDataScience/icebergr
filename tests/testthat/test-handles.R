# A table's handle, and a scan, look like a data frame that has not been read.

test_that("names, dimensions and structure come from the metadata", {
  tbl <- local_fixture_table(rows = 10)
  columns <- c("id", "event", "amount", "day", "recorded_at")
  expect_equal(names(tbl), columns)
  expect_equal(colnames(tbl), columns)
  expect_null(rownames(tbl))
  expect_length(tbl, 5L)
  expect_identical(dim(tbl), c(20L, 5L))
  expect_identical(nrow(tbl), 20L)
  expect_identical(ncol(tbl), 5L)

  scan <- icebergr_scan(tbl, select = c("day", "_file", when = "recorded_at"), limit = 7)
  expect_equal(names(scan), c("day", "_file", "when"))
  expect_identical(dim(scan), c(7L, 3L))
  expect_identical(dim(icebergr_scan(tbl, limit = 700)), c(20L, 5L))
  expect_identical(dim(icebergr_scan(tbl, filter = id > 3)), c(NA_integer_, 5L))
  first <- icebergr_snapshots(tbl)$snapshot_id[[1L]]
  expect_identical(nrow(icebergr_scan(tbl, snapshot_id = first)), 10L)
  expect_identical(nrow(icebergr_scan(tbl, after = first)), NA_integer_)
  expect_equal(icebergr_count(icebergr_scan(tbl, snapshot_id = first)), 10)
  expect_equal(icebergr_count(icebergr_scan(tbl, limit = 3)), 3)

  expect_equal(
    capture.output(str(tbl)),
    c(
      "Iceberg table db.events: 20 rows, 5 columns", " $ id         : int", " $ event      : string",
      " $ amount     : double", " $ day        : date", " $ recorded_at: timestamptz"
    )
  )
  expect_equal(
    capture.output(str(icebergr_scan(tbl, filter = id > 3, select = c(n = "id", "_pos")))),
    c("Scan of the Iceberg table db.events: rows not counted, 2 columns", " $ n   : int", " $ _pos: long")
  )
  expect_match(capture.output(str(list(a = tbl))), "..$ day", fixed = TRUE, all = FALSE)
})

test_that("a table without rows has none, and one with many more than an integer counts says so", {
  tbl <- icebergr_create_table(local_namespace(), "db.none", data.frame(id = integer()))
  expect_identical(dim(tbl), c(0L, 1L))
  expect_output(print(tbl), "snapshot: <none>", fixed = TRUE)
  expect_output(print(tbl), "rows:     0", fixed = TRUE)
  local_mocked_bindings(known_rows = function(scan) 3e9)
  expect_identical(dim(tbl), c(3e9, 1))
})

test_that("a column is read by its name or its position, whole and exactly", {
  tbl <- local_fixture_table(rows = 10)
  all <- icebergr_collect(tbl)
  expect_identical(tbl$amount, all$amount)
  expect_identical(tbl[["recorded_at"]], all$recorded_at)
  expect_identical(tbl[[2]], all$event)
  expect_identical(getElement(tbl, "day"), all$day)
  # Not the part of the handle that is called `ident`.
  expect_identical(tbl$id, all$id)
  scan <- icebergr_scan(tbl, filter = id > 1005, select = c(n = "id", "amount"))
  expect_identical(scan$n, 1006:1010)
  expect_identical(scan[[2]], all$amount[all$id > 1005])

  expect_error(tbl$amoun, "no column `amoun`")
  expect_error(tbl$amoun, "Columns are: id, event, amount, day, recorded_at", fixed = TRUE)
  expect_error(tbl[[6]], "no column 6")
  expect_error(tbl[[c("id", "day")]], "by its name, or by its position")
  expect_error(tbl[[NA]], "by its name, or by its position")
  expect_error(scan$id, "Columns are: n, amount.", fixed = TRUE)
  expect_identical(lapply(tbl, class), lapply(all, class))
  expect_identical(as.list(scan), as.list(icebergr_collect(scan)))
})

test_that("columns that are called as the parts of a handle or a scan are still columns", {
  d <- data.frame(
    ptr = 1:3, catalog = c("a", "b", "c"), ident = 4:6, metadata_location = 7:9, tbl = 10:12,
    select = 13:15, names = 16:18, limit = 19:21, ref = 22:24, branch = 25:27, after = 28:30,
    filter_json = 31:33, conditions = 34:36, snapshot_id = 37:39
  )
  tbl <- icebergr_write(local_directory_catalog(), "db.t", d)
  tbl <- icebergr_append(tbl, d)
  twice <- rbind(d, d)
  scan <- icebergr_scan(tbl, filter = ptr > 0L)
  for (name in names(d)) {
    expect_identical(tbl[[name]], twice[[name]], info = name)
    expect_identical(scan[[name]], twice[[name]], info = name)
  }
  expect_identical(as.data.frame(scan), twice)
  expect_equal(icebergr_count(scan), 6)
  expect_equal(nrow(icebergr_scan_plan(scan)), 2L)
  tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  tbl <- suppressMessages(icebergr_delete(tbl, limit == 19L))
  tbl <- icebergr_update_schema(tbl, rename = c(catalogue = "catalog"))
  expect_equal(tbl$catalogue, rep(c("b", "c"), 2))
  # Where there is no such column, the part of the handle is still there for scripts.
  expect_s3_class(tbl$catalog, "icebergr_catalog")
  expect_output(print(tbl), "db.t", fixed = TRUE)
  expect_output(print(scan), "ptr > 0", fixed = TRUE)
})

test_that("what needs rows says how to read them", {
  tbl <- local_fixture_table(rows = 5)
  for (x in list(tbl, icebergr_scan(tbl))) {
    expect_error(x["id"], "icebergr_scan(tbl, select = ", fixed = TRUE)
    expect_error(x[1:3, ], "icebergr_scan(tbl, select = ", fixed = TRUE)
    expect_error(tail(x), "Iceberg keeps rows in no order")
    expect_error(unique(x), "distinct(tbl, a)", fixed = TRUE)
    expect_error(rev(x), "icebergr_scan(tbl, select = ", fixed = TRUE)
    expect_error(x$new <- 1, "cannot be changed by assigning")
    expect_error(x[["new"]] <- 1, "cannot be changed by assigning")
    expect_error(x["new"] <- 1, "cannot be changed by assigning")
    expect_error(names(x) <- letters[1:5], "cannot be changed by assigning")
    expect_s3_class(x, class(x))
  }
})

test_that("what takes anything that becomes a data frame takes a table", {
  tbl <- local_fixture_table(rows = 50)
  all <- as.data.frame(tbl)
  # As every model of R takes its data.
  expect_identical(model.frame(amount ~ id, data = tbl), model.frame(amount ~ id, data = all))
  expect_equal(aggregate(amount ~ event, data = tbl, FUN = max), aggregate(amount ~ event, data = all, FUN = max))
  expect_equal(nrow(merge(tbl, data.frame(id = 1:3))), 3L)
})

test_that("names are completed, and nothing is read for it", {
  tbl <- local_fixture_table(rows = 5)
  complete <- function(x, pattern) utils::.DollarNames(x, pattern)
  expect_equal(as.vector(complete(tbl, "^e")), "event")
  expect_equal(as.vector(complete(icebergr_scan(tbl, select = c("id", day2 = "day")), "")), c("id", "day2"))
  # RStudio evaluates `tbl$name` for each unless it finds one of these.
  expect_true(attr(complete(tbl, ""), "suppressTypeInference"))
  expect_identical(attr(complete(tbl, ""), "types"), integer(5))
})

test_that("a printed table says when it last changed, how much is in it, and what refers to it", {
  tbl <- local_fixture_table(rows = 10)
  said <- function(tbl) paste(capture.output(print(tbl)), collapse = "\n")
  expect_match(said(tbl), "snapshot: [0-9]+ \\(append, 20[0-9]{2}-[0-9]{2}-[0-9]{2} [0-9:]{8} UTC\\)")
  expect_match(said(tbl), "rows:     20 in 2 files", fixed = TRUE)
  expect_no_match(said(tbl), "branches|tags")
  tbl <- icebergr_create_tag(tbl, "v1")
  tbl <- icebergr_create_branch(tbl, "audit")
  expect_match(said(tbl), "branches: audit, main", fixed = TRUE)
  expect_match(said(tbl), "tags:     v1", fixed = TRUE)
  for (i in 1:6) tbl <- icebergr_create_tag(tbl, paste0("w", i))
  expect_match(said(tbl), "tags:     v1, w1, w2, w3, w4 and 2 more", fixed = TRUE)
})

test_that("rows_label() is honest about delete files and about what a writer left out", {
  label <- function(...) rows_label(list(summary = paste0("{", paste(..., sep = ","), "}")))
  expect_equal(label('"total-records":"1"', '"total-data-files":"1"'), "1 in 1 file")
  expect_equal(
    label('"total-records":"2000"', '"total-data-files":"3"', '"total-delete-files":"1"'),
    "at most 2,000 in 3 files and 1 delete file"
  )
  expect_equal(label('"total-records":"7"', '"total-delete-files":"0"'), "7")
  expect_equal(label('"added-records":"7"'), "not recorded")
  expect_equal(rows_label(NULL), "0")
})
