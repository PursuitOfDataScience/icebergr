# Inspection: files, manifests, references, the metadata log, counts, summary,
# metadata columns and the richer scan plan.

test_that("icebergr_files lists each live file with its column statistics", {
  tbl <- local_fixture_table(rows = 10)
  files <- icebergr_files(tbl)
  expect_equal(nrow(files), 2L)
  expect_equal(files$content, c("data", "data"))
  expect_equal(sum(files$record_count), 20)
  expect_true(all(files$file_format == "parquet"))
  expect_true(all(is.na(files$partition)))
  stats <- files$column_stats[[which.min(files$sequence_number)]]
  expect_setequal(stats$column, c("id", "event", "amount", "day", "recorded_at"))
  # The first append's ids are 1:10, which is why `id > 1000` can skip its file.
  expect_equal(stats$upper_bound[stats$column == "id"], "10")
  expect_equal(stats$null_count[stats$column == "id"], 0)
})

test_that("files and manifests can be listed as of an earlier snapshot", {
  tbl <- local_fixture_table(rows = 10)
  first <- icebergr_snapshots(tbl)$snapshot_id[[1]]
  expect_equal(nrow(icebergr_files(tbl, snapshot_id = first)), 1L)
  expect_equal(nrow(icebergr_manifests(tbl, snapshot_id = first)), 1L)
  manifests <- icebergr_manifests(tbl)
  expect_equal(sum(manifests$added_files_count + manifests$existing_files_count), 2)
  expect_true(all(manifests$content == "data"))
})

test_that("a table with no snapshot has no files", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = integer()))
  expect_equal(nrow(icebergr_files(tbl)), 0L)
  expect_equal(nrow(icebergr_manifests(tbl)), 0L)
  expect_equal(nrow(icebergr_refs(tbl)), 0L)
  expect_equal(icebergr_count(tbl), 0)
})

test_that("references list main, and a scan reads one by name", {
  tbl <- local_fixture_table(rows = 10)
  refs <- icebergr_refs(tbl)
  expect_equal(refs$name, "main")
  expect_equal(refs$type, "branch")
  expect_equal(refs$snapshot_id, icebergr:::rs_table_current_snapshot(tbl$ptr))
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, ref = "main"))), 20L)
  expect_error(icebergr_scan(tbl, ref = "audit"), "no branch or tag named \"audit\"")
  expect_error(icebergr_scan(tbl, ref = "main", snapshot_id = refs$snapshot_id), "cannot both")
  # as_of along the branch's ancestry
  first <- icebergr_snapshots(tbl)$timestamp[[1]]
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, ref = "main", as_of = first))), 10L)
})

test_that("the metadata log ends with the file the handle reads", {
  tbl <- local_fixture_table(rows = 5)
  log <- icebergr_metadata_log(tbl)
  expect_gte(nrow(log), 3L)
  expect_equal(log$metadata_file[[nrow(log)]], tbl$metadata_location)
  expect_s3_class(log$timestamp, "POSIXct")
})

test_that("counts come from metadata when exact, and from a scan otherwise", {
  tbl <- local_fixture_table(rows = 10)
  local_mocked_bindings(scan_stream = function(...) stop("scanned"))
  expect_equal(icebergr_count(tbl), 20)
  expect_error(icebergr_count(icebergr_scan(tbl, filter = id > 1000)), "scanned")
})

test_that("a filtered count is exact", {
  tbl <- local_fixture_table(rows = 10)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = id > 1000)), 10)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = id > 1000, limit = 3)), 3)
})

test_that("summary reports the table from metadata alone", {
  tbl <- local_fixture_table(rows = 10)
  s <- summary(tbl)
  expect_s3_class(s, "icebergr_table_summary")
  expect_equal(s$total_records, 20)
  expect_equal(s$data_files, 2)
  expect_equal(s$snapshots, 2L)
  expect_output(print(s), "records:        20")
  expect_output(print(s), "<unpartitioned>")
})

test_that("metadata columns say where each row came from", {
  tbl <- local_fixture_table(rows = 10)
  expect_no_warning(got <- icebergr_collect(icebergr_scan(tbl, select = c("id", "_file", "_pos"))))
  files <- icebergr_files(tbl)$file_path
  expect_true(all(got$`_file` %in% files))
  expect_setequal(as.numeric(got$`_pos`), rep(0:9, 2))
  expect_type(got$`_file`, "character")
  # An empty result still has the columns, with the right types.
  none <- icebergr_collect(icebergr_scan(tbl, filter = id < 0, select = c("id", "_file", "_spec_id")))
  expect_equal(nrow(none), 0L)
  expect_named(none, c("id", "_file", "_spec_id"))
  expect_type(none$`_file`, "character")
})

test_that("the scan plan carries formats, partitions and delete files", {
  tbl <- local_fixture_table(rows = 10)
  plan <- icebergr_scan_plan(icebergr_scan(tbl))
  expect_named(plan, c(
    "data_file_path", "record_count", "file_size_in_bytes", "start", "length",
    "file_format", "spec_id", "partition", "delete_file_count", "delete_files"
  ))
  expect_equal(plan$delete_file_count, c(0L, 0L))
  expect_equal(nrow(plan$delete_files[[1]]), 0L)
  expect_true(all(plan$file_format == "parquet"))
})

test_that("handles print their sort order and summary", {
  tbl <- local_fixture_table(rows = 5)
  expect_output(print(tbl), "db.events")
  expect_output(print(icebergr_scan(tbl, ref = "main")), "ref:      main")
})

test_that("a bound of text is the text, and not a quotation of it", {
  catalog <- local_directory_catalog()
  s <- c("a \"b\"", "c\\d", "\u65e5\u672c")
  tbl <- icebergr_write(catalog, "db.t", tibble::tibble(s = s, l = list("x", "y", "z")))
  stats <- icebergr_files(tbl)$column_stats[[1L]]
  expect_equal(stats$column, c("s", "l.element"))
  expect_equal(stats$lower_bound, c("a \"b\"", "x"))
  expect_equal(stats$upper_bound, c("\u65e5\u672c", "z"))
  # What is in a list has bounds, and no counts that would be of its rows.
  expect_equal(stats$value_count, c(3, NA))
  expect_equal(stats$null_count, c(0, NA))
})

test_that("a summary says when anything about the table last changed", {
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data.frame(id = 1L))
  first <- summary(tbl)$last_updated
  expect_s3_class(first, "POSIXct")
  expect_equal(first, icebergr_snapshots(tbl)$timestamp, tolerance = 1e-9)
  Sys.sleep(0.05)
  tbl <- icebergr_update_properties(tbl, set = c(owner = "me"))
  expect_gt(as.numeric(summary(tbl)$last_updated), as.numeric(first))
  # Also of one that has never held a row, and whatever R prints as a decimal mark.
  none <- icebergr_write(local_directory_catalog(), "db.t", data.frame(id = integer()))
  expect_output(print(summary(none)), "last commit:    20")
  withr::local_options(OutDec = ",")
  big <- summary(tbl)
  big$total_records <- 1234567
  expect_silent(out <- utils::capture.output(print(big)))
  expect_match(out, "records:        1,234,567", all = FALSE, fixed = TRUE)
})
