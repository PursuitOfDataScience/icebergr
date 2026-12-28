# The line that says how far a long call has got.

# What `code` writes about its progress, if every change of it is shown.
progress_of <- function(code, wanted = TRUE) {
  withr::local_options(icebergr.progress = wanted)
  local_mocked_bindings(progress_after = 0, progress_every = 0)
  paste(utils::capture.output(force(code), type = "message"), collapse = "\n")
}

test_that("a long call says how much it has read and written, and wipes that out again", {
  tbl <- local_fixture_table(rows = 50)
  said <- progress_of(got <- icebergr_collect(tbl))
  expect_match(said, "^\ricebergr: read [01] of 2 files")
  # As many blanks as there were characters.
  parts <- strsplit(said, "\r", fixed = TRUE)[[1L]]
  expect_match(parts[[length(parts)]], "^ +$")
  expect_equal(nchar(parts[[length(parts)]]), nchar(parts[[length(parts) - 1L]]))
  expect_equal(nrow(got), 100L)

  expect_match(progress_of(icebergr_count(icebergr_scan(tbl, filter = id > 3))), "read [01] of 2 files")
  catalog <- local_directory_catalog()
  said <- progress_of(copy <- icebergr_write(catalog, "db.copy", icebergr_scan(tbl, filter = id < 1000)))
  # One of the two files has such rows, and it is told how many of them were planned.
  expect_match(said, "read [01] of 1 file")
  expect_match(said, "wrote 50 rows")
  said <- progress_of(copy <- icebergr_append(copy, icebergr_collect(tbl)))
  expect_match(said, "\ricebergr: wrote 100 rows", fixed = TRUE)
  said <- progress_of(copy <- icebergr_delete(copy, id == 7))
  expect_match(said, "read [0-9] of 2 files")
  # A message is not written over it.
  expect_match(said, "\r *\rDeleted 2 rows")
})

test_that("a scan that nobody reads any more is not counted", {
  tbl <- local_fixture_table(rows = 50)
  stream <- nanoarrow::as_nanoarrow_array_stream(tbl)
  expect_match(progress_of(icebergr_collect(tbl)), "of 4 files")
  stream$release()
  expect_match(progress_of(icebergr_collect(tbl)), "of 2 files")
})

test_that("nobody is told who cannot use it", {
  tbl <- local_fixture_table(rows = 50)
  expect_equal(progress_of(icebergr_collect(tbl), wanted = FALSE), "")
  # Not interactive, nor a console.
  expect_equal(progress_of(icebergr_collect(tbl), wanted = NULL), "")
  # `fun` may print.
  expect_equal(progress_of(icebergr_scan_batches(tbl, nrow)), "")
  local_mocked_bindings(progress_after = 60)
  withr::local_options(icebergr.progress = TRUE)
  expect_equal(utils::capture.output(icebergr_collect(tbl), type = "message"), character())

  # Only in an interactive session, on a console that can go back in a line.
  withr::local_options(icebergr.progress = NULL)
  skip_if_not_installed("cli")
  local_mocked_bindings(is_dynamic_tty = function(...) TRUE, .package = "cli")
  expect_false(shows_progress())
  rlang::local_interactive(TRUE)
  expect_true(shows_progress())
  withr::with_options(list(icebergr.progress = FALSE), expect_false(shows_progress()))
  withr::with_options(list(rstudio.notebook.executing = TRUE), expect_false(shows_progress()))
  local_mocked_bindings(is_dynamic_tty = function(...) FALSE, .package = "cli")
  expect_false(shows_progress())
})
