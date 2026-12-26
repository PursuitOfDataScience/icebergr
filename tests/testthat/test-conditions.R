# An error from Rust must reach R as an ordinary R condition, whose class says what
# happened, and nothing else. See R/errors.R.

test_that("a failure in Rust is an error of the function that was called, with a class", {
  catalog <- local_namespace()

  err <- expect_error(
    icebergr::icebergr_table(catalog, "db.absent"),
    "Could not open table db.absent: No such table: db.absent",
    class = "icebergr_not_found", fixed = TRUE
  )
  expect_s3_class(err, "icebergr_error")
  expect_equal(err$call[[1L]], quote(icebergr::icebergr_table))
  expect_error(icebergr_create_namespace(catalog, "db"), class = "icebergr_already_exists")
  expect_error(icebergr_list_tables(catalog, "nope"), class = "icebergr_not_found")

  icebergr_create_table(catalog, "db.t", data.frame(a = 1L))
  expect_error(
    icebergr_create_table(catalog, "db.t", data.frame(a = 1L)),
    class = "icebergr_already_exists"
  )
})

test_that("an error while batches are read is the same condition as any other", {
  tbl <- seed_table(local_namespace(), "db.t", data.frame(a = 1:3))
  file <- sub("^file://", "", icebergr_files(tbl)$file_path)
  # The first batch is read while the scan starts, and this fails there.
  bytes <- readBin(file, "raw", file.size(file))
  writeBin(utils::head(bytes, -20L), file)
  err <- expect_error(icebergr_collect(tbl), "Scan failed", class = "icebergr_error")
  expect_equal(err$call[[1L]], quote(icebergr_collect))

  # This one, which nanoarrow raises, in a later batch.
  raise <- function(message) {
    icebergr:::read_batches(stop("array_stream->get_next(): [22] Compute error: ", message))
  }
  kept <- list(message = "scan failed: no such file", kind = "timed_out", files = character())
  testthat::local_mocked_bindings(rs_last_read_error = function() kept, .package = "icebergr")
  expect_error(raise("scan failed: no such file"), "^Scan failed: no such file", class = "icebergr_timeout")
  # nanoarrow's own, while the one that was kept is of another stream.
  err <- expect_error(raise("out of memory"), "out of memory")
  expect_false(inherits(err, "icebergr_error"))
})

test_that("a message's first line is the error, and the others are its details", {
  raised <- function(...) {
    e <- utils::modifyList(list(message = "", kind = "other", files = character()), list(...))
    tryCatch(icebergr:::raise(e), error = identity)
  }
  err <- raised(message = "could not do it: \"x\" {y}\n\nThis is why.\n  R CMD INSTALL .")
  expect_equal(conditionMessage(err), "Could not do it: \"x\" {y}\ni This is why.\n  R CMD INSTALL .")
  # Names and code keep their first letter.
  for (text in c("db.t is gone", "year() needs a date", "s3 is not here")) {
    expect_equal(conditionMessage(raised(message = text)), text)
  }

  answer <- list(status = 502L, said = FALSE, headers = "{}", body = "<html>")
  err <- raised(message = "the server answered 502 Bad Gateway", kind = "unknown", answer = answer, files = "f")
  expect_s3_class(err, c("icebergr_commit_unknown", "icebergr_http_error", "icebergr_error"), exact = FALSE)
  expect_equal(err[c("status", "response", "files")], list(status = 502L, response = "<html>", files = "f"))
  expect_match(conditionMessage(err), "rlang::last_error()$response", fixed = TRUE)
  expect_no_match(conditionMessage(raised(message = "no", answer = utils::modifyList(answer, list(said = TRUE)))), "last_error")
})

test_that("an interrupt is an interrupt, not an error", {
  stopped <- function(message) {
    e <- list(message = message, kind = "interrupted", files = character())
    tryCatch(icebergr:::raise(e), error = function(e) "error", interrupt = function(e) "interrupt")
  }
  expect_silent(got <- stopped("interrupted"))
  expect_equal(got, "interrupt")
  expect_message(got <- stopped("interrupted once the change was committed"), "^Interrupted once")
  expect_equal(got, "interrupt")
})

test_that("an ordinary error prints nothing from Rust on stderr", {
  # Needs a subprocess: what Rust prints goes to the process's own file descriptor
  # 2, not through any R connection, so it cannot be captured in-process.
  skip_on_cran()
  skip_on_os("windows")

  script <- tempfile(fileext = ".R")
  writeLines(
    c(
      sprintf(".libPaths(%s)", deparse(.libPaths())),
      "library(icebergr)",
      "warehouse <- tempfile('warehouse'); dir.create(warehouse)",
      "catalog <- icebergr_catalog('memory', warehouse = warehouse)",
      "icebergr_create_namespace(catalog, 'db')",
      "try(icebergr_table(catalog, 'db.absent'), silent = TRUE)",
      "invisible(NULL)"
    ),
    script
  )
  withr::defer(unlink(script))

  output <- suppressWarnings(system2(
    file.path(R.home("bin"), "Rscript"),
    c("--vanilla", shQuote(script)),
    stdout = TRUE, stderr = TRUE
  ))
  output <- paste(output, collapse = "\n")

  expect_false(grepl("panicked at", output, fixed = TRUE))
})

test_that("a forked child errors instead of hanging forever", {
  # parallel::mclapply() forks. The runtime's worker threads do not come across
  # a fork, so once the parent had used icebergr, a child's first call waited
  # on threads that did not exist: no error, no interrupt, no timeout.
  skip_on_cran()
  skip_on_os("windows")

  tbl <- local_fixture_table(rows = 5L)
  expect_equal(nrow(icebergr_collect(tbl)), 10L) # the runtime is running here

  job <- parallel::mcparallel(
    tryCatch(icebergr_collect(icebergr_reload(tbl)), error = conditionMessage)
  )
  result <- parallel::mccollect(job, wait = FALSE, timeout = 60)
  if (is.null(result)) {
    tools::pskill(job$pid)
    parallel::mccollect(job, wait = FALSE, timeout = 5)
  }
  expect_false(is.null(result), info = "the forked child did not answer in 60s")
  expect_match(result[[1L]], "forked")
  expect_match(result[[1L]], "makeCluster")

  # The parent is untouched by what happened in the child.
  expect_equal(nrow(icebergr_collect(icebergr_reload(tbl))), 10L)
})
