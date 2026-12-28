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

test_that("every error has the common class, and knows its table and snapshot", {
  catalog <- local_namespace()
  first <- icebergr_create_table(catalog, "db.t", data.frame(a = integer()))
  tbl <- icebergr_append(first, data.frame(a = 1:3))
  id <- summary(tbl)$snapshot_id
  fails <- function(code, class = "icebergr_error") expect_error(code, class = class)
  about <- function(e) list(e$table, e$snapshot)

  # A mistake in an argument, found in R.
  expect_equal(about(fails(icebergr_scan(tbl, limit = -1))), list("db.t", id))
  expect_equal(about(fails(icebergr_scan(tbl, select = "b"))), list("db.t", id))
  expect_equal(about(fails(icebergr_scan(first, select = "b"))), list("db.t", NULL))
  expect_equal(about(fails(icebergr_files(tbl, snapshot_id = "12"))), list("db.t", "12"))
  expect_equal(about(fails(icebergr_append(tbl, data.frame(a = "x")))), list("db.t", id))
  expect_equal(about(fails(icebergr_catalog("rest"))), list(NULL, NULL))
  # What is not there, by the name that was given.
  gone <- fails(icebergr_table(catalog, c("db", "gone")), "icebergr_not_found")
  expect_equal(about(gone), list("db.gone", NULL))
  expect_equal(fails(icebergr_rename_table(catalog, "db.gone", "db.x"), "icebergr_not_found")$table, "db.gone")
  expect_null(gone$files)

  # In the middle of a read, of a scan and of a table, through the generics of others as well.
  file.remove(sub("^file://", "", icebergr_files(tbl)$file_path))
  for (e in list(
    fails(icebergr_collect(tbl)), fails(icebergr_collect(icebergr_scan(tbl, filter = a > 1L))),
    fails(as.data.frame(tbl)), fails(tbl$a), fails(icebergr_scan_batches(tbl, nrow))
  )) {
    expect_equal(about(e), list("db.t", id))
    expect_match(conditionMessage(e), "icebergr_reload() has the table as it is now", fixed = TRUE)
  }
})

test_that("the call of an error is the one that the user made", {
  catalog <- local_namespace()
  tbl <- icebergr_write(catalog, "db.t", data.frame(a = 1:3))
  called <- function(code) conditionCall(expect_error(code, class = "icebergr_error"))

  # Which of two that the user wrote.
  expect_equal(called(icebergr_append(icebergr_table(catalog, "db.gone"), tbl))[[1L]], quote(icebergr_table))
  # Not what they call themselves.
  file.remove(sub("^file://", "", icebergr_files(tbl)$file_path))
  expect_equal(called(as.data.frame(tbl)), quote(as.data.frame(tbl)))
  expect_equal(called(tbl$a), quote(tbl$a))
  expect_equal(called(icebergr_write(catalog, "db.t", tbl))[[1L]], quote(icebergr_write))
  # From a function of the user's, and by one that gives it another name or none.
  mine <- function(x) icebergr_collect(x)
  environment(mine) <- globalenv()
  expect_equal(called(mine(tbl)), quote(icebergr_collect(x)))
  expect_equal(called(lapply(list(tbl), icebergr_collect))[[1L]], quote(icebergr_collect))
  expect_null(called(lapply("db.gone", icebergr_table, catalog = catalog)))
  expect_null(called(do.call(icebergr_table, list(catalog, "db.gone"))))
  # Where the frame that made the call has ended.
  ended <- (function() environment())()
  expect_equal(called(rlang::eval_bare(quote(icebergr_collect(tbl)), ended))[[1L]], quote(icebergr_collect))
})

test_that("what may not be done and what cannot be done have classes", {
  raised <- function(kind) tryCatch(icebergr:::raise(list(message = "no", kind = kind)), error = identity)
  expect_s3_class(raised("not_allowed"), c("icebergr_permission", "icebergr_error"), exact = FALSE)
  expect_s3_class(raised("unsupported"), c("icebergr_unsupported", "icebergr_error"), exact = FALSE)

  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  tbl <- icebergr_write(catalog, "db.t", data.frame(a = 1:3))
  expect_error(icebergr_rename_table(catalog, "db.t", "db.u"), class = "icebergr_unsupported")

  skip_on_os("windows")
  file <- sub("^file://", "", icebergr_files(tbl)$file_path)
  Sys.chmod(file, "000")
  # An administrator may read it all the same.
  skip_if(file.access(file, 4) == 0)
  expect_error(icebergr_collect(tbl), class = "icebergr_permission")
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
