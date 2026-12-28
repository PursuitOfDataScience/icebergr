# Conditions that Iceberg cannot evaluate, and R does: `icebergr_scan(unsupported = "local")`.
#
# Rust calls R for them in the middle of a read, so what happens around that matters as much
# as the answer: errors, warnings, an interrupt, a limit, and who gets to see the rows.

here <- function(code) suppressMessages(code, classes = "icebergr_filter_in_r")

# A table of two files, and the same rows in a data frame.
local_rows <- function(env = parent.frame()) {
  data <- tibble::tibble(
    id = 1:3000,
    x = rep(c(-2.5, 0, 4, NA, 9), 600),
    y = rep(c(1, NA, 3), 1000),
    name = rep(c("ant", "bee", NA, "wasp"), 750),
    day = as.Date("2026-01-01") + rep(0:29, 100),
    place = tibble::tibble(lat = rep(c(1.5, -40, NA), 1000), tag = rep(c("a", "B"), 1500))
  )
  tbl <- seed_table(local_namespace(env = env), "db.t", data[1:2000, ])
  list(tbl = icebergr_append(tbl, data[2001:3000, ]), data = data)
}

test_that("what Iceberg cannot evaluate, R does, on the rows that are read", {
  t <- local_rows()
  data <- t$data
  filters <- rlang::exprs(
    x * 2 > 7, x > y, nchar(name) == 3L, grepl("s", name), toupper(name) == "BEE", x^2 > 1 & y == 1,
    is.na(x) | x > y, !(x > y), abs(x) > 1 & id > 2500, id %% 7 == 0, format(day, "%d") == "05",
    place$lat < y, abs(place$lat) > 2, tolower(place$tag) == "b", sqrt(abs(x)) %in% c(2, 3),
    vapply(name, identical, NA, "bee"), (x > y) %in% TRUE, ifelse(is.na(x), y == 1, x == 4)
  )
  for (filter in filters) {
    want <- data$id[which(rlang::eval_tidy(filter, data))]
    got <- icebergr_collect(here(icebergr_scan(t$tbl, filter = !!filter, unsupported = "local")))
    expect_equal(got$id, want, info = rlang::expr_text(filter))
    expect_named(got, names(data))
  }
})

test_that("whoever reads the scan gets those rows, and the columns that were asked for", {
  t <- local_rows()
  want <- which(t$data$x > t$data$y)
  scan <- here(icebergr_scan(t$tbl, filter = x > y, select = c("name", "id"), unsupported = "local"))
  expect_equal(icebergr_collect(scan), t$data[want, c("name", "id")])
  expect_equal(icebergr_count(scan), length(want))
  expect_equal(as.data.frame(scan), as.data.frame(t$data[want, c("name", "id")]))

  small <- here(icebergr_scan(t$tbl, filter = x > y, select = "id", batch_size = 100, unsupported = "local"))
  batches <- icebergr_scan_batches(small, function(batch) batch$id)
  expect_gt(length(batches), 10)
  expect_equal(unlist(batches), want)
  raw <- icebergr_scan_batches(small, function(batch) batch$length, as = "arrow")
  expect_equal(sum(unlist(raw)), length(want))

  stream <- nanoarrow::as_nanoarrow_array_stream(scan)
  expect_equal(names(stream$get_schema()$children), c("name", "id"))
  expect_equal(nanoarrow::convert_array_stream(stream)$id, want)

  # Into other tables, as an append and as a new one.
  catalog <- t$tbl$catalog
  copy <- icebergr_write(catalog, "db.copy", scan)
  expect_equal(icebergr_collect(copy)$id, want)
  copy <- icebergr_append(copy, scan)
  expect_equal(icebergr_count(copy), 2 * length(want))
  copy <- here(icebergr_overwrite(copy, scan))
  expect_equal(icebergr_count(copy), length(want))
})

test_that("a limit counts the rows that R leaves", {
  t <- local_rows()
  want <- which(t$data$x > t$data$y)
  first <- function(n, ...) {
    icebergr_collect(here(icebergr_scan(t$tbl, filter = x > y, limit = n, unsupported = "local", ...)))$id
  }
  expect_equal(first(7), want[1:7])
  expect_equal(first(7, batch_size = 2), want[1:7])
  expect_equal(first(1), want[[1]])
  expect_equal(first(0), integer())
  expect_equal(first(1e6), want)
  scan <- here(icebergr_scan(t$tbl, filter = x > y, limit = 5, unsupported = "local"))
  expect_equal(icebergr_count(scan), 5)
  expect_equal(icebergr_collect(head(scan, 3))$id, want[1:3])
  # Nobody knows how many rows R leaves of a file, so any of them may be needed.
  expect_equal(nrow(icebergr_scan_plan(scan)), 2L)
})

test_that("what can be pushed down is, and it is said what was not", {
  t <- local_rows()
  said <- expect_message(
    scan <- icebergr_scan(t$tbl, filter = id > 2500 & x > y & name == "ant", unsupported = "local"),
    class = "icebergr_filter_in_r"
  )
  expect_match(conditionMessage(said), "A part of the filter is evaluated in R")
  expect_match(conditionMessage(said), "`x > y`", fixed = TRUE)
  expect_no_match(conditionMessage(said), "id > 2500")
  # A file is skipped.
  plan <- icebergr_scan_plan(scan)
  expect_equal(nrow(plan), 1L)
  expect_equal(
    attr(plan, "filter"),
    tibble::tibble(condition = c("id > 2500 & name == \"ant\"", "x > y"), evaluated_by = c("Iceberg", "R"))
  )
  expect_output(print(scan), "filter:   id > 2500 & name == \"ant\" (pushed down)", fixed = TRUE)
  expect_output(print(scan), "x > y (evaluated in R)", fixed = TRUE)
  expect_equal(icebergr_collect(scan)$id, with(t$data, id[which(id > 2500 & x > y & name == "ant")]))

  said <- expect_message(
    icebergr_scan(t$tbl, filter = x > y | id > 2500, unsupported = "local"),
    "Iceberg skips no file for it",
    class = "icebergr_filter_in_r"
  )
  # Nothing is said when there is nothing to say, and then the plan is Iceberg's alone.
  expect_no_message(scan <- icebergr_scan(t$tbl, filter = id > 2500, unsupported = "local"))
  expect_equal(attr(icebergr_scan_plan(scan), "filter")$evaluated_by, "Iceberg")
  expect_equal(nrow(attr(icebergr_scan_plan(icebergr_scan(t$tbl)), "filter")), 0L)
})

test_that("it is an error unless it is asked for", {
  t <- local_rows()
  err <- expect_error(icebergr_scan(t$tbl, filter = x > y), class = "icebergr_unsupported_filter")
  expect_match(conditionMessage(err), "unsupported = \"local\"", fixed = TRUE)
  expect_error(icebergr_scan(t$tbl, unsupported = "maybe"), "must be \"error\" or \"local\"")
  withr::local_options(icebergr.unsupported = "local")
  scan <- here(icebergr_scan(t$tbl, filter = x > y))
  expect_equal(icebergr_count(scan), sum(t$data$x > t$data$y, na.rm = TRUE))
  withr::local_options(icebergr.unsupported = "maybe")
  expect_error(icebergr_scan(t$tbl), "must be \"error\" or \"local\"")
  # A change is never left to a condition that Iceberg cannot check for others.
  withr::local_options(icebergr.unsupported = "local")
  err <- expect_error(icebergr_delete(t$tbl, where = x > y), class = "icebergr_unsupported_filter")
  expect_match(conditionMessage(err), "name them by their keys", fixed = TRUE)
})

test_that("a mistake is an error in either way", {
  t <- local_rows()
  mistakes <- rlang::exprs(
    .data$nope > 1, place$nope > 1, abs(place$nope) > 1, x == c(1, 2), x, name, nope == 1, nope,
    id %in% data.frame(a = 1), isTRUE(x), startsWith(name, c("a", "b")), 1 > 2
  )
  for (filter in mistakes) {
    expect_error(
      icebergr_scan(t$tbl, filter = !!filter, unsupported = "local"),
      class = "icebergr_unsupported_filter", info = rlang::expr_text(filter)
    )
  }
  err <- expect_error(icebergr_scan(t$tbl, filter = abs(place$nope) > 1, unsupported = "local"))
  expect_match(conditionMessage(err), "`place$nope` names no field of `place`", fixed = TRUE)
  expect_match(conditionMessage(err), "Its fields are: lat, tag", fixed = TRUE)
  # What no evaluation can help with needs no advice about one.
  expect_no_match(conditionMessage(err), "Supported|unsupported =")
  expect_error(icebergr_scan(t$tbl, filter = x == NA, unsupported = "local"), "is.na")
  expect_error(icebergr_scan(t$tbl, filter = x > y & x == NaN, unsupported = "local"), "is.nan")
})

test_that("a condition that depends on other rows is refused", {
  t <- local_rows()
  refused <- function(filter, words) {
    err <- expect_error(
      icebergr_collect(here(icebergr_scan(t$tbl, filter = !!filter, unsupported = "local"))),
      class = "icebergr_unsupported_filter", info = rlang::expr_text(filter)
    )
    expect_match(conditionMessage(err), words, fixed = TRUE, info = rlang::expr_text(filter))
  }
  # By its name, which is said before anything is read.
  for (filter in rlang::exprs(x > mean(x), x == max(x, na.rm = TRUE), !duplicated(name), stats::median(x) > y)) {
    refused(filter, "needs all of them")
  }
  refused(quote(dplyr::row_number() < 10 & x > y), "`row_number()` needs all of them")
  # By what it answers for a row alone, or for fewer rows.
  total <- function(x) sum(x, na.rm = TRUE)
  any_of_them <- function(x) any(x > 1, na.rm = TRUE)
  refused(quote(x * 100 > total(x)), "a row gets another answer without the others")
  refused(quote(any_of_them(x)), "its answer has length 1")
  # The largest of two values, and one of values of the caller's, are no matter of other rows.
  limits <- c(3, 1)
  scan <- here(icebergr_scan(t$tbl, filter = pmax(x, y) > max(limits), unsupported = "local"))
  expect_equal(icebergr_collect(scan)$id, which(pmax(t$data$x, t$data$y) > 3))
})

test_that("an error in a condition says which one, and what R said", {
  t <- local_rows()
  read <- function(filter) icebergr_collect(here(icebergr_scan(t$tbl, filter = !!filter, unsupported = "local")))
  err <- expect_error(read(quote(nowhere(x) > 1)), class = "icebergr_error")
  expect_match(conditionMessage(err), "Could not evaluate `nowhere(x) > 1` in R", fixed = TRUE)
  expect_match(conditionMessage(err$parent), "nowhere")
  expect_no_match(conditionMessage(err), "A bare name is read as a column", fixed = TRUE)
  err <- expect_error(read(quote(x * 2 > nowhere)), class = "icebergr_error")
  expect_match(conditionMessage(err), "A bare name is read as a column", fixed = TRUE)
  err <- expect_error(read(quote(abs(x))), class = "icebergr_error")
  expect_match(conditionMessage(err), "has to be TRUE or FALSE for each row, and is of class numeric", fixed = TRUE)
  # Its own error, with its class, is there for a handler that asks for it.
  own <- function(x) rlang::abort("not today", class = "not_today")
  err <- expect_error(read(quote(own(x))), class = "icebergr_error")
  expect_s3_class(err$parent, "not_today")
  # One that comes only with a later batch, and in the other ways to read.
  late <- function(id) if (any(id > 2500)) stop("late") else id > 0
  scan <- here(icebergr_scan(t$tbl, filter = late(id), batch_size = 500, unsupported = "local"))
  expect_error(icebergr_collect(scan), "late", class = "icebergr_error")
  expect_error(icebergr_count(scan), class = "icebergr_error")
  expect_error(icebergr_scan_batches(scan, nrow), class = "icebergr_error")
  expect_error(nanoarrow::as_nanoarrow_array_stream(scan), class = "icebergr_error")
  # What was written of such a scan is not committed.
  copy <- icebergr_create_table(t$tbl$catalog, "db.copy", t$data)
  expect_error(icebergr_append(copy, scan), "late", class = "icebergr_error")
  expect_equal(icebergr_count(icebergr_reload(copy)), 0)
  # And the next read is as good as any.
  expect_equal(nrow(read(quote(id * 1 > 0))), 3000L)
})

test_that("a warning is given once, for whoever listens", {
  t <- local_rows()
  scan <- here(icebergr_scan(t$tbl, filter = sqrt(x) > 1, batch_size = 100, unsupported = "local"))
  said <- tryCatch(sqrt(-1), warning = conditionMessage)
  reads <- list(
    icebergr_collect, icebergr_count, nanoarrow::as_nanoarrow_array_stream,
    function(scan) icebergr_scan_batches(scan, nrow),
    function(scan) icebergr_write(t$tbl$catalog, "db.copy", scan)
  )
  for (read in reads) {
    given <- character()
    got <- withCallingHandlers(read(scan), warning = function(w) {
      given <<- c(given, conditionMessage(w))
      rlang::cnd_muffle(w)
    })
    expect_equal(given, said)
  }
  expect_equal(suppressWarnings(icebergr_collect(scan))$id, which(suppressWarnings(sqrt(t$data$x)) > 1))
})

test_that("an interrupt in the middle of a condition stops the read", {
  t <- local_rows()
  asked <- 0
  stopped <- function(x) {
    asked <<- asked + 1
    rlang::interrupt()
  }
  scan <- here(icebergr_scan(t$tbl, filter = stopped(x), unsupported = "local"))
  for (read in list(icebergr_collect, icebergr_count, nanoarrow::as_nanoarrow_array_stream)) {
    expect_equal(tryCatch(read(scan), interrupt = function(i) "stopped"), "stopped")
  }
  expect_equal(asked, 3)
  expect_equal(icebergr_count(t$tbl), 3000)
})

test_that("a condition may read a table itself, and be read again", {
  t <- local_rows()
  few <- icebergr_write(t$tbl$catalog, "db.few", data.frame(n = c(3L, 4L)))
  scan <- here(icebergr_scan(
    t$tbl,
    filter = nchar(name) %in% icebergr_collect(few)$n & x + icebergr_count(few) > 5, unsupported = "local"
  ))
  want <- with(t$data, id[which(!is.na(name) & x > 3)])
  expect_equal(icebergr_collect(scan)$id, want)
  expect_equal(icebergr_collect(scan)$id, want)
  # From a file, a condition comes back with the values that it needs.
  least <- 3
  scan <- here(icebergr_scan(t$tbl, filter = x + 0 > least, select = "id", unsupported = "local"))
  file <- withr::local_tempfile()
  scan <- unclass(scan)
  saveRDS(scan$conditions, file)
  scan$conditions <- readRDS(file)
  expect_equal(icebergr_collect(new_scan(scan))$id, which(t$data$x > 3))
})

test_that("a condition sees the columns as they are collected", {
  catalog <- local_namespace()
  data <- tibble::tibble(
    id = 1:4, price = c("1.25", "-2.50", NA, "10.00"), key = c("a", "b", NA, "d"),
    at = as.POSIXct("2026-01-02 03:04:05", tz = "UTC") + c(0, 0.5, NA, 3600),
    ref = c("f79c3e09-677c-4bbd-a479-3f349cb785e7", NA, rep("00000000-0000-0000-0000-000000000001", 2)),
    tags = list(c("p", "q"), character(), NULL, "p")
  )
  tbl <- icebergr_write(catalog, "db.t", data, types = c(price = "decimal(9, 2)", ref = "uuid"))
  ids <- function(filter) {
    icebergr_collect(here(icebergr_scan(tbl, filter = !!filter, select = "id", unsupported = "local")))$id
  }
  expect_equal(ids(quote(price * 2 > 2)), c(1L, 4L))
  expect_equal(ids(quote(startsWith(substr(ref, 1, 1), "f"))), 1L)
  expect_equal(ids(quote(format(at, "%H") == "04")), 4L)
  expect_equal(ids(quote(lengths(tags) == 2)), 1L)
  expect_equal(ids(quote(vapply(tags, function(x) "p" %in% x, NA))), c(1L, 4L))
  # An exact answer about a decimal is for Iceberg to give, whatever R makes of the column.
  withr::local_options(icebergr.decimal = "character")
  expect_equal(ids(quote(price * 2 > 2)), c(1L, 4L))
})

test_that("names are matched as they are in the rest of the scan", {
  catalog <- local_namespace()
  data <- tibble::tibble(ID = 1:4, X = c(-1, 2, -3, 4), Place = tibble::tibble(Lat = c(1, -2, 3, -4)))
  tbl <- icebergr_write(catalog, "db.t", data)
  ids <- function(...) icebergr_collect(here(icebergr_scan(tbl, ..., unsupported = "local")))$ID
  expect_equal(ids(filter = abs(x) > 2, case_sensitive = FALSE), 3:4)
  expect_equal(ids(filter = abs(place$lat) > 2 & id < 4, case_sensitive = FALSE), 3L)
  expect_equal(ids(filter = abs(place[["LAT"]]) > abs(.data$x) - 1, case_sensitive = FALSE), 1:4)
  expect_error(ids(filter = abs(place$lat) > 2), "place")
  # A variable of the same name, and one that has fields.
  X <- 3
  Place <- list(Lat = 2)
  expect_equal(ids(filter = abs(X) >= .env$X), 3:4)
  expect_equal(ids(filter = abs(.data$Place$Lat) > .env$Place$Lat), 3:4)
})

test_that("dplyr's filter() does as the scan was made, one filter after another", {
  skip_if_not_installed("dplyr")
  t <- local_rows()
  d <- t$data
  scan <- icebergr_scan(t$tbl, unsupported = "local")
  got <- here(dplyr::filter(scan, x > y, id > 100))
  expect_equal(icebergr_collect(got)$id, dplyr::filter(d, x > y, id > 100)$id)
  again <- here(dplyr::filter(got, nchar(name) == 3L, day > as.Date("2026-01-10")))
  expect_equal(
    icebergr_collect(again)$id,
    dplyr::filter(d, x > y, id > 100, nchar(name) == 3L, day > as.Date("2026-01-10"))$id
  )
  expect_equal(attr(icebergr_scan_plan(again), "filter")$evaluated_by, c("Iceberg", "R", "R"))
  expect_equal(dplyr::collect(dplyr::select(again, name))$name, icebergr_collect(again)$name)
  expect_equal(dplyr::count(again)$n, nrow(icebergr_collect(again)))
  expect_error(dplyr::filter(t$tbl, x > y), class = "icebergr_unsupported_filter")
})
