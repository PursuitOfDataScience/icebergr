# Types R could not hold, or held wrongly, before: uuid, fixed, binary, exact
# decimals, POSIXlt, hms and difftime.

test_that("a uuid column is written from character and reads back as it", {
  catalog <- local_directory_catalog()
  ids <- c("f79c3e09-677c-4bbd-a479-3f349cb785e7", NA, "00000000-0000-0000-0000-000000000001")
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = ids, n = 1:3), types = c(id = "uuid"))
  expect_equal(icebergr_schema(tbl)$type[[1]], "uuid")
  got <- icebergr_collect(tbl)
  expect_type(got$id, "character")
  expect_equal(got$id[order(got$n)], ids)
  # Upper case and no hyphens are uuids too, and come back canonical.
  tbl <- icebergr_append(tbl, data.frame(id = "F79C3E09677C4BBDA4793F349CB785E7", n = 4L))
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = n == 4L))$id, ids[[1]])
})

test_that("a malformed uuid refuses the append and names its row", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = NA_character_), types = c(id = "uuid"))
  before <- parquet_files(catalog)
  expect_error(icebergr_append(tbl, data.frame(id = c("f79c3e09-677c-4bbd-a479-3f349cb785e7", "x"))), "row 2")
  expect_equal(parquet_files(catalog), before)
})

test_that("uuid filters work, equality and membership alike", {
  catalog <- local_directory_catalog()
  ids <- c("f79c3e09-677c-4bbd-a479-3f349cb785e7", "00000000-0000-0000-0000-000000000001", NA)
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = ids, n = 1:3), types = c(id = "uuid"))
  n <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ..., select = "n"))$n)
  expect_equal(n(filter = id == !!ids[[2]]), 2L)
  expect_equal(n(filter = id %in% !!ids[1:2]), 1:2)
  expect_equal(n(filter = !(id %in% !!ids[[1]])), 2:3)
})

test_that("fixed and binary columns read as blob and filter on raw values", {
  skip_if_not_installed("blob")
  catalog <- local_directory_catalog()
  h <- blob::as_blob(list(as.raw(1:16), as.raw(16:1)))
  b <- blob::as_blob(list(as.raw(1:3), raw(0)))
  tbl <- icebergr_write(catalog, "db.t", tibble::tibble(n = 1:2, h = h, b = b), types = c(h = "fixed[16]"))
  expect_equal(icebergr_schema(tbl)$type[2:3], c("fixed[16]", "binary"))
  got <- icebergr_collect(tbl)
  got <- got[order(got$n), ]
  expect_s3_class(got$h, "blob")
  expect_equal(unclass(got$h), unclass(h))
  expect_equal(unclass(got$b), unclass(b))
  n <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ..., select = "n"))$n)
  expect_equal(n(filter = h == !!as.raw(16:1)), 2L)
  expect_equal(n(filter = b == !!raw(0)), 2L)
  expect_equal(n(filter = b %in% !!b), 1:2)
  expect_error(n(filter = h == !!as.raw(1:3)), "exactly 16 bytes")
})

test_that("uuid and fixed stay fixed_size_binary on the raw Arrow stream", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = "f79c3e09-677c-4bbd-a479-3f349cb785e7"), types = c(id = "uuid"))
  schema <- nanoarrow::as_nanoarrow_array_stream(tbl)$get_schema()
  expect_equal(schema$children$id$format, "w:16")
})

test_that("decimals read exactly as character, and say so when they would not", {
  catalog <- local_directory_catalog()
  amounts <- c("12345678901234567890.12", "-0.01", NA)
  tbl <- icebergr_write(catalog, "db.t", data.frame(n = 1:3, amt = amounts), types = c(amt = "decimal(38, 2)"))
  exact <- icebergr_collect(tbl, decimal = "character")
  expect_equal(trimws(exact$amt[order(exact$n)]), amounts)
  withr::local_options(icebergr.decimal = "character")
  expect_type(icebergr_collect(tbl)$amt, "character")
  withr::local_options(icebergr.decimal = NULL)
  # The rounding to double is announced once per column per session.
  the <- icebergr:::the
  the$decimal_noted <- NULL
  expect_message(icebergr_collect(tbl), "amt")
  expect_no_message(icebergr_collect(tbl))
  expect_error(icebergr_collect(tbl, decimal = "float"), "must be")
})

test_that("a narrow decimal reads as double without a message", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(p = "1.25"), types = c(p = "decimal(9, 2)"))
  the <- icebergr:::the
  the$decimal_noted <- NULL
  expect_no_message(got <- icebergr_collect(tbl))
  expect_equal(got$p, 1.25)
})

test_that("a POSIXlt column in a tibble is a timestamp at its own instant", {
  catalog <- local_directory_catalog()
  lt <- as.POSIXlt("2026-01-01 10:00:00", tz = "America/New_York")
  tbl <- icebergr_write(catalog, "db.t", tibble::tibble(ts = lt))
  expect_equal(icebergr_schema(tbl)$type, "timestamptz")
  expect_equal(icebergr_collect(tbl)$ts, as.POSIXct("2026-01-01 15:00:00", tz = "UTC"))
})

test_that("a column of times asks for the package that holds them", {
  skip_if_not_installed("hms")
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data.frame(t = hms::hms(1)))
  local_mocked_bindings(
    infer_nanoarrow_ptype = function(...) stop(packageNotFoundError("hms", .libPaths())), .package = "nanoarrow"
  )
  local_mocked_bindings(check_installed = function(pkg, reason, ...) stop(pkg, " is needed ", reason), .package = "rlang")
  expect_error(icebergr_collect(tbl), "hms is needed to read a column of type `time`")
  expect_error(icebergr_scan_batches(tbl, nrow), "hms is needed to read a column of type `time`")
})

test_that("hms columns round trip as Iceberg time, and difftime is refused", {
  skip_if_not_installed("hms")
  catalog <- local_directory_catalog()
  t <- hms::hms(c(0, 3600.5, 86399.999999, NA))
  tbl <- icebergr_write(catalog, "db.t", data.frame(n = 1:4, t = t))
  expect_equal(icebergr_schema(tbl)$type[[2]], "time")
  got <- icebergr_collect(tbl)
  got <- got[order(got$n), ]
  expect_s3_class(got$t, "hms")
  expect_equal(as.numeric(got$t), as.numeric(t), tolerance = 1e-6)
  expect_error(icebergr_write(catalog, "db.u", data.frame(t = hms::hms(90000))), "outside a day")
  expect_error(
    icebergr_write(catalog, "db.v", data.frame(d = as.difftime(5, units = "secs"))),
    "no duration type"
  )
})

test_that("a time column can be filtered", {
  skip_if_not_installed("hms")
  catalog <- local_directory_catalog()
  times <- hms::hms(c(0, 3600, 3600.000001, 86399.999999, NA))
  tbl <- icebergr_write(catalog, "db.t", data.frame(n = 1:5, t = times))
  kept <- function(scan) sort(icebergr_collect(scan)$n)
  one <- hms::hms(3600)
  expect_equal(kept(icebergr_scan(tbl, filter = t == one)), 2L)
  expect_equal(kept(icebergr_scan(tbl, filter = t > one)), 3:4)
  expect_equal(kept(icebergr_scan(tbl, filter = t <= one)), 1:2)
  expect_equal(kept(icebergr_scan(tbl, filter = t %in% !!hms::hms(c(0, 3600)))), 1:2)
  expect_equal(kept(icebergr_scan(tbl, filter = !(t %in% !!hms::hms(c(0, 3600))))), 3:5)
  expect_equal(kept(icebergr_scan(tbl, filter = is.na(t))), 5L)
  # No time of day is later than the last one, and a duration can be.
  expect_equal(kept(icebergr_scan(tbl, filter = t < !!hms::hms(90000))), 1:4)
  expect_equal(kept(icebergr_scan(tbl, filter = t > !!hms::hms(86400))), integer())
  # And it prunes: no file holds a time before the first one.
  expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = t < !!hms::hms(0)))), 0L)
})

test_that("required columns refuse NA before anything is written", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = integer(), x = double()), required = "id")
  expect_true(icebergr_schema(tbl)$required[[1]])
  expect_error(icebergr_append(tbl, data.frame(id = c(1L, NA), x = 1)), "required")
  expect_equal(parquet_files(catalog), character())
})

test_that("type overrides name real columns and real types", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  proto <- data.frame(id = character())
  expect_error(icebergr_create_table(catalog, "db.t", proto, types = c(nope = "uuid")), "no such")
  expect_error(icebergr_create_table(catalog, "db.t", proto, types = c(id = "guid")), "\"guid\" is not an Iceberg type")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(at = Sys.time()[0]), types = c(at = "timestamp"))
  expect_equal(icebergr_schema(tbl)$type, "timestamp")
  # Nanosecond timestamps are a format version 3 type.
  expect_error(
    icebergr_create_table(catalog, "db.u", data.frame(at = Sys.time()[0]), types = c(at = "timestamp_ns")),
    "format version 2"
  )
})

test_that("a field inside a column can have a type, a doc, and be required", {
  catalog <- local_directory_catalog()
  d <- tibble::tibble(
    id = 1:2,
    place = tibble::tibble(lat = c(1.5, 2), at = tibble::tibble(n = 1:2)),
    tags = list("a", c("b", "c")),
    amounts = list(1.25, c(2, 3.5)),
    spots = list(data.frame(x = 1), data.frame(x = 2:3 / 2))
  )
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", d,
    types = c(
      "place.lat" = "float", "place.at.n" = "long", "amounts.element" = "decimal(9, 2)",
      "spots.element.x" = "float"
    ),
    required = c("place", "place.at.n", "tags.element"),
    doc = c("place.lat" = "north", "tags.element" = "one tag")
  )
  expect_equal(icebergr_schema(tbl)$type, c(
    "int", "struct<lat: float, at: struct<n: long>>", "list<string>", "list<decimal(9, 2)>",
    "list<struct<x: float>>"
  ))
  expect_equal(icebergr_schema(tbl)$required, c(FALSE, TRUE, FALSE, FALSE, FALSE))
  tbl <- icebergr_append(tbl, d)
  got <- icebergr_collect(tbl)
  expect_equal(got$place$lat, c(1.5, 2))
  expect_equal(lapply(got$amounts, identity), d$amounts)
  expect_equal(got$spots[[2L]]$x, c(1, 1.5))
  metadata <- paste(readLines(local_path(tbl$metadata_location), warn = FALSE), collapse = "")
  expect_match(metadata, '"doc":"north"', fixed = TRUE)
  # What is required inside a column is refused like a column that is.
  bad <- d
  bad$tags[[1L]] <- NA_character_
  expect_error(icebergr_append(tbl, bad), "tags.element")
  bad <- d
  bad$place$at$n[[2L]] <- NA
  expect_error(icebergr_append(tbl, bad), "place.at.n")

  # A name that is not there is answered with those that are.
  err <- expect_error(icebergr_create_table(catalog, "db.u", d, types = c("place.lon" = "float")), "place.lon")
  expect_match(conditionMessage(err), "place.lat", fixed = TRUE)
  err <- expect_error(icebergr_create_table(catalog, "db.u", d, required = "tags.key"), "tags.key")
  expect_match(conditionMessage(err), "tags.element", fixed = TRUE)
  # A column that holds others is given a type by theirs.
  err <- expect_error(icebergr_create_table(catalog, "db.u", d, types = c(place = "float")), "it holds columns")
  expect_match(conditionMessage(err), "`types = c(\"place.lat\" = \"float\")`", fixed = TRUE)
  err <- expect_error(icebergr_create_table(catalog, "db.u", d, types = c(tags = "uuid")), "it holds lists")
  expect_match(conditionMessage(err), "\"tags.element\"", fixed = TRUE)
  expect_false(icebergr_table_exists(catalog, "db.u"))
})
