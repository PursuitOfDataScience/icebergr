# A table and a scan as targets of a pipeline.

# Store what `x` is, and read it back as another R process would.
stored <- function(x, env = parent.frame()) {
  file <- withr::local_tempfile(.local_envir = env)
  write_recipe(x, file)
  list(value = read_recipe(file), text = readLines(file), file = file)
}

test_that("a stored table is the one that it was, whatever has happened to it since", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, s = c("a", "b", NA)))
  kept <- stored(tbl)
  expect_lt(file.size(kept$file), 1000)
  expect_false(any(grepl("ptr|metadata.json", kept$text)))
  expect_equal(icebergr_collect(kept$value), icebergr_collect(tbl))

  # The same bytes for the same state, also after a change that is of no rows and no columns.
  tagged <- icebergr_create_tag(tbl, "v1")
  expect_equal(stored(tagged)$text, kept$text)
  expect_equal(stored(kept$value)$text, kept$text)

  more <- icebergr_append(tagged, data.frame(id = 4L, s = "d"))
  wider <- icebergr_update_schema(more, add = data.frame(z = 1), rename = c(text = "s"))
  expect_false(identical(stored(more)$text, kept$text))
  expect_false(identical(stored(wider)$text, stored(more)$text))
  again <- read_recipe(kept$file)
  expect_equal(names(again), c("id", "s"))
  expect_equal(icebergr_collect(again), icebergr_collect(tbl))
  expect_equal(icebergr_count(again), 3)
  expect_equal(summary(again)$snapshot_id, summary(tbl)$snapshot_id)
  expect_equal(icebergr_collect(icebergr_scan(again, as_of = Sys.time() + 60))$id, 1:3)
  # It can be written to, and then is what the table is now.
  other <- icebergr_write(catalog, "db.other", data.frame(id = 1:3))
  kept <- stored(other)
  icebergr_append(other, data.frame(id = 4L))
  expect_equal(icebergr_collect(icebergr_append(read_recipe(kept$file), data.frame(id = 5L)))$id, 1:5)

  # An empty table, and one that is empty no more.
  empty <- icebergr_create_table(catalog, "db.empty", data.frame(a = 1))
  kept <- stored(empty)
  expect_equal(nrow(icebergr_collect(kept$value)), 0L)
  icebergr_append(empty, data.frame(a = 1))
  expect_equal(nrow(icebergr_collect(read_recipe(kept$file))), 0L)
  expect_null(stored(NULL)$value)
})

test_that("a table is restored in versions 1 and 2 of the format, and after a rollback", {
  for (version in 1:3) {
    catalog <- local_directory_catalog()
    icebergr_create_namespace(catalog, "db")
    tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = 1L), format_version = version)
    first <- icebergr_append(tbl, data.frame(id = 1L))
    second <- icebergr_append(first, data.frame(id = 2L))
    at_first <- stored(first)
    at_second <- stored(second)
    back <- icebergr_rollback(second, summary(first)$snapshot_id)
    third <- icebergr_append(back, data.frame(id = 3L))
    expect_equal(icebergr_collect(read_recipe(at_first$file))$id, 1L)
    expect_equal(icebergr_collect(read_recipe(at_second$file))$id, 1:2)
    expect_equal(icebergr_collect(third)$id, c(1L, 3L))
  }
})

test_that("a stored scan reads the same", {
  catalog <- local_directory_catalog()
  data <- data.frame(id = 1:9, day = as.Date("2026-01-01") + 0:8, s = letters[1:9])
  tbl <- icebergr_write(catalog, "db.t", data)
  first <- summary(tbl)$snapshot_id
  tbl <- icebergr_append(tbl, transform(data, id = id + 100L))
  since <- as.Date("2026-01-03")
  scans <- list(
    icebergr_scan(tbl),
    icebergr_scan(tbl, filter = day > since & !(s %in% c("h", "{ }")), select = c("id", when = "day")),
    icebergr_scan(tbl, limit = 4, batch_size = 2, concurrency = 1),
    icebergr_scan(tbl, snapshot_id = first, select = "s"), icebergr_scan(tbl, after = first), icebergr_scan(tbl, ref = "main")
  )
  want <- lapply(scans, icebergr_collect)
  here <- environment()
  files <- lapply(scans, function(scan) stored(scan, env = here)$file)
  icebergr_append(tbl, transform(data, id = id + 200L))
  for (i in seq_along(scans)) {
    got <- read_recipe(files[[i]])
    expect_s3_class(got, "icebergr_scan")
    expect_equal(icebergr_collect(got), want[[i]])
  }
})

test_that("what cannot be stored is refused, and a snapshot that is gone is an error", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3))
  expect_error(check_storable(data.frame(a = 1)), "is for a target that returns a table or a scan")
  expect_null(check_storable(NULL))
  expect_identical(check_storable(tbl), tbl)
  local <- suppressMessages(icebergr_scan(tbl, filter = sqrt(id) > 1, unsupported = "local"))
  expect_error(stored(local), "conditions that R evaluates cannot be stored")
  expect_error(stored(local_fixture_table()), "A memory catalog is gone when its R process ends")
  secret <- suppressWarnings(icebergr_catalog("directory", warehouse = catalog$warehouse, token = "x"))
  err <- expect_error(stored(icebergr_table(secret, "db.t")), "was given a credential as an argument")

  kept <- stored(tbl)
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  tbl <- suppressMessages(icebergr_expire_snapshots(tbl, older_than = Sys.time() + 60, retain_last = 1))
  err <- expect_error(read_recipe(kept$file), class = "icebergr_not_found")
  expect_match(conditionMessage(err), "Run the pipeline again, with targets::tar_make()", fixed = TRUE)
})

test_that("a pipeline runs again what depends on a table when that has a new snapshot", {
  skip_on_cran()
  skip_if_not_installed("targets")
  warehouse <- normalizePath(withr::local_tempdir(), "/")
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3, amount = c(1, 2, 3)))
  withr::local_dir(withr::local_tempdir())
  withr::local_envvar(TAR_ASK = "false")
  writeLines(c(
    "library(targets)",
    paste0("catalog <- icebergr::icebergr_catalog(\"directory\", warehouse = ", string_code(warehouse), ")"),
    "always <- tar_cue(mode = \"always\")",
    "format <- icebergr::icebergr_tar_format()",
    "list(",
    "  tar_target(events, icebergr::icebergr_table(catalog, \"db.events\"), format = format, cue = always),",
    "  tar_target(large, icebergr::icebergr_scan(events, filter = amount > 1), format = format),",
    "  tar_target(total, sum(icebergr::icebergr_collect(large)$amount))",
    ")"
  ), "_targets.R")
  # What has run, and not only been looked at.
  run <- function() {
    suppressMessages(targets::tar_make(callr_function = NULL, reporter = "silent"))
    done <- targets::tar_progress()
    # "built" in older versions.
    done$name[done$progress %in% c("completed", "built")]
  }
  expect_setequal(run(), c("events", "large", "total"))
  expect_equal(targets::tar_read(total), 5)
  expect_lt(file.size("_targets/objects/events"), 1000)
  # Nothing has changed, or nothing that anybody reads.
  expect_equal(run(), "events")
  tbl <- icebergr_create_tag(tbl, "v1")
  expect_equal(run(), "events")

  tbl <- icebergr_append(tbl, data.frame(id = 4L, amount = 10))
  # What the pipeline has read is what it still says.
  expect_equal(nrow(icebergr_collect(targets::tar_read(large))), 2L)
  expect_setequal(run(), c("events", "large", "total"))
  expect_equal(targets::tar_read(total), 15)
  expect_s3_class(targets::tar_read(events), "icebergr_table")
})
