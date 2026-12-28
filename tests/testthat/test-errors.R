# Argument validation, and graceful failure when Rust artefacts are missing.

test_that("functions reject objects of the wrong class", {
  expect_error(icebergr_list_namespaces("not a catalog"), "icebergr_catalog")
  expect_error(icebergr_table("not a catalog", "db.x"), "icebergr_catalog")
  expect_error(icebergr_schema("not a table"), "icebergr_table")
  expect_error(icebergr_partitions("not a table"), "icebergr_table")
  expect_error(icebergr_snapshots("not a table"), "icebergr_table")
  expect_error(icebergr_scan("not a table"), "icebergr_table")
  expect_error(icebergr_scan_plan("not a scan"), "icebergr_scan")
})

test_that("scan arguments are validated", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))

  expect_error(icebergr_scan(tbl, limit = -1), "non-negative")
  expect_error(icebergr_scan(tbl, limit = 1.5), "whole number")
  expect_error(icebergr_scan(tbl, batch_size = -5), "non-negative")
  expect_error(icebergr_scan(tbl, case_sensitive = NA), "TRUE or FALSE")
  expect_error(icebergr_scan(tbl, select = c("id", NA)), "character vector")
})

test_that("a limit past the integer range still works rather than failing on NA", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))

  # as.integer() turned this into NA, and the limit test then failed with
  # "missing value where TRUE/FALSE needed" instead of reading the table.
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, limit = 3e9))), 3L)
  expect_silent(icebergr_collect(icebergr_scan(tbl, limit = 2^40)))
})

test_that("batch_size is bounded to what a C int can carry", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))

  # Unbounded, this reached Rust as NA and failed there with "Must not be NA".
  expect_error(icebergr_scan(tbl, batch_size = 3e9), "at most")
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, batch_size = 2L))), 3L)
})

test_that("an empty or repeated select is refused rather than silently reinterpreted", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L, amount = c(1, 2, 3)))

  # iceberg-rust reads an empty projection as "no projection", i.e. every
  # column -- the opposite of what asking for no columns says.
  expect_error(icebergr_scan(tbl, select = character()), "no columns would be read")
  expect_error(icebergr_scan(tbl, select = c("id", "id")), "more than once")
  # Caught after case resolution too, where the caller's spellings differ.
  expect_error(
    icebergr_scan(tbl, select = c("id", "ID"), case_sensitive = FALSE),
    "more than once"
  )
})

test_that("an NA snapshot property name is refused in R, not in Rust", {
  catalog <- local_namespace()
  events <- data.frame(id = 1:3L)
  tbl <- seed_table(catalog, "db.events", events)

  # nzchar(NA) is TRUE, so an NA name passed the emptiness check and failed
  # inside Rust with a bare "Must not be NA".
  named_na <- stats::setNames("value", NA_character_)
  expect_error(icebergr_append(tbl, events, properties = named_na), "named")
})

test_that("a handle restored from disk reconnects and reads the same state", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))

  # saveRDS() writes the external pointer's box, never the Rust value behind it,
  # so a restored handle points at nothing. It reconnects from the recipe the
  # catalog kept, and a memory catalog re-registers the metadata file the
  # handle was reading, so it reads the state it was saved at.
  path <- withr::local_tempfile(fileext = ".rds")
  saveRDS(list(catalog = catalog, tbl = tbl), path)
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  restored <- readRDS(path)

  expect_equal(icebergr_collect(restored$tbl)$id, 1:3)
  # A memory catalog keeps nothing between connections, so a revived one is
  # empty but usable.
  expect_type(icebergr_list_namespaces(restored$catalog), "character")

  # A directory catalog keeps everything on disk, so a revived one has it all.
  warehouse <- withr::local_tempdir()
  dir_catalog <- icebergr_catalog("directory", warehouse = warehouse)
  dir_tbl <- icebergr_write(dir_catalog, "db.events", data.frame(id = 1:3L))
  saveRDS(list(catalog = dir_catalog, tbl = dir_tbl), path)
  again <- readRDS(path)
  expect_equal(icebergr_list_namespaces(again$catalog), "db")
  expect_equal(sort(icebergr_collect(again$tbl)$id), 1:3)
})

test_that("a handle that cannot reconnect says so instead of leaking extendr", {
  warehouse <- withr::local_tempdir()
  # A credential passed through `...` is never stored, so this catalog has no
  # recipe to reconnect from. The bare extendr message ("expected non-null
  # pointer in externalptr") would read like a package bug.
  catalog <- suppressWarnings(icebergr_catalog("memory", warehouse = warehouse, token = "x"))
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = 1:3L))

  path <- withr::local_tempfile(fileext = ".rds")
  saveRDS(list(catalog = catalog, tbl = tbl), path)
  restored <- readRDS(path)

  expect_error(icebergr_schema(restored$tbl), class = "icebergr_dead_handle")
  expect_error(icebergr_schema(restored$tbl), "credential")
  expect_error(
    icebergr_list_namespaces(restored$catalog),
    class = "icebergr_dead_handle"
  )
})

test_that("append properties must be a named character vector", {
  catalog <- local_namespace()
  events <- data.frame(id = 1:3L)
  tbl <- seed_table(catalog, "db.events", events)

  expect_error(icebergr_append(tbl, events, properties = "unnamed"), "named")
  expect_error(icebergr_append(tbl, events, properties = c(a = NA)), "named")
})

test_that("create_table requires a data frame or a schema", {
  catalog <- local_namespace()
  expect_error(icebergr_create_table(catalog, "db.x", 42), "data frame")
})

test_that("a table location is recorded absolute, whatever form it was given in", {
  catalog <- local_namespace()

  # An empty one reached the memory catalog as the table's root, which then
  # tried to create /metadata at the top of the filesystem.
  expect_error(
    icebergr_create_table(catalog, "db.empty", data.frame(x = 1L), location = ""),
    "must not be empty"
  )

  # A relative one was recorded as written, so the data files it named
  # resolved only from the directory the table was created in.
  first <- withr::local_tempdir("first")
  second <- withr::local_tempdir("second")
  withr::with_dir(first, {
    tbl <- icebergr_create_table(
      catalog, "db.relative", data.frame(x = 1L),
      location = "tables/relative"
    )
    tbl <- icebergr_append(tbl, data.frame(x = 1:3))
  })
  location <- rs_table_location(tbl$ptr)
  expect_match(location, "/tables/relative$")
  expect_true(dir.exists(location))
  withr::with_dir(second, expect_equal(sort(icebergr_collect(tbl)$x), 1:3))

  # And `~` was not expanded, so "~/tables" created a directory called `~`.
  # Checked without creating a table in the real home directory.
  expect_equal(
    absolute_path("~/tables/events"),
    normalizePath(path.expand("~/tables/events"), mustWork = FALSE)
  )
  expect_false(startsWith(absolute_path("~/tables/events"), "~"))
  # A drive-letter path is absolute on Windows, whichever platform asks.
  expect_equal(
    absolute_path("C:/tables/events", windows = TRUE),
    normalizePath("C:/tables/events", mustWork = FALSE)
  )
  # A URI is not a local path, and is not touched.
  expect_false(is_local_dir("s3://bucket/tables/events"))
})

test_that("a failure names the table the way the caller spelled it", {
  catalog <- local_namespace()

  # "could not create table \"events\"" named neither the string passed in nor
  # the thing that was actually missing, which was the namespace.
  expect_error(
    icebergr_create_table(catalog, "nope.events", data.frame(id = 1L)),
    "nope.events",
    fixed = TRUE
  )
  expect_error(
    icebergr_create_table(catalog, "nope.events", data.frame(id = 1L)),
    "No such namespace"
  )

  icebergr_create_table(catalog, "db.events", data.frame(id = 1L))
  expect_error(
    icebergr_create_table(catalog, "db.events", data.frame(id = 1L)),
    "db.events",
    fixed = TRUE
  )
  expect_error(icebergr_table(catalog, "db.absent"), "db.absent", fixed = TRUE)
})

test_that("a Windows path becomes a location Iceberg can parse", {
  # iceberg-rust splits a metadata location on "/" -- it wants the directory to
  # end in /metadata and the file to be <version>-<uuid>.metadata.json, and it
  # derives the next file name the same way when committing. normalizePath() on
  # Windows returns backslashes and no forward slash at all, so a table registered
  # from one read fine and then failed every commit with "Invalid metadata
  # location". Both branches are exercised here whatever the platform.
  windows_path <- "C:\\warehouse\\db\\events\\metadata\\00003-uuid.metadata.json"
  expect_equal(
    as_iceberg_location(windows_path, windows = TRUE),
    "C:/warehouse/db/events/metadata/00003-uuid.metadata.json"
  )
  # A path that is already slash-separated is unchanged.
  expect_equal(
    as_iceberg_location("/warehouse/db/events/metadata/00003-uuid.metadata.json", windows = TRUE),
    "/warehouse/db/events/metadata/00003-uuid.metadata.json"
  )
  # Off Windows a backslash is a legal character in a file name, so nothing is
  # rewritten and a path containing one survives.
  expect_equal(
    as_iceberg_location("/warehouse/odd\\name/metadata/x.metadata.json", windows = FALSE),
    "/warehouse/odd\\name/metadata/x.metadata.json"
  )
})

test_that("register_table requires the metadata file to exist", {
  catalog <- local_namespace()
  expect_error(
    icebergr_register_table(catalog, "db.x", file.path(tempdir(), "no-such-metadata.json")),
    "No metadata file"
  )
})

test_that("the missing-Rust error is informative", {
  # Simulate a half-finished source install: the R code is present but the
  # compiled routines are not reachable.
  local_mocked_bindings(
    rs_build_info = function() stop("could not find function \"wrap__rs_build_info\"")
  )
  the$rust_ok <- NULL
  withr::defer(the$rust_ok <- NULL)

  expect_error(ensure_rust(), class = "icebergr_rust_unavailable")
  err <- tryCatch(ensure_rust(), error = function(e) conditionMessage(e))
  expect_match(err, "not available")
  # It should point at the fix, not just report the symptom.
  expect_match(err, "rust-lang.org")
})

test_that("snapshot ids are validated before reaching Rust", {
  expect_error(as_snapshot_id(list(1)), "string or a number")
  expect_error(as_snapshot_id(1.5), "whole number")
  expect_error(as_snapshot_id(2^60), "too large")
  expect_equal(as_snapshot_id("123"), "123")
  expect_equal(as_snapshot_id(123), "123")
  expect_null(as_snapshot_id(NULL))
})

test_that("an integer64 snapshot id is exact, so it is accepted rather than refused", {
  skip_if_not_installed("bit64")
  # integer64 is a double underneath, so it satisfies is.numeric() and used to be
  # measured against the same 2^53 limit as one -- and refused with "too large to
  # be represented exactly as a number", which is the one thing it is not.
  big <- bit64::as.integer64("7434046026776969423")
  expect_equal(as_snapshot_id(big), "7434046026776969423")
  expect_equal(as_snapshot_id(bit64::as.integer64(123)), "123")
})

test_that("a namespace with no levels is named as such", {
  catalog <- local_catalog()

  # character(0) means the same as NULL: no levels were given. It used to reach
  # seq_len(-1L) and report "argument must be coercible to non-negative
  # integer", which names neither the argument nor the mistake.
  expect_error(icebergr_create_namespace(catalog, character()), "`namespace` is required")
  expect_error(icebergr_list_tables(catalog, character()), "`namespace` is required")
  expect_error(icebergr_create_namespace(catalog, "."), "has an empty level")
  # A NULL parent still means "all of them" for a listing.
  expect_equal(icebergr_list_namespaces(catalog, character()), character())
})

test_that("the example table's own arguments are validated", {
  # dir.exists() on a number reports "invalid filename argument", which reads
  # like an internal failure rather than a mistyped argument.
  expect_error(icebergr_example_table(warehouse = 42), "single string")
  expect_error(icebergr_example_table(rows = 0), "at least 1")
  # as.integer() turned this into NA, giving "NAs introduced by coercion"
  # followed by a seq_len() error, neither of which names `rows`.
  expect_error(icebergr_example_table(rows = 3e9), "at most")
})

test_that("identifiers are parsed and rejected predictably", {
  expect_equal(parse_identifier("db.events"), list(namespace = "db", name = "events"))
  expect_equal(parse_identifier("a.b.events"), list(namespace = c("a", "b"), name = "events"))
  expect_error(parse_identifier("events"), "namespace.table")
  expect_error(parse_identifier("db..events"), "namespace.table")
  # In a vector a dot is part of a name.
  expect_equal(parse_identifier(c("a", "b")), list(namespace = "a", name = "b"))
  expect_equal(
    parse_identifier(c("a", "b.c", "daily.v2")), list(namespace = c("a", "b.c"), name = "daily.v2")
  )
  for (bad in list(NA_character_, "", character(), 1L, NULL, c("db", NA), c("db", ""))) {
    expect_error(parse_identifier(bad), "`table` must name a table")
  }
  # These would be another address on a server, and another directory on a disk.
  expect_error(parse_identifier(c("db", "..")), "`table` has the level \"..\"", fixed = TRUE)
  expect_error(parse_identifier(c(".", "t"), "from"), "`from` has the level \".\"", fixed = TRUE)
})

test_that("a batch size of zero is refused rather than read as the default", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  expect_error(icebergr_scan(tbl, batch_size = 0), "at least 1")
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, batch_size = 1))), 3L)
})

test_that("an argument that collecting does not have is an error, and data.frame() still works", {
  tbl <- local_fixture_table(rows = 5)
  expect_error(icebergr_collect(tbl, limit = 3), "must be empty")
  expect_error(icebergr_collect(icebergr_scan(tbl), n = 3), "must be empty")
  # base::data.frame() passes arguments of its own to as.data.frame().
  got <- data.frame(tbl)
  expect_s3_class(got, "data.frame", exact = TRUE)
  expect_equal(dim(got), c(10L, 5L))
  expect_equal(nrow(data.frame(icebergr_scan(tbl, filter = id < 4))), 3L)
  expect_type(as.data.frame(tbl, decimal = "character")$amount, "double")
})

test_that("a handle that cannot be opened again gives the reason", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3))
  path <- withr::local_tempfile(fileext = ".rds")
  saveRDS(list(catalog = catalog, tbl = tbl), path)
  restored <- readRDS(path)

  icebergr_drop_table(catalog, "db.t", purge = TRUE)
  err <- expect_error(icebergr_collect(restored$tbl), class = "icebergr_dead_handle")
  expect_match(conditionMessage(err$parent), "no table db.t", fixed = TRUE)
  expect_s3_class(err$parent, "icebergr_not_found")

  unlink(warehouse, recursive = TRUE)
  err <- expect_error(icebergr_list_namespaces(restored$catalog), class = "icebergr_dead_handle")
  expect_match(conditionMessage(err$parent), "does not exist")
})
