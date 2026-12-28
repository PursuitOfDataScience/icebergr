# icebergr_register_table(confine = ) -- see #2.
#
# A metadata file names absolute paths for its data, so registering one from an
# untrusted source reads whatever it nominates.

test_that("is_inside is not fooled by a shared prefix", {
  expect_true(is_inside("/w/db/t/metadata/1-x.json", "/w", windows = FALSE))
  expect_true(is_inside("/w", "/w", windows = FALSE))
  expect_true(is_inside("/w/x", "/w/", windows = FALSE))

  # The near-miss this check exists for.
  expect_false(is_inside("/warehouse-old/x", "/warehouse", windows = FALSE))
  expect_false(is_inside("/etc/passwd", "/w", windows = FALSE))

  # Windows compares case-insensitively; both branches run on either platform.
  expect_true(is_inside("C:/W/DB/t.json", "c:/w", windows = TRUE))
  expect_false(is_inside("C:/W/DB/t.json", "c:/w", windows = FALSE))
})

test_that("only a local directory can be confined against", {
  expect_true(is_local_dir("/tmp/wh"))
  expect_true(is_local_dir("C:/wh"))
  expect_false(is_local_dir("s3://bucket/wh"))
  expect_false(is_local_dir("https://host/wh"))
})

test_that("registering inside the warehouse works and outside is refused", {
  warehouse <- withr::local_tempdir("warehouse")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = 1:3))
  tbl <- icebergr_append(tbl, data.frame(id = 1:3))

  files <- list.files(warehouse,
    pattern = "metadata\\.json$", recursive = TRUE,
    full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")

  # The documented flow: the file is inside the warehouse it belongs to.
  again <- icebergr_register_table(reopened, "db.events", newest)
  expect_equal(nrow(icebergr_collect(again)), 3L)

  # The same file, from a catalog rooted somewhere else.
  elsewhere <- withr::local_tempdir("elsewhere")
  other <- icebergr_catalog("memory", warehouse = elsewhere)
  icebergr_create_namespace(other, "db")
  expect_error(
    icebergr_register_table(other, "db.events", newest),
    "outside the catalog's warehouse"
  )
  # And with the guard off, the same call is allowed.
  expect_no_error(
    icebergr_register_table(other, "db.events", newest, confine = FALSE)
  )
})

# A catalog that knows nothing yet about what is in `warehouse`.
fresh_catalog <- function(warehouse) {
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  catalog
}

expect_outside <- function(catalog, tbl, what) {
  err <- expect_error(icebergr_register_table(catalog, "db.t", tbl$metadata_location, confine = "strict"))
  expect_match(conditionMessage(err), "The table names files outside the catalog's warehouse", fixed = TRUE)
  expect_match(conditionMessage(err), what, fixed = TRUE)
  expect_false(icebergr_table_exists(catalog, "db.t"))
}

test_that("a strict check lets a table in that is all inside", {
  warehouse <- normalizePath(withr::local_tempdir(), "/")
  tbl <- icebergr_write(fresh_catalog(warehouse), "db.t", data.frame(id = 1:9, g = 1:3), partition_by = "g")
  tbl <- suppressMessages(icebergr_delete(tbl, id < 3))
  tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  again <- icebergr_register_table(fresh_catalog(warehouse), "db.t", tbl$metadata_location, confine = "strict")
  expect_equal(sort(icebergr_collect(again)$id), 3:9)
  # Before it has any rows, too, and by its directory.
  empty <- icebergr_create_table(fresh_catalog(warehouse), "db.empty", data.frame(id = 1L))
  again <- icebergr_register_table(
    fresh_catalog(warehouse), "db.empty", file.path(warehouse, "db", "empty"),
    confine = "strict"
  )
  expect_equal(icebergr_count(again), 0)
})

test_that("a strict check refuses a table that names anything outside", {
  warehouse <- normalizePath(withr::local_tempdir(), "/")
  elsewhere <- normalizePath(withr::local_tempdir(), "/")
  first <- fresh_catalog(warehouse)
  new_table <- function(name, ...) icebergr_write(first, paste0("db.", name), data.frame(id = 1:3), ...)

  # A copy names the files of the table that it was made from.
  tbl <- new_table("t1")
  dir.create(file.path(elsewhere, "db"))
  file.copy(file.path(warehouse, "db", "t1"), file.path(elsewhere, "db"), recursive = TRUE)
  copy <- list(metadata_location = file.path(elsewhere, "db", "t1", "metadata", basename(tbl$metadata_location)))
  expect_outside(fresh_catalog(elsewhere), copy, paste0("its location: \"", warehouse, "/db/t1\""))
  expect_no_error(icebergr_register_table(fresh_catalog(elsewhere), "db.t", copy$metadata_location))

  # A file with rows, also in an earlier state, and also one that the table has no more.
  outside <- file.path(elsewhere, "rows.parquet")
  file.copy(file.path(warehouse, "db", "t1", "data", basename(icebergr_files(tbl)$file_path)), outside)
  tbl <- suppressMessages(icebergr_add_files(new_table("t2"), outside))
  what <- paste0("a file with rows or deletes: \"", outside, "\"")
  expect_outside(fresh_catalog(warehouse), tbl, what)
  expect_no_error(icebergr_register_table(fresh_catalog(warehouse), "db.t", tbl$metadata_location))
  tbl <- suppressMessages(icebergr_overwrite(tbl, data.frame(id = 4L), where = TRUE))
  expect_outside(fresh_catalog(warehouse), tbl, what)
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 60, retain_last = 1)
  expect_outside(fresh_catalog(warehouse), tbl, what)

  # Where its next files are to go.
  tbl <- new_table("t3", properties = c(write.data.path = paste0(elsewhere, "/data")))
  expect_outside(fresh_catalog(warehouse), tbl, paste0("its property `write.data.path`: \"", elsewhere, "/data\""))
  # No more than a few are named.
  for (i in 1:3) tbl <- icebergr_append(tbl, data.frame(id = 1L))
  tbl <- icebergr_update_properties(tbl, unset = "write.data.path")
  expect_outside(fresh_catalog(warehouse), tbl, "and 1 more")

  # The metadata file itself.
  expect_outside(fresh_catalog(elsewhere), tbl, "its metadata file: ")

  skip_on_os("windows")
  # A link in the warehouse leads out of it.
  tbl <- new_table("t4")
  data <- file.path(warehouse, "db", "t4", "data")
  file.rename(data, file.path(elsewhere, "t4"))
  file.symlink(file.path(elsewhere, "t4"), data)
  expect_outside(fresh_catalog(warehouse), tbl, paste0("which a link takes to \"", elsewhere, "/t4/"))
  # A warehouse that is itself behind one is fine.
  link <- paste0(withr::local_tempfile(), "-link")
  withr::defer(unlink(link))
  file.symlink(warehouse, link)
  tbl <- new_table("t5")
  expect_no_error(icebergr_register_table(fresh_catalog(link), "db.t", tbl$metadata_location, confine = "strict"))
})

test_that("a strict check reads no file that is outside", {
  skip_on_os("windows")
  warehouse <- normalizePath(withr::local_tempdir(), "/")
  elsewhere <- normalizePath(withr::local_tempdir(), "/")
  tbl <- icebergr_write(fresh_catalog(warehouse), "db.t", data.frame(id = 1L))
  list <- icebergr_snapshots(tbl)$manifest_list
  moved <- file.path(elsewhere, basename(list))
  file.rename(list, moved)
  file.symlink(moved, list)
  # Whoever opens it finds nothing that could be read, and says so.
  writeLines("no list", moved)
  expect_outside(
    fresh_catalog(warehouse), tbl,
    paste0("a list of manifests: \"", list, "\", which a link takes to \"", moved, "\"")
  )
})

test_that("a strict check needs a place to compare with", {
  local_offline_rest()
  metadata <- withr::local_tempfile(fileext = ".metadata.json")
  writeLines("{}", metadata)
  for (warehouse in list("analytics", NULL)) {
    catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com", warehouse = warehouse)
    expect_error(
      icebergr_register_table(catalog, "db.t", metadata, confine = "strict"),
      if (is.null(warehouse)) "has no `warehouse`" else "known by its name, \"analytics\"",
      fixed = TRUE
    )
  }
})

test_that("confine rejects a non-logical value", {
  warehouse <- withr::local_tempdir("warehouse")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  expect_error(
    icebergr_register_table(catalog, "db.t", warehouse, confine = "yes"),
    "TRUE, FALSE or \"strict\"",
    fixed = TRUE
  )
})

test_that("a renamed metadata file reads, and its append is refused before writing", {
  # writing.Rmd states this, and nothing pinned it end to end: the Rust unit
  # tests cover the name helper, not the register -> read -> refuse path. The
  # orphan check is the part that matters -- Iceberg itself only inspects the
  # name when the commit is attempted, by which point the Parquet is already in
  # the warehouse and this package has no maintenance operation to clear it.
  warehouse <- withr::local_tempdir("warehouse")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = 1:3))
  tbl <- icebergr_append(tbl, data.frame(id = 1:3))

  files <- list.files(warehouse,
    pattern = "metadata\\.json$", recursive = TRUE,
    full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  renamed <- file.path(dirname(newest), "renamed.metadata.json")
  expect_true(file.copy(newest, renamed))

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")

  # Registering and reading are both fine; only the append cannot work.
  from_renamed <- icebergr_register_table(reopened, "db.events", renamed)
  expect_equal(nrow(icebergr_collect(from_renamed)), 3L)

  parquet <- function() {
    length(list.files(warehouse, pattern = "\\.parquet$", recursive = TRUE))
  }
  before <- parquet()
  expect_error(
    icebergr_append(from_renamed, data.frame(id = 9L)),
    "renamed\\.metadata\\.json"
  )
  expect_equal(parquet(), before)
})

test_that("a metadata file outside a metadata directory is refused before writing", {
  # A conforming name was all the early check looked at. Iceberg also writes the
  # next file beside the current one and requires that to be <table>/metadata,
  # so a file copied anywhere else read normally, wrote its Parquet, and only
  # then failed the commit with "Metadata location not under /metadata",
  # leaving the data files behind.
  warehouse <- withr::local_tempdir("warehouse")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.events", data.frame(id = 1:3))

  files <- list.files(warehouse,
    pattern = "metadata\\.json$", recursive = TRUE,
    full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  exported <- file.path(warehouse, "db", "events", "exported")
  dir.create(exported)
  moved <- file.path(exported, metadata_file_name(5L))
  expect_true(file.copy(newest, moved))

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")
  tbl <- icebergr_register_table(reopened, "db.events", moved)
  expect_equal(nrow(icebergr_collect(tbl)), 3L)

  parquet <- function() list.files(warehouse, pattern = "\\.parquet$", recursive = TRUE)
  before <- parquet()
  expect_error(
    icebergr_append(tbl, data.frame(id = 4L)),
    "not in a directory named `metadata`",
    fixed = TRUE
  )
  expect_equal(parquet(), before)
})

test_that("an object-storage location is left to the catalog, not refused as missing", {
  warehouse <- withr::local_tempdir("warehouse")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  remote <- "s3://bucket/db/events/metadata/00001-3f2504e0-4f89-41d3-9a0c-0305e82c3301.metadata.json"

  # file.exists() cannot see into a bucket, so this used to fail as "No
  # metadata file" whatever the catalog could have found.
  local_mocked_bindings(rs_register_table = function(...) stop("reached the catalog"))
  expect_error(
    icebergr_register_table(catalog, "db.events", remote, confine = FALSE),
    "reached the catalog"
  )
  # Confinement still applies: a bucket is not inside a local warehouse.
  expect_error(
    icebergr_register_table(catalog, "db.events", remote),
    "outside the catalog's warehouse"
  )
  # A directory is searched for the table's newest metadata file, and one
  # that holds none says so.
  expect_error(
    icebergr_register_table(catalog, "db.events", warehouse),
    "No Iceberg metadata file"
  )
})

test_that("a warehouse that is a name, not a directory, does not confine", {
  # A REST catalog's warehouse is often a name the server resolves. It has no
  # scheme, so it was compared as the directory `analytics` under the working
  # directory and every registration on such a catalog was refused.
  local_offline_rest()
  catalog <- icebergr_catalog(
    "rest",
    uri = "https://catalog.example.com", warehouse = "analytics"
  )
  metadata <- withr::local_tempfile(fileext = ".metadata.json")
  writeLines("{}", metadata)

  local_mocked_bindings(rs_register_table = function(...) stop("reached the catalog"))
  expect_error(
    icebergr_register_table(catalog, "db.events", metadata),
    "reached the catalog"
  )
})

test_that("a local path is found in every way that it is written", {
  for (address in c("/w/t.json", "file:/w/t.json", "file:///w/t.json", "file://localhost/w/t.json", "FILE:///w/t.json")) {
    expect_equal(local_path(address, windows = FALSE), "/w/t.json", info = address)
    expect_true(is_local_dir(address), info = address)
  }
  for (address in c("C:/w/t.json", "file:/C:/w/t.json", "file:///C:/w/t.json", "file://localhost/C:/w/t.json", "file://C:/w/t.json")) {
    expect_equal(local_path(address, windows = TRUE), "C:/w/t.json", info = address)
  }
  expect_equal(local_path("file://C:\\w\\t.json", windows = TRUE), "C:\\w\\t.json")
  # Another computer's file is not this one's.
  expect_equal(local_path("file://host/w", windows = FALSE), "//host/w")
  expect_equal(local_path("s3://bucket/file:/w", windows = FALSE), "s3://bucket/file:/w")
})

test_that("a metadata file can be registered by its file: address, as Java writes it", {
  warehouse <- withr::local_tempdir("warehouse")
  directory <- icebergr_catalog("directory", warehouse = warehouse)
  tbl <- icebergr_write(directory, "db.t", data.frame(id = 1:3))
  path <- tbl$metadata_location
  slash <- if (!startsWith(path, "/")) "/"
  for (scheme in c("file:", "file://")) {
    catalog <- icebergr_catalog("memory", warehouse = warehouse)
    icebergr_create_namespace(catalog, "db")
    again <- icebergr_register_table(catalog, "db.t", paste0(scheme, slash, path))
    expect_equal(icebergr_collect(again)$id, 1:3)
    expect_equal(again$metadata_location, path)
    # The table's directory, whose newest file is found.
    icebergr_drop_table(catalog, "db.t")
    again <- icebergr_register_table(catalog, "db.t", paste0(scheme, slash, dirname(dirname(path))))
    expect_equal(again$metadata_location, path)
  }
  outside <- icebergr_catalog("memory", warehouse = withr::local_tempdir("elsewhere"))
  icebergr_create_namespace(outside, "db")
  expect_error(icebergr_register_table(outside, "db.t", paste0("file://", slash, path)), "outside the catalog's warehouse")
  expect_error(icebergr_register_table(outside, "db.t", "file:///no/such/v1.metadata.json"), "No metadata file")
})

test_that("a warehouse with the name of a directory here is still a name", {
  local_offline_rest()
  withr::local_dir(withr::local_tempdir())
  dir.create("analytics")
  catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com", warehouse = "analytics")
  metadata <- withr::local_tempfile(fileext = ".metadata.json")
  writeLines("{}", metadata)
  sent <- NULL
  local_mocked_bindings(rs_register_table = function(ptr, namespace, name, location, ...) {
    sent <<- location
    stop("reached the catalog")
  })
  expect_error(icebergr_register_table(catalog, "db.events", metadata), "reached the catalog")
  # A server that has locations with a scheme gets one, if that is what it was given.
  path <- as_iceberg_location(normalizePath(metadata))
  expect_equal(sent, path)
  address <- paste0("file://", if (!startsWith(path, "/")) "/", path)
  expect_error(icebergr_register_table(catalog, "db.events", address), "reached the catalog")
  expect_equal(sent, address)
})
