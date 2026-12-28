# The directory catalog: icebergr's own, with no registry, Spark's Hadoop
# layout, and commits that are an atomic exclusive create.

test_that("tables persist across catalogs without registration", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = integer()))
  tbl <- icebergr_append(tbl, data.frame(id = 1:3))

  # A second catalog over the same directory, as a new session would open.
  again <- icebergr_catalog("directory", warehouse = catalog$warehouse)
  expect_equal(icebergr_list_namespaces(again), "db")
  expect_equal(icebergr_list_tables(again, "db"), "events")
  expect_true(icebergr_table_exists(again, "db.events"))
  expect_equal(icebergr_collect(icebergr_table(again, "db.events"))$id, 1:3)
})

test_that("it writes Spark's Hadoop layout, which other engines read", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
  meta <- file.path(catalog$warehouse, "db", "events", "metadata")
  expect_true(file.exists(file.path(meta, "v1.metadata.json")))
  expect_true(file.exists(file.path(meta, "v2.metadata.json")))
  # The hint names the current version, as HadoopCatalog and DuckDB expect.
  expect_equal(readLines(file.path(meta, "version-hint.text"), warn = FALSE), "2")
  expect_match(tbl$metadata_location, "v2[.]metadata[.]json$")
})

test_that("nested namespaces are nested directories", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "a.b.c")
  expect_true(dir.exists(file.path(catalog$warehouse, "a", "b", "c")))
  expect_equal(icebergr_list_namespaces(catalog), "a")
  expect_equal(icebergr_list_namespaces(catalog, "a.b"), "a.b.c")
  icebergr_create_table(catalog, "a.b.c.t", data.frame(x = 1L))
  # A table directory is not a namespace.
  expect_equal(icebergr_list_namespaces(catalog, "a.b.c"), character())
  expect_equal(icebergr_list_tables(catalog, "a.b.c"), "t")
})

test_that("a namespace stores no properties, and says so", {
  catalog <- local_directory_catalog()
  expect_error(
    icebergr_create_namespace(catalog, "db", properties = c(owner = "x")),
    "no namespace properties"
  )
  icebergr_create_namespace(catalog, "db")
  props <- icebergr_namespace_properties(catalog, "db")
  expect_equal(props$name, "location")
  expect_error(icebergr_update_namespace(catalog, "db", set = c(a = "b")), "no namespace properties")
})

test_that("drop, purge and rename follow from the table being its directory", {
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.events", data.frame(id = 1:3))
  expect_error(icebergr_drop_table(catalog, "db.events"), "purge = TRUE")
  expect_error(icebergr_rename_table(catalog, "db.events", "db.other"), "absolute path")
  icebergr_drop_table(catalog, "db.events", purge = TRUE)
  expect_false(icebergr_table_exists(catalog, "db.events"))
  expect_false(dir.exists(file.path(catalog$warehouse, "db", "events")))
  icebergr_drop_namespace(catalog, "db")
  expect_equal(icebergr_list_namespaces(catalog), character())
})

test_that("a namespace that still holds tables is not dropped", {
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.events", data.frame(id = 1L))
  expect_error(icebergr_drop_namespace(catalog, "db"), "not empty")
  expect_error(icebergr_drop_namespace(catalog, "db"), "events")
})

test_that("a custom location is refused, since the path is the identity", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  expect_error(
    icebergr_create_table(catalog, "db.t", data.frame(x = 1L), location = withr::local_tempdir()),
    "Leave `location` unset"
  )
})

test_that("a table the memory catalog wrote opens without registration", {
  warehouse <- withr::local_tempdir()
  memory <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(memory, "db")
  tbl <- icebergr_create_table(memory, "db.events", data.frame(id = integer()))
  icebergr_append(tbl, data.frame(id = 1:2))

  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  opened <- icebergr_table(catalog, "db.events")
  expect_equal(icebergr_collect(opened)$id, 1:2)
  # Its next commit takes the next version, under the Hadoop name.
  opened <- icebergr_append(opened, data.frame(id = 3L))
  expect_match(opened$metadata_location, "v2[.]metadata[.]json$")
  expect_equal(sort(icebergr_collect(opened)$id), 1:3)
})

test_that("a forked table is refused with both files named", {
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.events", data.frame(id = 1L))
  meta <- file.path(catalog$warehouse, "db", "events", "metadata")
  file.copy(
    file.path(meta, "v2.metadata.json"),
    file.path(meta, "00002-3f2504e0-4f89-41d3-9a0c-0305e82c3301.metadata.json")
  )
  expect_error(icebergr_table(catalog, "db.events"), "fork")
})

test_that("handles from two catalogs both commit, the later on top of the earlier", {
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.events", data.frame(id = 1L))
  a <- icebergr_table(catalog, "db.events")
  b <- icebergr_table(icebergr_catalog("directory", warehouse = catalog$warehouse), "db.events")
  a <- icebergr_append(a, data.frame(id = 2L))
  # `b` is stale: version 2 is taken, so its commit is retried on version 3.
  b <- icebergr_append(b, data.frame(id = 3L))
  expect_equal(sort(icebergr_collect(icebergr_reload(b))$id), 1:3)
  versions <- list.files(file.path(catalog$warehouse, "db", "events", "metadata"), "^v[0-9]+")
  expect_setequal(versions, paste0("v", 1:4, ".metadata.json"))
})

test_that("a handle to a table that was dropped and created again writes nothing", {
  # Columns are matched by their ids, so what the old handle appends would land in
  # the wrong columns of the new table.
  for (catalog in list(local_directory_catalog(), local_catalog())) {
    icebergr_create_namespace(catalog, "db")
    create <- function(data) {
      icebergr_append(icebergr_create_table(catalog, "db.t", data, format_version = 1), data)
    }
    old <- icebergr_create_branch(create(data.frame(a = 1L, b = 11L)), "old")
    old <- icebergr_append(old, data.frame(a = 4L, b = 14L))
    icebergr_drop_table(catalog, "db.t", purge = TRUE)
    new <- create(data.frame(b = 12L, a = 2L))
    files <- list.files(catalog$warehouse, recursive = TRUE)
    changes <- table_changes(data.frame(a = 3L, b = 13L))
    for (name in names(changes)) {
      expect_error(changes[[name]](old), "dropped and created again",
        class = "icebergr_concurrent_commit", info = name
      )
    }
    expect_equal(list.files(catalog$warehouse, recursive = TRUE), files)
    expect_equal(as.data.frame(icebergr_collect(icebergr_reload(new))), data.frame(b = 12L, a = 2L))
  }
})

test_that("concurrent appends from several processes all land", {
  skip_on_cran()
  skip_on_os("windows")
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.events", data.frame(worker = 0L, i = 0L))

  said <- in_processes(4, c(
    "tbl <- icebergr_table(icebergr_catalog('directory', warehouse = a[[1]]), 'db.events')",
    "for (k in 1:3) tbl <- icebergr_append(tbl, data.frame(worker = w, i = k))"
  ), args = catalog$warehouse)
  rows <- icebergr_collect(icebergr_table(catalog, "db.events"))
  expect_equal(nrow(rows), 1 + 4 * 3, info = paste(said, collapse = "\n"))
  expect_equal(as.vector(table(rows$worker[rows$worker > 0])), rep(3L, 4))
  # One file per version: nothing forked.
  meta <- file.path(catalog$warehouse, "db", "events", "metadata")
  expect_length(list.files(meta, "^v[0-9]+[.]metadata[.]json$"), 14L)
})

test_that("every kind of change lands when several processes make them at once", {
  skip_on_cran()
  skip_on_os("windows")
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.t", data.frame(id = 0L))
  expect_all_changes_land(catalog, "db.t",
    "catalog <- icebergr_catalog('directory', warehouse = a[[1]])",
    args = catalog$warehouse
  )
  # One file per version: nothing forked.
  versions <- icebergr:::metadata_files(file.path(catalog$warehouse, "db", "t", "metadata"))$versions
  expect_equal(sort(versions), seq_along(versions))
})

test_that("the warehouse has to be a local directory", {
  expect_error(icebergr_catalog("directory"), "`warehouse` is required")
  expect_error(icebergr_catalog("directory", warehouse = file.path(tempdir(), "nope-not-here")), "does not exist")
})

test_that("the warehouse can be written as a file: address, and not as a remote one", {
  warehouse <- withr::local_tempdir()
  path <- as_iceberg_location(normalizePath(warehouse))
  # A drive letter has no slash before it.
  address <- paste0("file://", if (!startsWith(path, "/")) "/", path)
  for (type in c("directory", "memory")) {
    catalog <- icebergr_catalog(type, warehouse = address)
    expect_equal(catalog$warehouse, path)
    tbl <- icebergr_write(catalog, paste0(type, ".t"), data.frame(id = 1:3))
    expect_equal(icebergr_collect(tbl)$id, 1:3)
    expect_true(dir.exists(file.path(warehouse, type, "t")))
    for (remote in c("s3://bucket/warehouse", "https://host/warehouse")) {
      err <- expect_error(icebergr_catalog(type, warehouse = remote), "in a local directory, which")
      expect_match(conditionMessage(err), "\"rest\" or \"glue\" catalog", fixed = TRUE)
    }
  }
})

test_that("purge removes what expired snapshots and failed writes left", {
  catalog <- local_directory_catalog()
  data <- data.frame(id = 1:3)
  tbl <- icebergr_append(icebergr_write(catalog, "db.t", data), data)
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time(), retain_last = 1)
  dir <- file.path(catalog$warehouse, "db", "t")
  # As a process that was killed leaves them, and as Hadoop writes its checksums.
  file.copy(parquet_files(catalog)[[1L]], file.path(dir, "data", "left-behind.parquet"))
  writeLines("x", file.path(dir, "data", ".left-behind.parquet.crc"))
  expect_no_message(icebergr_drop_table(catalog, "db.t", purge = TRUE))
  expect_false(dir.exists(dir))
  tbl <- icebergr_write(catalog, "db.t", data)
  expect_equal(icebergr_collect(tbl)$id, 1:3)
})

test_that("a warehouse can have a backslash in its name where that is allowed", {
  skip_on_os("windows")
  warehouse <- file.path(withr::local_tempdir(), "a\\b")
  dir.create(warehouse)
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, k = c("a", "b", "a")), partition_by = "k")
  tbl <- icebergr_append(tbl, data.frame(id = 4L, k = "b"))
  expect_equal(sort(icebergr_collect(icebergr_table(catalog, "db.t"))$id), 1:4)
  expect_equal(nrow(icebergr_check(tbl)), 0L)
  icebergr_drop_table(catalog, "db.t", purge = TRUE)
  expect_length(list.files(warehouse, recursive = TRUE), 0L)
})

test_that("purge leaves what is not Iceberg's, and names it", {
  catalog <- local_directory_catalog()
  data <- data.frame(id = 1:3)
  icebergr_write(catalog, "db.t", data)
  dir <- file.path(catalog$warehouse, "db", "t")
  writeLines("mine", file.path(dir, "notes.txt"))
  expect_message(
    icebergr_drop_table(catalog, "db.t", purge = TRUE),
    "Table db.t is gone, and 1 file.* in its directory are not: \".*/db/t/notes.txt\""
  )
  expect_equal(list.files(dir, recursive = TRUE), "notes.txt")
  expect_false(icebergr_table_exists(catalog, "db.t"))
  # A new table is not made on top of it.
  err <- expect_error(icebergr_write(catalog, "db.t", data), "is there already and holds \"notes.txt\"")
  expect_equal(list.files(dir, recursive = TRUE), "notes.txt")
  file.remove(file.path(dir, "notes.txt"))
  expect_no_error(icebergr_write(catalog, "db.t", data))
})

test_that("a table that was only begun does not stand in the way of its name", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  # As another process has it before its first metadata file, or left it when it was stopped.
  metadata <- file.path(catalog$warehouse, "db", "t", "metadata")
  dir.create(metadata, recursive = TRUE)
  writeLines("{", file.path(metadata, ".icebergr-0b5c.tmp"))
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3))
  expect_equal(icebergr_count(tbl), 3)

  # Anything else there may belong to somebody.
  other <- file.path(catalog$warehouse, "db", "u", "metadata")
  dir.create(other, recursive = TRUE)
  writeLines("mine", file.path(other, "notes.txt"))
  expect_error(icebergr_write(catalog, "db.u", data.frame(id = 1L)), "is there already and holds \"metadata\"")
})

test_that("a table that keeps its data keeps it through a purge", {
  catalog <- local_directory_catalog()
  icebergr_write(catalog, "db.t", data.frame(id = 1:3), properties = c("gc.enabled" = "false"))
  files <- parquet_files(catalog)
  expect_length(files, 1L)
  expect_message(icebergr_drop_table(catalog, "db.t", purge = TRUE), "gc.enabled = false")
  expect_equal(parquet_files(catalog), files)
  expect_false(icebergr_table_exists(catalog, "db.t"))
})

test_that("a name that no directory can have is refused as one", {
  catalog <- local_directory_catalog()
  long <- strrep("n", 256)
  expect_error(icebergr_write(catalog, paste0("db.", long), data.frame(id = 1L)), "a name of 256 bytes is too long")
  expect_error(icebergr_create_namespace(catalog, long), "a name of 256 bytes is too long")
  # In bytes, as the file system counts, and not in characters.
  expect_error(icebergr_create_namespace(catalog, strrep("\u65e5", 86)), "a name of 258 bytes")
})
