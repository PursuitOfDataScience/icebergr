# The append path: icebergr_write(), table write properties, streaming, cleanup
# after a failure, schema evolution on append, provenance, and the memory
# catalog's concurrent-commit checks.

test_that("icebergr_write creates, appends, and keeps the two apart on request", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:2), partition_by = "id")
  # Creating commits metadata but no snapshot; the append is the snapshot.
  expect_equal(nrow(icebergr_snapshots(tbl)), 1L)
  expect_equal(nrow(icebergr_metadata_log(tbl)), 2L)
  expect_equal(nrow(icebergr_partitions(tbl)), 1L)
  tbl <- icebergr_write(catalog, "db.events", data.frame(id = 3L))
  expect_equal(sort(icebergr_collect(tbl)$id), 1:3)
  expect_error(
    icebergr_write(catalog, "db.events", data.frame(id = 4L), mode = "create"),
    "already exists",
    class = "icebergr_already_exists"
  )
  expect_error(
    icebergr_write(catalog, "db.other", data.frame(id = 4L), mode = "append"),
    "does not exist",
    class = "icebergr_not_found"
  )
  expect_warning(icebergr_write(catalog, "db.events", data.frame(id = 5L), sort_by = "id"), "had no effect")
})

test_that("compression follows the table's property unless one is given", {
  catalog <- local_directory_catalog()
  # Repetitive enough that compression clearly matters.
  data <- data.frame(s = rep(strrep("iceberg ", 50), 2000))
  plain <- icebergr_write(catalog, "db.plain", data, properties = c("write.parquet.compression-codec" = "uncompressed"))
  packed <- icebergr_write(catalog, "db.packed", data)
  size <- function(tbl) sum(icebergr_files(tbl)$file_size_in_bytes)
  expect_gt(size(plain), size(packed))
  # An explicit argument wins for that append.
  plain <- icebergr_append(plain, data, compression = "zstd")
  sizes <- icebergr_files(plain)$file_size_in_bytes
  expect_gt(max(sizes), min(sizes))
  expect_error(icebergr_append(plain, data, compression = "brotli"), "must be NULL")
})

test_that("the table's data path is where its files go", {
  catalog <- local_directory_catalog()
  elsewhere <- file.path(withr::local_tempdir(), "data")
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", data.frame(id = 1L),
    properties = c("write.data.path" = icebergr:::as_iceberg_location(elsewhere))
  )
  tbl <- icebergr_append(tbl, data.frame(id = 1:3))
  expect_true(startsWith(icebergr_files(tbl)$file_path, icebergr:::as_iceberg_location(elsewhere)))
})

test_that("a stream of several batches is written as it arrives", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 0L))
  batches <- lapply(1:5, function(i) nanoarrow::as_nanoarrow_array(data.frame(id = (i * 10L) + 1:3)))
  stream <- nanoarrow::basic_array_stream(batches)
  tbl <- icebergr_append(tbl, stream)
  expect_equal(icebergr_count(tbl), 16)
})

test_that("a failure in a later batch leaves no data files behind", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 0L))
  before <- parquet_files(catalog)
  # Doubles bound for an int column: the first two batches cast cleanly and are
  # written; 3e9 does not fit, and the third batch's cast refuses it.
  batch <- function(x) nanoarrow::as_nanoarrow_array(data.frame(id = x))
  stream <- nanoarrow::basic_array_stream(list(batch(c(1, 2, 3)), batch(c(4, 5, 6)), batch(3e9)))
  expect_error(icebergr_append(tbl, stream), "\"id\" is int in the table, which cannot hold 3000000000 (row 7)", fixed = TRUE)
  expect_equal(parquet_files(catalog), before)
  expect_equal(nrow(icebergr_snapshots(icebergr_reload(tbl))), 1L)
})

test_that("a commit that fails removes the data files it wrote", {
  skip_on_os("windows")
  skip_on_cran()
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 0L))
  before <- parquet_files(catalog)
  # The data directory stays writable and the metadata directory does not, so
  # the data files are written and the commit, which writes its manifests and
  # metadata there, fails after them.
  meta <- file.path(catalog$warehouse, "db", "t", "metadata")
  Sys.chmod(meta, "0555")
  withr::defer(Sys.chmod(meta, "0755"))
  if (file.access(meta, 2) == 0) skip("permissions are not enforced here (running as root?)")
  expect_error(icebergr_append(tbl, data.frame(id = 1:3)))
  expect_equal(parquet_files(catalog), before)
})

test_that("evolve adds new columns as optional, in the commit that adds the rows", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  expect_error(icebergr_append(tbl, data.frame(id = 2L, note = "x")), "evolve = TRUE")
  before <- nrow(icebergr_metadata_log(tbl))
  tbl <- icebergr_append(tbl, data.frame(id = 2L, note = "x"), evolve = TRUE)
  expect_equal(nrow(icebergr_metadata_log(tbl)), before + 1L)
  expect_equal(icebergr_schema(tbl)$name, c("id", "note"))
  got <- icebergr_collect(tbl)
  expect_equal(got$note[order(got$id)], c(NA, "x"))
  # The new snapshot has the new columns, and the one before does not.
  history <- icebergr_snapshots(tbl)$snapshot_id
  expect_equal(icebergr_schema(tbl, history[[2]])$name, c("id", "note"))
  expect_equal(icebergr_schema(tbl, history[[1]])$name, "id")
})

test_that("an append that fails or has no rows leaves the columns as they were", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  files <- list.files(catalog$warehouse, recursive = TRUE)
  expect_error(icebergr_append(tbl, data.frame(id = 3e9, note = "x"), evolve = TRUE), "cannot hold 3000000000")
  expect_error(icebergr_append(tbl, data.frame(note = "x"), evolve = TRUE), "missing column \"id\"")
  expect_error(icebergr_append(tbl, data.frame(id = 2L, `_pos` = 1, check.names = FALSE), evolve = TRUE), "_pos")
  expect_warning(
    same <- icebergr_append(tbl, data.frame(id = integer(), note = character()), evolve = TRUE),
    "no rows",
    class = "icebergr_no_rows"
  )
  expect_identical(same, tbl)
  expect_equal(list.files(catalog$warehouse, recursive = TRUE), files)
  expect_equal(icebergr_schema(icebergr_reload(tbl))$name, "id")
})

test_that("evolve takes the table as it is by then, and the other columns as they were opened", {
  catalog <- local_directory_catalog()
  opened <- icebergr_write(catalog, "db.t", data.frame(id = 1L, a = "x"))
  now <- icebergr_update_schema(opened, add = data.frame(b = double(), c = integer()), rename = c(z = "a"))
  # `b` is there by now, `c` is not in the data, and `a` is called z.
  tbl <- icebergr_append(opened, data.frame(id = 2L, a = "y", b = 1L, d = TRUE), evolve = TRUE)
  expect_equal(icebergr_schema(tbl)$name, c("id", "z", "b", "c", "d"))
  got <- icebergr_collect(icebergr_scan(tbl, filter = id == 2L))
  expect_equal(as.data.frame(got), data.frame(id = 2L, z = "y", b = 1, c = NA_integer_, d = TRUE))
  # A new column whose name one of the table's has by now cannot be told from that.
  icebergr_update_schema(tbl, rename = c(new = "z"))
  expect_error(
    icebergr_append(tbl, data.frame(id = 3L, z = "y", b = 1, c = 1L, d = TRUE, new = 1), evolve = TRUE),
    "changed the table's columns",
    class = "icebergr_concurrent_commit"
  )
})

test_that("a table that icebergr_write() makes is gone again when its rows cannot be added", {
  for (catalog in list(local_directory_catalog(), local_catalog())) {
    expect_error(icebergr_write(catalog, "db.t", data.frame(day = as.Date(Inf))), "infinite date")
    expect_error(
      icebergr_write(catalog, "db.t", data.frame(id = c("1", "x")), types = c(id = "int")), "cannot hold"
    )
    expect_false(icebergr_table_exists(catalog, "db.t"))
    expect_equal(list.files(catalog$warehouse, "[.]", recursive = TRUE), character())
    # So the same call can be made again.
    tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2), mode = "create")
    expect_error(icebergr_write(catalog, "db.t", data.frame(id = 3e9)), "cannot hold")
    expect_equal(nrow(icebergr_collect(icebergr_table(catalog, "db.t"))), 2L)
  }
})

test_that("a table that icebergr_write() makes stays when it may have the rows", {
  catalog <- local_directory_catalog()
  testthat::local_mocked_bindings(
    rs_table_append = function(...) abort("No answer.", class = c("icebergr_commit_unknown", "icebergr_error"))
  )
  expect_error(icebergr_write(catalog, "db.t", data.frame(id = 1L)), "No answer", class = "icebergr_commit_unknown")
  expect_true(icebergr_table_exists(catalog, "db.t"))
})

test_that("a namespace or a table that another process makes meanwhile is as good", {
  catalog <- local_directory_catalog()
  first <- icebergr_write(catalog, c("a", "b", "t"), data.frame(id = 1:2))
  # It asks what is there, and only then has the other one made it.
  local_mocked_bindings(
    rs_namespace_exists = function(...) FALSE,
    rs_table_exists = function(...) FALSE
  )
  expect_equal(icebergr_count(icebergr_write(catalog, c("a", "b", "u"), data.frame(id = 1:3))), 3)
  expect_equal(icebergr_count(icebergr_write(catalog, c("a", "b", "t"), data.frame(id = 3L))), 3)
  # A stream can be read only once.
  stream <- nanoarrow::as_nanoarrow_array_stream(data.frame(id = 4:5))
  expect_equal(icebergr_count(icebergr_write(catalog, c("a", "b", "t"), stream)), 5)
  expect_warning(
    icebergr_write(catalog, c("a", "b", "t"), data.frame(id = 6L), partition_by = "id"),
    "already exists, so `partition_by` had no effect"
  )
  expect_message(
    tbl <- icebergr_write(catalog, c("a", "b", "t"), data.frame(id = 7L), mode = "overwrite"),
    "Replaced 6 rows with 1"
  )
  expect_error(
    icebergr_write(catalog, c("a", "b", "t"), data.frame(id = 8L), mode = "create"),
    "already exists",
    class = "icebergr_already_exists"
  )
  expect_equal(icebergr_collect(icebergr_reload(tbl))$id, 7L)
  # Who asks for the namespace itself is told that it is there.
  expect_error(icebergr_create_namespace(catalog, c("a", "b")), "already exists", class = "icebergr_already_exists")
  expect_no_error(icebergr_create_namespace(catalog, c("a", "c")))
})

test_that("each snapshot records which engine wrote it, unless told otherwise", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  summary <- icebergr_snapshots(tbl)$summary[[1]]
  expect_match(summary, '"engine-name":"icebergr"', fixed = TRUE)
  expect_match(summary, paste0('"engine-version":"', packageVersion("icebergr"), '"'), fixed = TRUE)
  tbl <- icebergr_append(tbl, data.frame(id = 2L), properties = c("engine-name" = "my-pipeline"))
  expect_match(icebergr_snapshots(tbl)$summary[[2]], '"engine-name":"my-pipeline"', fixed = TRUE)
})

# A table in format 1, which leaves an upgrade something to do, and what another
# process's commit of version `at` looks like from here: a file for it that this
# catalog has never loaded.
memory_table <- function(env = parent.frame()) {
  catalog <- local_namespace(env = env)
  data <- data.frame(id = 1:3)
  tbl <- icebergr_append(icebergr_create_table(catalog, "db.t", data, format_version = 1), data)
  tbl <- icebergr_append(icebergr_create_branch(tbl, "old"), data)
  meta <- dirname(tbl$metadata_location)
  list(
    tbl = tbl,
    another_commits = function(at) {
      newest <- list.files(meta, "metadata[.]json$", full.names = TRUE)
      newest <- newest[which.max(icebergr:::metadata_file_version(newest))]
      file.copy(newest, file.path(meta, sprintf("%05d-3f2504e0-4f89-41d3-9a0c-0305e82c3301.metadata.json", at)))
    },
    version = icebergr:::metadata_file_version(tbl$metadata_location),
    files = function() list.files(dirname(meta), recursive = TRUE)
  )
}

test_that("a memory catalog refuses every change on top of another process's version", {
  changes <- table_changes(data.frame(id = 4L))
  for (name in names(changes)) {
    on <- memory_table()
    on$another_commits(at = on$version + 1)
    before <- on$files()
    expect_error(changes[[name]](on$tbl), "use a `directory` catalog",
      class = "icebergr_concurrent_commit", info = name
    )
    expect_equal(on$files(), before)
  }
})

test_that("a memory catalog reports a version that two processes made, whatever the change", {
  bindings <- c(
    append = "rs_table_append", evolve = "rs_table_append", delete = "rs_table_delete",
    overwrite = "rs_table_overwrite", upsert = "rs_table_upsert", add_files = "rs_table_add_files",
    compact = "rs_table_compact",
    fast_forward = "rs_fast_forward", properties = "rs_update_properties",
    schema = "rs_update_schema", partitions = "rs_update_partitions",
    sort_order = "rs_replace_sort_order", tag = "rs_set_ref", rollback = "rs_rollback",
    expire = "rs_expire_snapshots", upgrade = "rs_upgrade_format"
  )
  changes <- table_changes(data.frame(id = 4L))
  expect_setequal(names(bindings), names(changes))
  for (name in names(changes)) {
    on <- memory_table()
    local({
      commit <- getFromNamespace(bindings[[name]], "icebergr")
      meanwhile <- function(...) {
        ptr <- commit(...)
        on$another_commits(at = on$version + 1)
        ptr
      }
      do.call(testthat::local_mocked_bindings, c(
        stats::setNames(list(meanwhile), bindings[[name]]),
        list(.package = "icebergr", .env = environment())
      ))
      expect_error(changes[[name]](on$tbl), "the table has forked",
        class = "icebergr_concurrent_commit", info = name
      )
    })
  }
})

test_that("handles on one memory catalog do not trip the concurrent-commit check", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))
  stale <- icebergr_table(catalog, "db.events")
  tbl <- icebergr_append(tbl, data.frame(id = 2L))
  stale <- icebergr_append(stale, data.frame(id = 3L))
  expect_equal(sort(icebergr_collect(stale)$id), 1:3)
})

test_that("register_table picks the newest metadata file from a directory", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  # Modification times say nothing about versions; make them lie.
  meta <- dirname(tbl$metadata_location)
  files <- list.files(meta, "metadata[.]json$", full.names = TRUE)
  Sys.setFileTime(files, Sys.time() - seq_along(files) * 3600)

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")
  again <- icebergr_register_table(reopened, "db.events", file.path(warehouse, "db", "events"))
  expect_equal(icebergr_count(again), 4)
  expect_equal(basename(again$metadata_location), basename(tbl$metadata_location))
})

test_that("registering an old version warns that an append would fork it", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  meta <- dirname(tbl$metadata_location)
  oldest <- list.files(meta, "^00000-.*metadata[.]json$", full.names = TRUE)
  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")
  expect_warning(icebergr_register_table(reopened, "db.events", oldest), "fork")
})

test_that("a forked metadata directory is refused on registration", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  meta <- dirname(tbl$metadata_location)
  v <- icebergr:::metadata_file_version(tbl$metadata_location)
  file.copy(tbl$metadata_location, file.path(meta, sprintf("%05d-3f2504e0-4f89-41d3-9a0c-0305e82c3301.metadata.json", v)))
  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, "db")
  expect_error(icebergr_register_table(reopened, "db.events", meta), "forked")
})

test_that("evolve adds the columns of a stream as well", {
  catalog <- local_directory_catalog()
  by_id <- function(tbl) {
    got <- icebergr_collect(tbl)
    got[order(got$id), ]
  }
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2))
  more <- data.frame(id = 3:4, z = c(0.5, NA), s = c("a", "b"))
  tbl <- icebergr_append(tbl, nanoarrow::as_nanoarrow_array_stream(more), evolve = TRUE)
  got <- by_id(tbl)
  expect_equal(got$z, c(NA, NA, 0.5, NA))
  expect_equal(got$s, c(NA, NA, "a", "b"))

  # From a scan, whose column may be required in its own table and cannot be here.
  last <- data.frame(id = 5L, z = 1, s = "c", w = 1.5)
  from <- icebergr_append(icebergr_create_table(catalog, "db.from", last, required = "w"), last)
  tbl <- icebergr_append(tbl, nanoarrow::as_nanoarrow_array_stream(icebergr_scan(from)), evolve = TRUE)
  expect_equal(by_id(tbl)$w, c(NA, NA, NA, NA, 1.5))
  expect_false(any(icebergr_schema(tbl)$required))
})

test_that("a struct column is optional, and can be added", {
  catalog <- local_directory_catalog()
  d <- tibble::tibble(id = 1:2, place = tibble::tibble(lat = c(1.5, NA), tags = list("a", c("b", "c"))))
  tbl <- icebergr_write(catalog, "db.t", d["id"])
  tbl <- icebergr_append(tbl, d, evolve = TRUE)
  expect_equal(icebergr_schema(tbl)$type, c("int", "struct<lat: double, tags: list<string>>"))
  expect_false(any(icebergr_schema(tbl)$required))
  got <- icebergr_collect(tbl)
  expect_equal(sort(got$id), c(1L, 1L, 2L, 2L))
  expect_equal(got$place$lat[!is.na(got$place$lat)], 1.5)
  expect_setequal(lapply(got$place$tags, identity), list("a", c("b", "c"), NULL))

  tbl <- icebergr_update_schema(tbl, add = tibble::tibble(more = tibble::tibble(x = 1L)))
  expect_equal(icebergr_schema(tbl)$type[[3L]], "struct<x: int>")
  expect_equal(nrow(icebergr_collect(tbl)), 4L)
})

test_that("a table made of no rows is made without a warning, and an append of none has one", {
  catalog <- local_directory_catalog()
  none <- data.frame(id = integer(), s = character())
  expect_no_warning(tbl <- icebergr_write(catalog, "db.t", none))
  expect_equal(nrow(icebergr_collect(tbl)), 0L)
  expect_equal(nrow(icebergr_snapshots(tbl)), 0L)
  expect_warning(icebergr_write(catalog, "db.t", none), "no rows", class = "icebergr_no_rows")
  expect_warning(icebergr_append(tbl, none), "no rows", class = "icebergr_no_rows")
})

test_that("the table's settings for Parquet files and column metrics are followed", {
  catalog <- local_directory_catalog()
  data <- data.frame(id = seq_len(20000), s = sprintf("%05d", seq_len(20000)), x = as.double(1:20000))
  tbl <- icebergr_write(catalog, "db.small", data, properties = c(
    "write.parquet.row-group-size-bytes" = "65536",
    "write.metadata.metrics.default" = "none",
    "write.metadata.metrics.column.id" = "full",
    "write.metadata.metrics.column.s" = "counts"
  ))
  expect_equal(icebergr_count(tbl), 20000)
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = id == 12345L))$s, "12345")
  stats <- icebergr_files(tbl)$column_stats[[1L]]
  row <- function(column) stats[match(column, stats$column), ]
  expect_equal(row("id")$upper_bound, "20000")
  expect_true(is.na(row("s")$upper_bound))
  expect_equal(row("s")$value_count, 20000)
  expect_true(is.na(row("x")$value_count))

  # tests/engines looks at the row groups themselves.
  plain <- icebergr_write(catalog, "db.plain", data)
  expect_false(icebergr_files(tbl)$file_size_in_bytes == icebergr_files(plain)$file_size_in_bytes)
})
