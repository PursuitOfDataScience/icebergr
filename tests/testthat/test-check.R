# icebergr_check(): tables that are whole, and every way there is to break one.

# A partitioned table of two appends in a directory catalog, and where its files are.
breakable_table <- function(env = parent.frame(), properties = character()) {
  catalog <- local_directory_catalog(env = env)
  data <- data.frame(id = 1:4, g = c("a", "b", "a", "b"))
  tbl <- icebergr_write(catalog, "db.t", data, partition_by = "g", properties = properties)
  tbl <- icebergr_append(tbl, data.frame(id = 5:6, g = "a"))
  list(
    catalog = catalog, table = tbl, ids = icebergr_snapshots(tbl)$snapshot_id,
    metadata = function(...) file.path(catalog$warehouse, "db", "t", "metadata", ...)
  )
}

# Put other bytes of the same length in the place of `from`, which is in the file once.
patch_bytes <- function(path, from, to) {
  bytes <- readBin(path, "raw", file.size(path))
  from <- charToRaw(from)
  at <- grepRaw(from, bytes, fixed = TRUE, all = TRUE)
  stopifnot(length(at) == 1L, length(from) == nchar(to, "bytes"))
  bytes[at + seq_along(from) - 1L] <- charToRaw(to)
  writeBin(bytes, path)
}

test_that("a table that is whole has no problems", {
  tbl <- local_fixture_table(rows = 10L)
  none <- icebergr_check(tbl)
  expect_equal(nrow(none), 0L)
  expect_named(none, c("problem", "content", "file", "detail", "current", "snapshots"))
  expect_equal(nrow(icebergr_check(tbl$catalog, "db.events")), 0L)

  on <- breakable_table()
  tbl <- icebergr_update_schema(on$table, add = data.frame(x = double()), drop = "id")
  tbl <- icebergr_append(tbl, data.frame(g = "c", x = 1))
  tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = on$ids[[1L]])
  expect_equal(icebergr_check(tbl), none)
  expect_equal(icebergr_check(on$catalog, "db.t"), none)
  # A handle from before all that is of a table that was whole, too.
  expect_equal(icebergr_check(on$table), none)
  empty <- icebergr_create_table(on$catalog, "db.empty", data.frame(id = 1L))
  expect_equal(icebergr_check(empty), none)
})

test_that("a missing data file is found, with the snapshots that need it", {
  on <- breakable_table()
  files <- icebergr_files(on$table)
  newest <- files$file_path[files$added_snapshot_id == on$ids[[2L]]]
  unlink(newest)
  got <- icebergr_check(on$table)
  expect_equal(got$problem, "missing")
  expect_equal(got$content, "data")
  expect_equal(got$file, newest)
  expect_equal(got$detail, "It has 2 rows of the table.")
  expect_true(got$current)
  expect_equal(got$snapshots, list(on$ids[[2L]]))
  # Which leaves one snapshot to read.
  whole <- setdiff(on$ids, unlist(got$snapshots))
  expect_equal(nrow(icebergr_collect(icebergr_scan(on$table, snapshot_id = whole))), 4L)

  # One that only a snapshot of the past needs.
  on <- breakable_table()
  unlink(file.path(on$catalog$warehouse, "db", "t", "data"), recursive = TRUE)
  got <- icebergr_check(on$table)
  expect_equal(got$problem, rep("missing", 3L))
  expect_setequal(lengths(got$snapshots), c(1L, 2L, 2L))
})

test_that("a file that was cut off is found", {
  on <- breakable_table()
  file <- icebergr_files(on$table)$file_path[[1L]]
  size <- file.size(file)
  writeBin(readBin(file, "raw", size - 10), file)
  got <- icebergr_check(on$table)
  expect_equal(got$problem, "wrong size")
  expect_equal(got$detail, paste0("It has ", size - 10, " bytes, and the table says ", size, "."))
})

test_that("a manifest that is missing or damaged is found, and a manifest list", {
  for (what in c("manifest", "manifest list")) {
    for (how in c("missing", "unreadable")) {
      on <- breakable_table()
      file <- if (what == "manifest") {
        manifests <- icebergr_manifests(on$table)
        manifests$manifest_path[manifests$added_snapshot_id == on$ids[[1L]]]
      } else {
        icebergr_snapshots(on$table)$manifest_list[[2L]]
      }
      if (how == "missing") unlink(file) else writeBin(raw(file.size(file)), file)
      # A handle has read them before, and does not read them again.
      got <- icebergr_check(on$catalog, "db.t")
      expect_equal(got$problem, how, info = paste(what, how))
      expect_equal(got$content, what)
      expect_equal(got$file, file)
      expect_true(got$current)
      expect_equal(got$snapshots, list(if (what == "manifest") on$ids else on$ids[[2L]]))
    }
  }
  expect_match(got$detail, "avro", ignore.case = TRUE)
})

test_that("a damaged metadata file is found, and what is left without it", {
  on <- breakable_table()
  newest <- on$metadata("v3.metadata.json")
  writeBin(readBin(newest, "raw", 100), newest)
  expect_error(icebergr_table(on$catalog, "db.t"))
  got <- icebergr_check(on$catalog, "db.t")
  expect_equal(got$problem, "unreadable")
  expect_equal(got$content, "metadata")
  expect_equal(basename(got$file), "v3.metadata.json")
  expect_true(got$current)
  # An open handle finds it as well.
  expect_equal(icebergr_check(on$table), got)

  # The way back that the help page describes.
  unlink(got$file)
  got <- icebergr_check(on$catalog, "db.t")
  expect_equal(got$problem, "outdated")
  expect_match(got$detail, "names version \"3\", and the newest is 2", fixed = TRUE)
  tbl <- icebergr_table(on$catalog, "db.t")
  expect_equal(nrow(icebergr_collect(tbl)), 4L)
  tbl <- icebergr_append(tbl, data.frame(id = 9L, g = "a"))
  expect_equal(nrow(icebergr_check(tbl)), 0L)
})

test_that("a fork is found, whether the table opens or not", {
  on <- breakable_table()
  other <- on$metadata(metadata_file_name(3L))
  file.copy(on$metadata("v3.metadata.json"), other)
  expect_error(icebergr_table(on$catalog, "db.t"), "fork")
  got <- icebergr_check(on$catalog, "db.t")
  expect_equal(got$problem, c("forked", "forked"))
  expect_equal(got$current, c(TRUE, TRUE))
  expect_setequal(basename(got$file), basename(c(other, on$metadata("v3.metadata.json"))))
  expect_match(got$detail, "does not open", all = TRUE)

  # The table can go on from one of them, and the other one's change is still lost.
  unlink(other)
  tbl <- icebergr_append(on$table, data.frame(id = 9L, g = "a"))
  file.copy(on$metadata("v2.metadata.json"), other)
  got <- icebergr_check(tbl)
  expect_equal(got$problem, "forked")
  expect_equal(basename(got$file), basename(other))
  expect_match(got$detail, "v3.metadata.json is version 3 too", fixed = TRUE)
  expect_false(got$current)
})

test_that("what a killed write left behind is found once it is old", {
  on <- breakable_table()
  file <- on$metadata(".icebergr-0d9e2f0c.tmp")
  writeLines("{", file)
  expect_equal(nrow(icebergr_check(on$table)), 0L)
  Sys.setFileTime(file, Sys.time() - 2 * 3600)
  got <- icebergr_check(on$table)
  expect_equal(got$problem, "left behind")
  expect_equal(basename(got$file), basename(file))
  expect_false(got$current)
})

test_that("bounds that leave out values are found", {
  # The bounds of one table and the file of another, whose long text sorts behind them. An
  # append of long and short text with 0.3.0 left a table with bounds as wrong as these.
  catalog <- local_directory_catalog()
  long <- c("z", "~")
  tables <- lapply(1:2, function(i) {
    data <- data.frame(id = 1:3000, x = rep(c("m", strrep(long[[i]], 100)), c(1000, 2000)))
    icebergr_write(catalog, paste0("db.t", i), data,
      properties = c("write.parquet.row-group-size-bytes" = "2000")
    )
  })
  files <- vapply(tables, function(tbl) icebergr_files(tbl)$file_path, "")
  expect_equal(nrow(icebergr_check(tables[[1L]])), 0L)
  expect_equal(nrow(icebergr_check(tables[[2L]])), 0L)
  stopifnot(file.size(files[[1L]]) == file.size(files[[2L]]))
  file.copy(files[[2L]], files[[1L]], overwrite = TRUE)
  got <- icebergr_check(tables[[1L]])
  expect_equal(got$problem, "wrong bounds")
  expect_match(got$detail, "values of \"x\"")
  # Which is what they do.
  hidden <- strrep("~", 100)
  expect_equal(icebergr_count(icebergr_scan(tables[[1L]], filter = x == !!hidden)), 0)
  expect_equal(sum(icebergr_collect(tables[[1L]])$x == hidden), 2000)
})

test_that("a name that other engines cannot read is found", {
  # As 0.3.0 wrote it.
  catalog <- local_directory_catalog()
  data <- data.frame(id = 1:4, Petal.Width = c(0.1, 0.2, 0.1, 0.2))
  tbl <- icebergr_write(catalog, "db.t", data,
    partition_by = c(Petal.Width = "Petal.Width")
  )
  expect_equal(nrow(icebergr_check(tbl)), 0L)
  patch_bytes(icebergr_manifests(tbl)$manifest_path, "Petal_x2EWidth", "Petal.x2EWidth")
  got <- icebergr_check(catalog, "db.t")
  expect_equal(got$problem, "invalid name")
  expect_match(got$detail, "Petal.x2EWidth", fixed = TRUE)
  expect_equal(sort(icebergr_collect(icebergr_table(catalog, "db.t"))$id), 1:4)
})

test_that("icebergr_check() says what it needs", {
  on <- breakable_table()
  expect_error(icebergr_check(on$catalog), "name of the table to check in `table`")
  expect_error(icebergr_check(on$table, "db.t"), "`table` goes with a catalog")
  expect_error(icebergr_check("db.t"), "`x` must be a table")
  expect_error(icebergr_check(on$catalog, "db.none"), class = "icebergr_not_found")
})
