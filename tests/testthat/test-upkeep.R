# Deleting files that nothing needs: with an expiry, and by looking for them.

# A table with four snapshots, of which the last is the only one to have the rows as they are.
local_changed <- function(..., env = parent.frame()) {
  data <- data.frame(id = 1:6, side = rep(c("a", "b"), 3))
  tbl <- icebergr_write(local_directory_catalog(env), "db.t", data, ...)
  tbl <- icebergr_append(tbl, data.frame(id = 7:8, side = "a"))
  tbl <- suppressMessages(icebergr_delete(tbl, side == "b"))
  suppressMessages(icebergr_overwrite(tbl, data.frame(id = 9L, side = "c"), where = id < 4))
}

test_that("an expiry can delete the files that only the expired snapshots needed", {
  for (version in 1:2) {
    for (by in list(NULL, "side")) {
      tbl <- local_changed(format_version = version, partition_by = by)
      rows <- icebergr_collect(tbl)
      before <- files_in(tbl)
      told <- expect_message(tbl <- expire_all(tbl), "^Expired 3 snapshots and deleted [0-9]+ files",
        class = "icebergr_files_deleted"
      )
      expect_equal(told$snapshots, 3)
      gone <- setdiff(before, files_in(tbl))
      expect_equal(told$files, length(gone))
      expect_true(any(grepl("^data/", gone)))
      expect_true(any(grepl("^metadata/snap-", gone)))
      expect_equal(files_in(tbl), needed_by(tbl))
      expect_equal(icebergr_collect(tbl), rows)
      expect_equal(nrow(icebergr_check(tbl)), 0)
      # Nothing is left for anybody else to find.
      expect_message(found <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 1), "No file")
      expect_equal(nrow(found), 0)
    }
  }
})

test_that("the size that is told is what the files took", {
  tbl <- local_changed()
  at <- summary(tbl)$location
  before <- files_in(tbl)
  size <- file.size(file.path(at, before))
  told <- expect_message(tbl <- expire_all(tbl), class = "icebergr_files_deleted")
  expect_equal(told$bytes, sum(size[!before %in% files_in(tbl)]))
})

test_that("an expiry leaves the files alone unless it is asked to delete them", {
  tbl <- local_changed()
  before <- files_in(tbl)
  expect_silent(tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1))
  expect_equal(nrow(icebergr_snapshots(tbl)), 1)
  expect_setequal(intersect(files_in(tbl), before), before)
  expect_error(icebergr_expire_snapshots(tbl, delete_files = NA), "`delete_files` must be TRUE or FALSE")
  expect_message(expire_all(tbl), "No snapshot was to expire", class = "icebergr_files_deleted")
})

test_that("what a tag or a branch needs stays", {
  tbl <- local_changed()
  ids <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_create_tag(tbl, "first", ids[[1]])
  tbl <- icebergr_create_branch(tbl, "side", ids[[2]])
  tbl <- icebergr_append(tbl, data.frame(id = 100L, side = "z"), branch = "side")
  first <- icebergr_collect(icebergr_scan(tbl, ref = "first"))
  side <- icebergr_collect(icebergr_scan(tbl, ref = "side"))
  suppressMessages(tbl <- expire_all(tbl))
  expect_setequal(icebergr_snapshots(tbl)$snapshot_id, icebergr_refs(tbl)$snapshot_id)
  expect_equal(icebergr_collect(icebergr_scan(tbl, ref = "first")), first)
  expect_equal(icebergr_collect(icebergr_scan(tbl, ref = "side")), side)
  expect_equal(files_in(tbl), needed_by(tbl))
})

test_that("snapshots that others have added in the meantime go with their files", {
  tbl <- local_changed()
  now <- icebergr_append(icebergr_table(tbl$catalog, "db.t"), data.frame(id = 10L, side = "d"))
  now <- suppressMessages(icebergr_delete(now, id == 10))
  # The older handle knows nothing of the row that came and went.
  told <- expect_message(tbl <- expire_all(tbl), class = "icebergr_files_deleted")
  expect_equal(told$snapshots, 5)
  expect_equal(files_in(tbl), needed_by(tbl))
  expect_equal(icebergr_collect(tbl), icebergr_collect(now))
})

test_that("no file goes if it is not certain which ones are needed", {
  tbl <- local_changed(partition_by = "side")
  manifest <- icebergr_manifests(tbl)$manifest_path[[1]]
  away <- paste0(manifest, ".away")
  file.rename(manifest, away)
  before <- files_in(tbl)
  told <- expect_warning(after <- expire_all(tbl), "none was deleted", class = "icebergr_files_left")
  expect_match(conditionMessage(told), "icebergr_remove_orphans()", fixed = TRUE)
  # The snapshots are gone all the same, and the new handle is there.
  expect_equal(nrow(icebergr_snapshots(after)), 1)
  expect_setequal(intersect(files_in(after), before), before)
  expect_error(sweep_all(after), "which files the table needs, so none was deleted")
  expect_setequal(intersect(files_in(after), before), before)
  file.rename(away, manifest)
  suppressMessages(gone <- sweep_all(after))
  expect_true(all(gone$deleted))
  expect_equal(files_in(after), needed_by(after))
})

test_that("a damaged file of an expired snapshot does not keep the others", {
  tbl <- local_changed()
  list <- icebergr_snapshots(tbl)$manifest_list[[3]]
  writeLines("no list", list)
  suppressMessages(told <- expect_warning(tbl <- expire_all(tbl), "1 file that lists", class = "icebergr_files_left"))
  expect_equal(basename(told$files), basename(list))
  # What only that one named is left over, and can be found.
  left <- setdiff(files_in(tbl), needed_by(tbl))
  expect_match(left, "^(data|metadata)/")
  suppressMessages(found <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 1))
  expect_setequal(basename(found$file_path), basename(left))
  suppressMessages(sweep_all(tbl))
  expect_equal(files_in(tbl), needed_by(tbl))
})

test_that("a file that cannot be deleted is a warning", {
  skip_on_os("windows")
  tbl <- local_changed()
  data <- file.path(summary(tbl)$location, "data")
  Sys.chmod(data, "0555")
  withr::defer(Sys.chmod(data, "0755"))
  skip_if(file.access(data, 2) == 0, "this user may write everywhere")
  suppressMessages(told <- expect_warning(tbl <- expire_all(tbl), "could not be deleted", class = "icebergr_files_left"))
  expect_true(all(file.exists(told$files)))
  expect_equal(dirname(told$files), rep(data, length(told$files)))
  suppressMessages(told <- expect_warning(got <- sweep_all(tbl), "could not be deleted", class = "icebergr_files_left"))
  expect_equal(got$file_path[!got$deleted], told$files)
  Sys.chmod(data, "0755")
  suppressMessages(sweep_all(tbl))
  expect_equal(files_in(tbl), needed_by(tbl))
})

test_that("only old files that no snapshot needs are found", {
  tbl <- local_changed(partition_by = c(`_side` = "side"))
  rows <- icebergr_collect(tbl)
  at <- summary(tbl)$location
  put <- function(path) {
    path <- file.path(at, path)
    dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
    writeLines("x", path)
    path
  }
  left <- c(
    put("data/left.parquet"), put("data/_side=a/left.parquet"), put("data/deep/er/left.orc"),
    put("metadata/left.avro"), put(paste0("metadata/", metadata_file_name(1))),
    put("metadata/.icebergr-1234.tmp")
  )
  others <- c(
    put("README.md"), put("data/notes.csv"), put("data/_temporary/0/a.parquet"),
    put("data/.staging/a.parquet"), put("metadata/.left.avro.crc")
  )
  old <- Sys.time() - as.difftime(4, units = "days")
  before <- files_in(tbl)

  # They came just now, whatever time they have.
  Sys.setFileTime(left, old)
  told <- expect_message(found <- icebergr_remove_orphans(tbl), "No file from before", class = "icebergr_dry_run")
  expect_equal(nrow(found), 0)
  expect_match(conditionMessage(told), "6 files [(][0-9]+ bytes[)] that came later stay")
  expect_equal(told$files, 0)

  told <- expect_message(found <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 1),
    "No snapshot needs 6 files",
    class = "icebergr_dry_run"
  )
  expect_match(conditionMessage(told), "`dry_run = FALSE` deletes them", fixed = TRUE)
  expect_setequal(found$file_path, left)
  expect_equal(found$file_size_in_bytes, file.size(found$file_path))
  expect_equal(as.numeric(found$last_modified), rep(as.numeric(old), 6), tolerance = 1e-9)
  expect_false(any(found$deleted))
  expect_equal(files_in(tbl), before)

  expect_error(
    icebergr_remove_orphans(tbl, older_than = Sys.time() + 1, dry_run = FALSE),
    "takes `force = TRUE`"
  )
  told <- expect_message(gone <- sweep_all(tbl), "^Deleted 6 files", class = "icebergr_files_deleted")
  expect_equal(c(told$files, told$bytes), c(6, sum(found$file_size_in_bytes)))
  expect_equal(gone, within(found, deleted <- TRUE))
  expect_equal(setdiff(before, files_in(tbl)), sort(sub(paste0(at, "/"), "", left, fixed = TRUE)))
  # The checksum went with its file.
  expect_equal(file.exists(others), c(TRUE, TRUE, TRUE, TRUE, FALSE))
  expect_equal(icebergr_collect(tbl), rows)
})

test_that("metadata files that left the log are left over", {
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data.frame(id = 1L),
    properties = c("write.metadata.previous-versions-max" = "2")
  )
  for (i in 2:6) tbl <- icebergr_append(tbl, data.frame(id = i))
  suppressMessages(gone <- sweep_all(tbl))
  expect_true(all(grepl("^v[0-9]+[.]metadata[.]json$", basename(gone$file_path))))
  expect_gt(nrow(gone), 2)
  expect_equal(files_in(tbl), needed_by(tbl))
  # The next version is still the next one.
  tbl <- icebergr_append(tbl, data.frame(id = 7L))
  expect_equal(icebergr_collect(icebergr_table(tbl$catalog, "db.t"))$id, 1:7)
  expect_equal(nrow(icebergr_check(tbl$catalog, "db.t")), 0)
})

test_that("a commit deletes old metadata files if the table asks for it", {
  versions <- function(tbl) grep("metadata[.]json", files_in(tbl), value = TRUE)
  properties <- c("write.metadata.previous-versions-max" = "2", "write.metadata.delete-after-commit.enabled" = "true")
  for (codec in c("none", "gzip")) {
    data <- data.frame(id = 1:3)
    tbl <- icebergr_write(local_directory_catalog(), "db.t", data,
      properties = c(properties, "write.metadata.compression-codec" = codec)
    )
    first <- icebergr_table(tbl$catalog, "db.t")
    for (i in 1:3) tbl <- icebergr_append(tbl, data)
    # Somebody may be about to read these, or to write the version after one of them.
    expect_length(versions(tbl), 5)
    meta <- file.path(summary(tbl)$location, "metadata")
    # Checksums of Spark's, and a file that is none of Iceberg's.
    file.create(file.path(meta, c(paste0(".", basename(versions(tbl))[[1]], ".crc"), "v1.txt")))
    old <- list.files(meta, full.names = TRUE, all.files = TRUE, no.. = TRUE)
    Sys.setFileTime(old, Sys.time() - 3600)
    tbl <- icebergr_append(tbl, data)
    end <- if (codec == "gzip") ".gz.metadata.json" else ".metadata.json"
    expect_equal(versions(tbl), paste0("metadata/v", 4:6, end))
    expect_setequal(basename(icebergr_metadata_log(tbl)$metadata_file), paste0("v", 4:6, end))
    expect_equal(list.files(meta, "crc$|txt$", all.files = TRUE), "v1.txt")
    # Nothing else was as old and went, and who had the table open still has it.
    expect_equal(icebergr_count(tbl), 15)
    expect_equal(nrow(icebergr_check(tbl)), 0)
    expect_equal(nrow(icebergr_collect(first)), 3)
    expect_equal(icebergr_count(icebergr_append(first, data)), 18)

    # Without the property they stay.
    tbl <- icebergr_update_properties(tbl, unset = "write.metadata.delete-after-commit.enabled")
    Sys.setFileTime(list.files(meta, full.names = TRUE), Sys.time() - 3600)
    before <- versions(tbl)
    tbl <- icebergr_append(tbl, data)
    expect_length(setdiff(before, versions(tbl)), 0)
  }
  # The other catalogs delete the one file that has left the log, and at once.
  tbl <- icebergr_write(local_catalog(), "db.t", data.frame(id = 1:3), properties = properties)
  for (i in 1:4) tbl <- icebergr_append(tbl, data.frame(id = i))
  expect_length(versions(tbl), 3)
})

test_that("a directory with more than one table in it is left alone", {
  tbl <- local_changed()
  at <- summary(tbl)$location
  other <- icebergr_write(local_directory_catalog(), "db.o", data.frame(id = 1L))
  metadata <- readLines(other$metadata_location, warn = FALSE)
  before <- files_in(tbl)

  # One that has a directory of its own in there.
  dir.create(file.path(at, "more", "metadata"), recursive = TRUE)
  writeLines(metadata, inner <- file.path(at, "more", "metadata", "v1.metadata.json"))
  expect_error(sweep_all(tbl), "another table is in the directory of this one: .*more/metadata/v1")
  unlink(file.path(at, "more"), recursive = TRUE)

  # And one that has its files among this one's, as after a table was renamed.
  writeLines(metadata, theirs <- file.path(at, "metadata", metadata_file_name(1)))
  expect_error(sweep_all(tbl), "another table has its files in the directory of this one")
  # Also where the id is not among the first things in the file.
  id <- regmatches(metadata, regexpr("\"table-uuid\":\"[^\"]*\",", metadata))
  expect_length(id, 1)
  long <- sub(id, paste0("\"x\":\"", strrep("x", 5000), "\",", id), metadata, fixed = TRUE)
  writeLines(long, theirs)
  expect_error(sweep_all(tbl), "another table has its files in the directory of this one")
  unlink(theirs)
  expect_equal(files_in(tbl), before)
  expect_message(sweep_all(tbl), "No file")
})

test_that("a copy of a table does not delete the original's files", {
  tbl <- local_changed()
  warehouse <- tbl$catalog$warehouse
  copy <- normalizePath(withr::local_tempdir(), "/")
  file.copy(file.path(warehouse, "db"), copy, recursive = TRUE)
  there <- icebergr_table(icebergr_catalog("directory", warehouse = copy), "db.t")
  # The original goes on, and the copy does not know it.
  tbl <- icebergr_append(tbl, data.frame(id = 50L, side = "z"))
  before <- files_in(tbl)
  expect_error(sweep_all(there), "the table's metadata is in .*, and the table says that it is in ")
  expect_equal(files_in(tbl), before)

  # As above, but the metadata was told where the copy is. The files are still said to be there.
  file <- there$metadata_location
  json <- sub(paste0("\"location\":\"", warehouse), paste0("\"location\":\"", copy), readLines(file, warn = FALSE), fixed = TRUE)
  writeLines(json, file)
  there <- icebergr_table(icebergr_catalog("directory", warehouse = copy), "db.t")
  expect_equal(summary(there)$location, file.path(normalizePath(copy, "/"), "db", "t"))
  expect_error(sweep_all(there), "could be the same file")
  expect_equal(nrow(icebergr_check(tbl)), 0)
})

test_that("a table is not harmed by the way that its paths are written", {
  skip_on_os("windows")
  warehouse <- normalizePath(withr::local_tempdir(), "/")
  real <- file.path(warehouse, "real")
  dir.create(real)
  file.symlink(real, link <- file.path(warehouse, "link"))
  # icebergr itself follows the link. Others do not, as in this table's metadata.
  tbl <- icebergr_write(icebergr_catalog("directory", warehouse = real), "db.t", data.frame(id = 1:3))
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  file <- tbl$metadata_location
  json <- gsub(paste0("\"", real), paste0("\"file:", link), readLines(file, warn = FALSE), fixed = TRUE)
  expect_match(json, "\"location\":\"file:", fixed = TRUE)
  writeLines(json, file)
  tbl <- icebergr_table(icebergr_catalog("directory", warehouse = real), "db.t")
  expect_match(summary(tbl)$location, "^file:.*/link/db/t$")
  suppressMessages(gone <- sweep_all(tbl))
  expect_equal(nrow(gone), 0)
  expect_equal(icebergr_collect(tbl)$id, 1:4)
  # A file that is a link to one in the table's directory keeps that.
  data <- file.path(real, "db", "t", "data")
  one <- list.files(data, full.names = TRUE)[[1]]
  file.rename(one, moved <- file.path(data, "moved.parquet"))
  file.symlink(moved, one)
  suppressMessages(gone <- sweep_all(tbl))
  expect_equal(nrow(gone), 0)
  expect_equal(icebergr_collect(tbl)$id, 1:4)
})

test_that("a table whose files may not be collected keeps them", {
  tbl <- local_changed(properties = c("gc.enabled" = "false"))
  before <- files_in(tbl)
  expect_error(expire_all(tbl), "gc.enabled")
  expect_error(icebergr_remove_orphans(tbl), "gc.enabled = false", fixed = TRUE)
  expect_equal(files_in(tbl), before)
})

test_that("a memory catalog that does not know of another's commits deletes nothing", {
  tbl <- local_changed()
  file <- icebergr_metadata_log(tbl)$metadata_file[[1]]
  catalog <- icebergr_catalog("memory", warehouse = tbl$catalog$warehouse)
  icebergr_create_namespace(catalog, "db")
  behind <- suppressWarnings(icebergr_register_table(catalog, "db.t", file))
  before <- files_in(tbl)
  expect_error(sweep_all(behind), class = "icebergr_concurrent_commit")
  expect_equal(files_in(tbl), before)
})

test_that("arguments are checked", {
  tbl <- local_fixture_table(2)
  expect_error(icebergr_remove_orphans(tbl, older_than = 3), "`older_than` must be a single POSIXct or Date, or NULL")
  expect_error(icebergr_remove_orphans(tbl, dry_run = NA), "`dry_run` must be TRUE or FALSE")
  expect_error(icebergr_remove_orphans(tbl, force = "yes"), "`force` must be TRUE or FALSE")
  expect_message(icebergr_remove_orphans(tbl, older_than = Sys.Date() - 30, dry_run = FALSE), "No file")
})

test_that("a number of bytes is said in its unit", {
  sizes <- c(0, 1, 999, 1000, 1234567, 5e9, 7.25e15)
  expect_equal(
    vapply(sizes, size_label, ""),
    c("0 bytes", "1 byte", "999 bytes", "1.0 kB", "1.2 MB", "5.0 GB", "7.2 PB")
  )
})

test_that("a table stays whole while several processes write to it and clean up", {
  skip_on_cran()
  tbl <- local_changed()
  icebergr_update_properties(tbl, set = c(
    "commit.retry.num-retries" = "1000", "commit.retry.min-wait-ms" = "10", "commit.retry.max-wait-ms" = "100"
  ))
  said <- in_processes(4, c(
    "catalog <- icebergr_catalog('directory', warehouse = a[[1]])",
    "end <- Sys.time() + 9",
    "i <- longest <- 0",
    "while (Sys.time() < end) {",
    "  i <- i + 1",
    "  tbl <- icebergr_table(catalog, 'db.t')",
    "  from <- Sys.time()",
    "  done <- tryCatch(suppressMessages(switch(as.character(w),",
    "    '1' = icebergr_expire_snapshots(tbl, older_than = Sys.time(), delete_files = TRUE),",
    "    '2' = icebergr_remove_orphans(tbl, Sys.time() - 5, dry_run = FALSE, force = TRUE),",
    "    icebergr_append(tbl, data.frame(id = 1000L * w + i, side = 'p'))",
    "  )), icebergr_concurrent_commit = function(e) i <<- i - 1)",
    "  if (w > 2) longest <- max(longest, as.numeric(Sys.time() - from, units = 'secs'))",
    "  Sys.sleep(0.05)",
    "}",
    "cat(sprintf('%.0f %.3f', i, longest))"
  ), args = tbl$catalog$warehouse)
  expect_match(said, "^[0-9]+ [0-9.]+$")
  said <- vapply(strsplit(said, " ", fixed = TRUE), as.numeric, numeric(2))
  # The files of a write that takes longer than that look as if nobody needed them, which is
  # why `older_than` is three days unless it is given. A disk that others use can stop for a while.
  skip_if(max(said[2, ]) > 4.5, "a write took as long as a file has to be there before it may go")
  tbl <- icebergr_reload(tbl)
  expect_equal(icebergr_check(tbl)$detail, character())
  rows <- icebergr_collect(icebergr_scan(tbl, filter = side == "p"))$id
  expect_setequal(rows, c(3000 + seq_len(said[1, 3]), 4000 + seq_len(said[1, 4])))
})
