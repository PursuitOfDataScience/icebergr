# Putting small files together. test-model.R does it at random, and test-engines.R to tables whose
# rows another engine has deleted.

# A table with a file, or one in each partition, for each data frame of `parts`.
in_files <- function(parts, ..., catalog = local_directory_catalog(env = env), env = parent.frame()) {
  tbl <- icebergr_write(catalog, "db.t", parts[[1L]], ...)
  for (rows in parts[-1L]) tbl <- icebergr_append(tbl, rows)
  tbl
}

few <- lapply(1:6, function(i) data.frame(id = 10L * i + 1:3, g = c("a", "b", NA), x = c(i, NA, NaN)))

# About 7 bytes a row, whatever writes them.
numbers <- function(n) data.frame(x = withr::with_seed(n, stats::runif(n)))

# The table after a compaction, and the numbers that it says.
compacted <- function(tbl, ...) {
  numbers <- NULL
  after <- withCallingHandlers(icebergr_compact(tbl, ..., dry_run = FALSE), icebergr_compacted = function(m) {
    numbers <<- unlist(unclass(m)[c("files", "new_files", "delete_files")])
    rlang::cnd_muffle(m)
  })
  list(tbl = after, numbers = numbers)
}
plan <- function(...) suppressMessages(icebergr_compact(...))
rows_in <- function(tbl, ...) as.data.frame(icebergr_collect(icebergr_scan(tbl, ...)))
data_files <- function(tbl) sort(icebergr_files(tbl)$file_path)
on_disk <- function(tbl) sort(list.files(tbl$catalog$warehouse, recursive = TRUE))
on_this_disk <- function(path) sub("^file:(//)?", "", path)

test_that("small files are put together, and the rows stay what they are", {
  tbl <- in_files(few)
  expect_message(after <- icebergr_compact(tbl, dry_run = FALSE), "Wrote 6 files .* again, as 1 ", class = "icebergr_compacted")
  # In the order that they were in.
  expect_equal(rows_in(after), do.call(rbind, few), ignore_attr = "row.names")
  expect_equal(rows_in(after), rows_in(tbl))
  expect_equal(icebergr_files(after)$record_count, 18)

  history <- icebergr_snapshots(after)
  expect_equal(history$operation, c(rep("append", 6), "replace"))
  expect_equal(history$total_records, 3 * c(1:6, 6))
  expect_equal(rows_in(after, snapshot_id = history$snapshot_id[[3]]), do.call(rbind, few[1:3]), ignore_attr = "row.names")
  expect_equal(nrow(icebergr_manifests(after)), 1L)
  expect_equal(icebergr_check(after)$problem, character())

  # Once is enough.
  expect_message(same <- icebergr_compact(after, dry_run = FALSE), "Nothing to compact in 1 file", class = "icebergr_compacted")
  expect_identical(same, after)
  expect_equal(icebergr_reload(after)$metadata_location, after$metadata_location)

  # What was there before takes no space once its snapshots are gone.
  after <- suppressMessages(expire_all(after))
  expect_equal(files_in(after), needed_by(after))
  expect_length(parquet_files(after$catalog), 1L)
  expect_equal(rows_in(after), rows_in(tbl <- after))
})

test_that("what would be done is shown first, and nothing is", {
  tbl <- in_files(few, partition_by = "g")
  before <- on_disk(tbl)
  said <- expect_message(shown <- icebergr_compact(tbl), "would write 18 files .* again, as 3", class = "icebergr_dry_run")
  expect_match(conditionMessage(said), "Nothing was changed. `dry_run = FALSE` does it", fixed = TRUE)
  expect_equal(on_disk(tbl), before)
  expect_s3_class(shown, "tbl_df")
  files <- icebergr_files(tbl)
  expect_equal(shown$partition, c("g=a", "g=b", "g=null"))
  expect_equal(shown$data_files, c(6, 6, 6))
  expect_equal(shown$delete_files, c(0, 0, 0))
  expect_equal(shown$record_count, c(6, 6, 6))
  expect_equal(shown$file_size_in_bytes, as.vector(tapply(files$file_size_in_bytes, files$partition, sum)))
  expect_equal(shown$new_files, c(1, 1, 1))
  expect_equal(unlist(unclass(said)[c("files", "new_files", "delete_files")]), c(files = 18, new_files = 3, delete_files = 0))
  expect_equal(said$bytes, sum(files$file_size_in_bytes))

  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 18, new_files = 3, delete_files = 0))
  none <- expect_message(shown <- icebergr_compact(one$tbl), "Nothing to compact in 3 files", class = "icebergr_dry_run")
  expect_match(conditionMessage(none), "402.7 MB to 966.4 MB", fixed = TRUE)
  expect_equal(dim(shown), c(0L, 6L))
  expect_named(shown, c("partition", "data_files", "delete_files", "record_count", "file_size_in_bytes", "new_files"))
})

test_that("a table without a file has nothing to compact", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", few[[1]])
  expect_message(shown <- icebergr_compact(tbl), "Nothing to compact.", class = "icebergr_dry_run", fixed = TRUE)
  expect_equal(nrow(shown), 0L)
  expect_identical(compacted(tbl)$tbl, tbl)
  gone <- suppressMessages(icebergr_delete(icebergr_append(tbl, few[[1]]), TRUE))
  expect_identical(compacted(gone)$tbl, gone)
})

test_that("a partition is worth the work with five small files, or more than one file should have", {
  size <- c("write.target-file-size-bytes" = "12000")
  parts <- function(...) lapply(c(...), numbers)
  # A thousand are 7 kB.
  few <- in_files(parts(1000), properties = size)
  expect_equal(nrow(plan(few)), 0L)
  two <- in_files(parts(1000, 1001), properties = size)
  expect_equal(plan(two)$new_files, 1)
  one <- compacted(two)
  expect_equal(one$numbers, c(files = 2, new_files = 1, delete_files = 0))
  expect_equal(nrow(plan(one$tbl)), 0L)
  # Tiny ones do not make up for their number until there are five.
  tiny <- in_files(parts(1:4), properties = size)
  expect_equal(nrow(plan(tiny)), 0L)
  expect_equal(plan(icebergr_append(tiny, numbers(5)))$data_files, 5)
  # One of the right size stays out of it.
  with_right <- in_files(parts(2000, 1:5), properties = size)
  right <- with(icebergr_files(with_right), file_path[record_count == 2000])
  after <- compacted(with_right)
  expect_equal(after$numbers[["files"]], 5)
  expect_true(right %in% data_files(after$tbl))
  # The size that is asked for counts more than the table's.
  expect_equal(plan(with_right, target_file_size = 1e6)$data_files, 6)
})

test_that("a file that is too large is cut, in files of the right size", {
  data <- numbers(20000)
  tbl <- in_files(list(data))
  tbl <- icebergr_update_properties(tbl, set = c("write.target-file-size-bytes" = "40000"))
  n <- round(icebergr_files(tbl)$file_size_in_bytes / 40000)
  expect_gt(n, 2)
  expect_equal(plan(tbl)$new_files, n)
  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 1, new_files = n, delete_files = 0))
  expect_equal(rows_in(one$tbl), data)
  files <- icebergr_files(one$tbl)
  expect_equal(nrow(files), n)
  expect_true(all(files$file_size_in_bytes > 30000 & files$file_size_in_bytes < 72000))
  expect_equal(nrow(plan(one$tbl)), 0L)
})

test_that("each partition is on its own, and `where` and `files` say which files it is about", {
  part <- function(i, g) data.frame(id = i, g = g, stringsAsFactors = FALSE)
  tbl <- in_files(c(lapply(1:5, part, g = "a"), lapply(6:9, part, g = "b"), lapply(10:15, part, g = NA)), partition_by = "g")
  expect_equal(plan(tbl)$partition, c("g=a", "g=null"))
  expect_equal(plan(tbl, where = is.na(g))$partition, "g=null")
  expect_equal(nrow(plan(tbl, where = g == "b")), 0L)
  # By what is recorded of each file, too.
  expect_equal(nrow(plan(tbl, where = id < 5)), 0L)
  expect_equal(plan(tbl, where = id < 6)$data_files, 5)
  g <- "a"
  expect_equal(plan(tbl, where = g == !!g)$partition, "g=a")

  b <- with(icebergr_files(tbl), file_path[partition == "g=b"])
  expect_equal(plan(tbl, files = b[1:2])$data_files, 2)
  others <- setdiff(data_files(tbl), b)
  one <- compacted(tbl, files = b)
  expect_equal(one$numbers, c(files = 4, new_files = 1, delete_files = 0))
  expect_equal(intersect(data_files(one$tbl), others), others)
  expect_equal(sort(rows_in(one$tbl, filter = g == "b")$id), 6:9)
  expect_equal(sum(icebergr_files(one$tbl)$partition == "g=b"), 1)
  # A file is written again if it is named, also alone.
  again <- compacted(one$tbl, files = setdiff(data_files(one$tbl), others))
  expect_equal(again$numbers, c(files = 1, new_files = 1, delete_files = 0))
  expect_length(intersect(data_files(again$tbl), data_files(one$tbl)), 11L)
  expect_equal(nrow(plan(tbl, files = character())), 0L)

  whole <- compacted(tbl)$tbl
  expect_equal(sum(icebergr_files(whole)$partition == "g=null"), 1)
  expect_equal(sort(rows_in(whole)$id), 1:15)
  expect_equal(sort(rows_in(whole, filter = is.na(g))$id), 10:15)
  expect_equal(icebergr_check(whole)$problem, character())
})

test_that("what cannot be compacted is an error that says what to do", {
  tbl <- in_files(few)
  error <- expect_error(plan(tbl, files = "elsewhere.parquet"), "names what is no file of the table as it was opened: elsewhere")
  expect_match(conditionMessage(error), "icebergr_files() has the paths", fixed = TRUE)
  expect_equal(as.character(error$call[[1]]), "icebergr_compact")
  expect_error(plan(tbl, files = c("b", "a", data_files(tbl))), "opened: a and 1 more")
  expect_error(plan(tbl, files = 1L), "`files` must be paths")
  expect_error(plan(tbl, files = NA_character_), "`files` must be paths")
  expect_error(plan(tbl, files = "a", where = id > 1), "either `where` or `files`")
  expect_error(plan(tbl, where = nothing > 1), "neither side", class = "icebergr_unsupported_filter")
  for (size in list(512, 0, -1e9, NA_real_, Inf, "512 MB", c(1e9, 1e9))) {
    expect_error(plan(tbl, target_file_size = size), "must be a number of bytes, a million or more")
  }
  expect_error(plan(tbl, dry_run = NA), "`dry_run`")
  expect_error(plan(tbl, compression = "zip"), "`compression` must be NULL")
  expect_error(plan(tbl, conflict = "ignore"), "must be one of")
  expect_error(plan(tbl, branch = "none"), "no branch", ignore.case = TRUE)
  expect_error(icebergr_compact(tbl$catalog), "icebergr_table")
})

test_that("files from before the table was partitioned as it is now go where they belong", {
  tbl <- in_files(few[1:5])
  tbl <- icebergr_update_partitions(tbl, add = "g")
  tbl <- icebergr_append(tbl, few[[6]])
  shown <- plan(tbl)
  expect_equal(shown$partition, NA_character_)
  expect_equal(shown$data_files, 5)
  expect_equal(shown$new_files, NA_real_)
  expect_message(icebergr_compact(tbl), "each row to the partition where it belongs now")

  before <- on_disk(tbl)
  expect_error(compacted(tbl, max_partitions = 2), "more than 2 partitions")
  expect_equal(on_disk(tbl), before)
  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 5, new_files = 3, delete_files = 0))
  files <- icebergr_files(one$tbl)
  expect_equal(as.vector(table(files$partition)), c(2L, 2L, 2L))
  expect_equal(sort(rows_in(one$tbl)$id), sort(rows_in(tbl)$id))
  expect_equal(sort(rows_in(one$tbl, filter = g == "b")$id), 10L * 1:6 + 2L)
  expect_equal(icebergr_check(one$tbl)$problem, character())

  # And all go together if it is not partitioned any more.
  tbl <- icebergr_update_partitions(one$tbl, drop = "g")
  shown <- plan(tbl)
  expect_equal(shown$partition, NA_character_)
  expect_equal(shown$new_files, 1)
  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 6, new_files = 1, delete_files = 0))
  expect_equal(icebergr_files(one$tbl)$partition, NA_character_)
  expect_equal(sort(rows_in(one$tbl)$id), sort(rows_in(tbl)$id))
  # Then the column can go.
  tbl <- icebergr_update_schema(one$tbl, drop = "g")
  tbl <- compacted(tbl, files = data_files(tbl))$tbl
  expect_named(rows_in(tbl), c("id", "x"))
  expect_equal(icebergr_check(tbl)$problem, character())
})

test_that("0, -0 and NaN are partitions of their own", {
  part <- function(i) data.frame(id = i, x = c(0, -0, NaN, NA)[(i - 1L) %% 4L + 1L])
  tbl <- in_files(lapply(1:20, part), partition_by = "x", catalog = local_catalog())
  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 20, new_files = 4, delete_files = 0))
  got <- rows_in(one$tbl)
  got <- got[order(got$id), ]
  expect_equal(got, do.call(rbind, lapply(1:20, part)), ignore_attr = "row.names")
  expect_equal(1 / got$x[1:2], c(Inf, -Inf))
  expect_true(is.nan(got$x[[3]]) && is.na(got$x[[4]]) && !is.nan(got$x[[4]]))
})

test_that("rows are sorted if the table asks for it, and the files say so", {
  data <- withr::with_seed(1, data.frame(
    id = 1:6000, k = sample(c(-3.5, 0, 2, 1e9, NaN, NA), 6000, replace = TRUE),
    s = sample(c("", "a", "ab", strrep("long", 20), "\u00e9", NA), 6000, replace = TRUE), y = stats::runif(6000)
  ))
  parts <- unname(split(data, rep(1:6, each = 1000)))
  tbl <- in_files(parts, sort_by = c("s", "desc(k)"))
  order <- unique(icebergr_files(tbl)$sort_order_id)
  want <- data[order(match(data$s, c(NA, "", "a", "ab", strrep("long", 20), "\u00e9")), match(data$k, c(NaN, 1e9, 2, 0, -3.5, NA)), data$id), ]
  sorted <- compacted(tbl)$tbl
  expect_equal(icebergr_files(sorted)$sort_order_id, order)
  # Nothing is said of rows that are equal, and they stay in the order they had.
  files <- rows_in(tbl)
  want <- want[order(match(want$s, unique(want$s)), match(want$k, unique(want$k)), match(want$id, files$id)), ]
  expect_equal(rows_in(sorted), want, ignore_attr = "row.names")

  # In several files, each of them is in order.
  small <- in_files(parts, sort_by = c("s", "desc(k)"), properties = c("write.target-file-size-bytes" = "20000"))
  n <- plan(small, files = data_files(small))$new_files
  expect_gt(n, 2)
  cut <- compacted(small, files = data_files(small))$tbl
  files <- icebergr_files(cut)
  expect_equal(files$sort_order_id, rep(order, n))
  expect_equal(rows_in(cut)[order(rows_in(cut)$id), ], data, ignore_attr = "row.names")
  each <- split(rows_in(cut), rep(seq_len(n), files$record_count))
  for (rows in each) {
    expect_equal(order(match(rows$s, unique(want$s)), match(rows$k, unique(want$k))), seq_len(nrow(rows)))
  }

  # A file that is in order already is as good after it, and one that is not is put in order.
  again <- compacted(sorted, files = data_files(sorted))$tbl
  expect_equal(rows_in(again), rows_in(sorted))
  expect_equal(icebergr_files(again)$sort_order_id, order)
  other <- icebergr_update_sort_order(again, "y")
  expect_equal(nrow(plan(other)), 0L)
  other <- compacted(other, files = data_files(other))$tbl
  expect_false(icebergr_files(other)$sort_order_id == order)
  expect_equal(rows_in(other), data[order(data$y), ], ignore_attr = "row.names")

  # Rows that go to several partitions are sorted in each.
  apart <- icebergr_update_partitions(in_files(parts, sort_by = c("s", "desc(k)")), add = "bucket(3, id)")
  apart <- compacted(apart)$tbl
  expect_equal(icebergr_files(apart)$sort_order_id, rep(order, 3L))
  expect_equal(sort(rows_in(apart)$id), data$id)
  # But not if they were not all sorted together.
  apart <- in_files(parts, sort_by = c("s", "desc(k)"), properties = c("write.target-file-size-bytes" = "20000"))
  apart <- icebergr_update_partitions(apart, add = "bucket(3, id)")
  apart <- compacted(apart, files = data_files(apart))$tbl
  expect_true(all(icebergr_files(apart)$sort_order_id %in% c(NA, 0L)))
  expect_equal(sort(rows_in(apart)$id), data$id)
})

test_that("values of every type are what they were", {
  values <- edge_values()
  data <- tibble::as_tibble(lapply(values, function(x) rep(x, length.out = 65)))
  data$at <- seq_len(nrow(data))
  parts <- unname(split(data, rep(1:5, each = 13)))
  tbl <- in_files(parts)
  after <- compacted(tbl)$tbl
  expect_equal(nrow(icebergr_files(after)), 1L)
  expect_same(icebergr_collect(after), data)
  # And in the order that they have if they are written together.
  for (type in names(values)) {
    sorted <- compacted(in_files(parts, sort_by = type))$tbl
    expect_equal(nrow(icebergr_files(sorted)), 1L)
    expect_same(icebergr_collect(sorted), icebergr_collect(in_files(list(data), sort_by = type)), info = type)
  }
})

test_that("columns are those that the table has now", {
  tbl <- in_files(list(data.frame(id = 1:2, old = c("a", NA), gone = 1, n = 5:6)))
  tbl <- icebergr_update_schema(tbl, rename = c(new = "old"), drop = "gone", types = c(n = "long"), add = data.frame(more = 1.5))
  for (i in 3:6) tbl <- icebergr_append(tbl, data.frame(id = i, new = "z", n = i, more = i / 2))
  after <- compacted(tbl)$tbl
  expect_equal(nrow(icebergr_files(after)), 1L)
  expect_equal(icebergr_collect(after), icebergr_collect(tbl))
  expect_equal(icebergr_schema(after), icebergr_schema(tbl))
  expect_equal(rows_in(after)$more, c(NA, NA, 3:6 / 2))
  expect_equal(icebergr_check(after)$problem, character())
})

test_that("tables of format version 1 are compacted, and of version 3 not yet", {
  tbl <- in_files(few, format_version = 1L, partition_by = "g")
  one <- compacted(tbl)
  expect_equal(one$numbers, c(files = 18, new_files = 3, delete_files = 0))
  expect_equal(summary(one$tbl)$format_version, 1L)
  tbl <- icebergr_update_partitions(one$tbl, drop = "g")
  expect_equal(compacted(tbl, files = data_files(tbl))$numbers, c(files = 3, new_files = 1, delete_files = 0))
  expect_equal(sort(rows_in(icebergr_reload(tbl))$id), sort(rows_in(tbl)$id))

  catalog <- local_catalog()
  tbl <- in_files(few, catalog = catalog)
  file <- tbl$metadata_location
  json <- sub('"format-version":2', '"format-version":3,"next-row-id":0', paste(readLines(file, warn = FALSE), collapse = ""))
  path <- file.path(dirname(file), metadata_file_name())
  writeLines(json, path)
  other <- icebergr_catalog("memory", warehouse = catalog$warehouse)
  icebergr_create_namespace(other, "db")
  expect_error(plan(icebergr_register_table(other, "db.t", path)), "cannot compact \"t\": it has format version 3", ignore.case = TRUE)
})

test_that("how the new files are written is up to the table and the call", {
  tbl <- in_files(few, properties = c("write.parquet.compression-codec" = "gzip"))
  after <- compacted(tbl, properties = c(reason = "too many"))$tbl
  said <- icebergr_snapshots(after)$summary[[7]]
  expect_match(said, '"reason":"too many"', fixed = TRUE)
  expect_match(said, '"engine-name":"icebergr"', fixed = TRUE)
  sizes <- vapply(c("uncompressed", "zstd"), function(codec) {
    tbl <- in_files(list(data.frame(s = paste(strrep("the same again ", 20), 1:2000))))
    icebergr_files(compacted(tbl, files = data_files(tbl), compression = codec)$tbl)$file_size_in_bytes
  }, 0)
  expect_gt(sizes[[1]], 3 * sizes[[2]])
})

test_that("a branch is compacted on its own", {
  tbl <- in_files(few[1:5])
  tbl <- icebergr_create_branch(tbl, "side")
  tbl <- icebergr_append(tbl, few[[6]], branch = "side")
  one <- compacted(tbl, branch = "side")
  expect_equal(one$numbers[["files"]], 6)
  expect_equal(nrow(icebergr_files(one$tbl)), 5L)
  expect_equal(sort(rows_in(one$tbl, ref = "side")$id), sort(do.call(rbind, few)$id))
  expect_equal(sort(rows_in(one$tbl)$id), sort(do.call(rbind, few[1:5])$id))
  published <- icebergr_fast_forward(one$tbl, "main", to = "side")
  expect_equal(nrow(icebergr_files(published)), 1L)
})

# --- Other writers ----------------------------------------------------------------

test_that("rows that others append are kept, and it goes on", {
  opened <- in_files(few[1:5])
  now <- icebergr_append(opened, few[[6]])
  one <- compacted(opened)
  expect_equal(one$numbers, c(files = 5, new_files = 1, delete_files = 0))
  expect_equal(nrow(icebergr_files(one$tbl)), 2L)
  expect_equal(sort(rows_in(one$tbl)$id), sort(rows_in(now)$id))
  expect_equal(icebergr_check(one$tbl)$problem, character())
})

test_that("a file that another writer has changed is not brought back", {
  opened <- in_files(few)
  now <- suppressMessages(icebergr_delete(opened, id == 21))
  before <- on_disk(opened)
  error <- expect_error(compacted(opened), "have changed since the table was opened", class = "icebergr_concurrent_commit")
  expect_equal(as.character(error$call[[1]]), "icebergr_compact")
  expect_equal(on_disk(opened), before)
  one <- compacted(opened, conflict = "retry")
  expect_equal(one$numbers, c(files = 6, new_files = 1, delete_files = 0))
  expect_equal(sort(rows_in(one$tbl)$id), sort(rows_in(now)$id))

  # A file that was named and is gone by then is passed over, but not one that never was.
  opened <- in_files(few)
  suppressMessages(icebergr_delete(opened, id %in% 11:13))
  one <- compacted(opened, files = data_files(opened), conflict = "retry")
  expect_equal(one$numbers, c(files = 5, new_files = 1, delete_files = 0))
  expect_error(compacted(opened, files = c("no", data_files(opened)), conflict = "retry"), "names what is no file")
})

test_that("a change that comes while the files are written is a conflict as well", {
  opened <- in_files(few)
  done <- in_processes(3, c(
    "catalog <- icebergr_catalog('directory', warehouse = a[[1]])",
    "tbl <- icebergr_table(catalog, 'db.t')",
    "for (i in 1:4) suppressMessages({",
    "  if (w == 1) tbl <- icebergr_delete(tbl, id == !!(10L * i + 1L), conflict = 'retry')",
    "  if (w == 2) tbl <- icebergr_append(tbl, data.frame(id = 100L * i + 1:3, g = 'c', x = 0))",
    "  if (w == 3) tbl <- icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE, conflict = 'retry')",
    "  tbl <- icebergr_reload(tbl)",
    "})"
  ), args = opened$catalog$warehouse)
  expect_equal(done, rep("", 3L))
  tbl <- icebergr_reload(opened)
  ids <- c(setdiff(do.call(rbind, few)$id, 10L * 1:4 + 1L), outer(1:3, 100L * 1:4, `+`))
  expect_equal(sort(rows_in(tbl)$id), sort(ids))
  expect_equal(icebergr_check(tbl)$problem, character())
})

# --- When it fails ----------------------------------------------------------------

test_that("a file that cannot be read changes nothing and leaves nothing behind", {
  tbl <- in_files(few)
  unlink(on_this_disk(data_files(tbl)[[4]]))
  before <- on_disk(tbl)
  expect_error(compacted(tbl), basename(data_files(tbl)[[4]]), class = "icebergr_error")
  expect_equal(on_disk(tbl), before)
  expect_equal(icebergr_reload(tbl)$metadata_location, tbl$metadata_location)
  # The others can be named.
  expect_equal(compacted(tbl, files = data_files(tbl)[-4])$numbers[["files"]], 5)
})

test_that("rows that are missing in a file are noticed", {
  tbl <- in_files(list(data.frame(id = 1:3), data.frame(id = 4:9)))
  files <- with(icebergr_files(tbl), on_this_disk(file_path[order(record_count)]))
  # The rows of a smaller file, with as many bytes as the larger one: what stands before the
  # footer is not read by anybody.
  bytes <- lapply(files, function(file) readBin(file, "raw", file.size(file)))
  small <- bytes[[1]]
  end <- length(small) - 8L - readBin(small[length(small) - 7:4], "integer", size = 4L, endian = "little")
  more <- length(bytes[[2]]) - length(small)
  expect_gte(more, 0)
  writeBin(c(small[seq_len(end)], raw(more), small[(end + 1L):length(small)]), files[[2]])
  before <- on_disk(tbl)
  expect_equal(rows_in(tbl)$id, c(1:3, 1:3))
  expect_error(compacted(tbl, files = data_files(tbl)), "there are 9 rows in .* and 1 more, and 6 were read and 6 written")
  expect_equal(on_disk(tbl), before)
})
