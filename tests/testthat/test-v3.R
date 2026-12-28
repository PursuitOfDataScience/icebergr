# Format version 3: rows that keep a number of their own, columns with defaults, and its types.
# test-model.R looks after the numbers and the defaults at random, and test-engines.R has other
# engines read them.

lineage <- c("_row_id", "_last_updated_sequence_number")

# A table of version 3 with the rows of each of `parts`, which came one after another.
in_v3 <- function(parts, ..., catalog = local_directory_catalog(env = env), env = parent.frame()) {
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_create_table(catalog, "db.t", parts[[1L]], ..., format_version = 3)
  for (rows in parts) tbl <- icebergr_append(tbl, rows)
  tbl
}

# The rows by `id`, with their numbers as `row`, and as `commit` what changed them last.
numbered <- function(tbl, ...) {
  got <- icebergr_collect(icebergr_scan(tbl, ..., select = c(names(tbl), lineage)))
  got <- as.data.frame(got[order(got$id), ])
  numbers <- stats::setNames(lapply(got[lineage], as.numeric), c("row", "commit"))
  cbind(got[setdiff(names(got), lineage)], numbers)
}

quiet <- function(code) suppressMessages(code)

# --- Rows with a number -----------------------------------------------------------

test_that("a row keeps its number, and says which commit changed it", {
  tbl <- in_v3(list(
    data.frame(id = 1:4, g = c("a", "a", "b", "b"), x = 1),
    data.frame(id = 5:6, g = "a", x = 2)
  ), partition_by = "g")
  expect_equal(summary(tbl)$format_version, 3L)
  before <- numbered(tbl)
  expect_equal(sort(before$row), 0:5)
  expect_equal(before$commit, c(1, 1, 1, 1, 2, 2))
  expect_equal(icebergr_snapshots(tbl)$sequence_number, 1:2)

  # What a delete leaves is as it was.
  tbl <- quiet(icebergr_delete(tbl, id == 1))
  expect_equal(numbered(tbl), before[-1L, ], ignore_attr = "row.names")

  # An upsert changes 2 in its place, moves 3 to another partition, has nothing to do for 4, and
  # adds 7.
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = c(2:4, 7L), g = c("a", "a", "b", "b"), x = c(9, 1, 1, 1)), by = "id"))
  after <- numbered(tbl)
  expect_equal(after$row[1:5], before$row[-1L])
  expect_equal(after$commit, c(4, 4, 1, 2, 2, 4))
  expect_false(after$row[[6L]] %in% before$row)

  # So does one that says nothing about `x`, which stays.
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = 5L, g = "b"), by = "id"))
  now <- numbered(tbl)
  expect_equal(now$row, after$row)
  expect_equal(now$commit, c(4, 4, 1, 5, 2, 4))
  expect_equal(now$x, after$x)

  # Compaction changes no row.
  compacted <- quiet(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  expect_equal(numbered(compacted), now)

  # Rows that take the place of others are new ones.
  tbl <- quiet(icebergr_overwrite(compacted, data.frame(id = 8:9, g = "c", x = 1), where = id == 2))
  last <- numbered(tbl)
  expect_equal(last[1:5, ], now[-1L, ], ignore_attr = "row.names")
  expect_false(any(last$row[6:7] %in% c(before$row, now$row)))
  expect_equal(last$commit[6:7], rep(max(icebergr_snapshots(tbl)$sequence_number), 2))
  expect_equal(icebergr_check(tbl)$problem, character())

  # The past has the numbers of then.
  history <- icebergr_snapshots(tbl)$snapshot_id
  expect_equal(numbered(tbl, snapshot_id = history[[2L]]), before)
  expect_equal(numbered(tbl, snapshot_id = history[[5L]]), now)
})

test_that("a row that takes the place of several is a new one", {
  tbl <- in_v3(list(data.frame(id = c(1L, 1L, 2L), x = 1:3)))
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = 1:2, x = 7:8), by = "id"))
  got <- numbered(tbl)
  expect_equal(got$x, 7:8)
  expect_false(got$row[[1L]] %in% 0:2)
  expect_equal(got$row[[2L]], 2)
  expect_equal(got$commit, c(2, 2))
})

test_that("files that stay keep their numbers when others of the same commit go", {
  # One manifest for the four files, and a compaction writes it again.
  tbl <- in_v3(list(data.frame(id = 1:8, g = rep(1:4, 2))), partition_by = "g")
  tbl <- icebergr_append(tbl, data.frame(id = 9:12, g = 1:4))
  before <- numbered(tbl)
  files <- icebergr_files(tbl)
  tbl <- quiet(icebergr_compact(tbl, files = files$file_path[files$partition == "g=2"], dry_run = FALSE))
  expect_equal(numbered(tbl), before)
  # And one that merges the manifests of an append.
  tbl <- icebergr_update_properties(tbl, set = c("commit.manifest.min-count-to-merge" = "2"))
  tbl <- quiet(icebergr_delete(tbl, g == 3))
  tbl <- quiet(icebergr_overwrite(tbl, data.frame(id = 13L, g = 5L), where = id == 1L))
  got <- numbered(tbl)
  expect_equal(got[got$id < 13, ], before[!before$g %in% 3 & before$id != 1, ], ignore_attr = "row.names")
  expect_false(got$row[got$id == 13] %in% before$row)
})

test_that("rows from before version 3 get their numbers with the next commit", {
  rows <- data.frame(id = 1:4, x = c(1, 1, 2, 2))
  all_new <- function(got) expect_setequal(got$row, seq_along(got$row) - 1)
  for (version in 1:2) {
    catalog <- local_directory_catalog()
    opened <- function() {
      name <- paste0("db.", basename(tempfile("t")))
      tbl <- icebergr_write(catalog, name, rows[1:2, ], format_version = version)
      tbl <- icebergr_append(tbl, rows[3:4, ])
      expect_true(all(is.na(numbered(tbl)[c("row", "commit")])))
      tbl <- icebergr_upgrade_format(tbl, version = 3)
      expect_equal(summary(tbl)$format_version, 3L)
      expect_true(all(is.na(numbered(tbl)[c("row", "commit")])))
      tbl
    }
    sequence <- if (version == 1) c(0, 0) else 1:2

    got <- numbered(icebergr_append(opened(), data.frame(id = 5L, x = 3)))
    all_new(got)
    expect_equal(got$commit, c(rep(sequence, each = 2), 3 - (version == 1) * 2), info = version)

    deleted <- quiet(icebergr_delete(opened(), id == 1))
    got <- numbered(deleted)
    expect_equal(nrow(got), 3L)
    expect_equal(anyDuplicated(got$row), 0L)
    expect_false(anyNA(got))

    compacted <- opened()
    compacted <- quiet(icebergr_compact(compacted, files = icebergr_files(compacted)$file_path, dry_run = FALSE))
    got <- numbered(compacted)
    all_new(got)
    expect_equal(got$x, rows$x)
    # And from then on they keep them.
    again <- quiet(icebergr_upsert(compacted, data.frame(id = 4L, x = 0), by = "id"))
    expect_equal(numbered(again)$row, got$row)
    expect_equal(icebergr_check(again)$problem, character())
  }
})

test_that("two branches number their rows apart", {
  tbl <- in_v3(list(data.frame(id = 1:2)))
  tbl <- icebergr_create_branch(tbl, "side")
  tbl <- icebergr_append(tbl, data.frame(id = 3L), branch = "side")
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  main <- numbered(tbl)
  side <- numbered(tbl, ref = "side")
  expect_equal(main$row[1:2], side$row[1:2])
  expect_false(main$row[[3L]] == side$row[[3L]])
})

test_that("the numbers can be selected, filtered beside, counted by and pulled, and only by name", {
  skip_if_not_installed("dplyr", "1.1.0")
  withr::local_package("dplyr", warn.conflicts = FALSE)
  tbl <- in_v3(list(data.frame(id = 1:3, g = "a"), data.frame(id = 4:5, g = "b")))
  got <- icebergr_collect(icebergr_scan(tbl, filter = id > 2, select = c("id", "_row_id")))
  expect_equal(as.numeric(got[["_row_id"]][order(got$id)]), 2:4)

  got <- collect(select(tbl, id, `_row_id`, when = `_last_updated_sequence_number`))
  expect_equal(names(got), c("id", "_row_id", "when"))
  expect_equal(as.numeric(got$when[order(got$id)]), c(1, 1, 1, 2, 2))
  expect_equal(names(collect(select(tbl, all_of(c("_file", "id"))))), c("_file", "id"))
  expect_equal(names(collect(select(tbl, everything()))), c("id", "g"))
  expect_equal(names(collect(select(filter(tbl, id == 1), g, "_pos"))), c("g", "_pos"))
  expect_equal(sort(as.numeric(pull(tbl, `_row_id`))), 0:4)
  expect_equal(sort(names(pull(tbl, id, name = `_row_id`))), as.character(0:4))
  # The last column is the table's, whatever stands behind it to name its values.
  expect_equal(unname(pull(tbl, name = "_row_id")), pull(tbl, g))
  expect_error(pull(tbl, `_rowid`), "_rowid")
  counts <- count(tbl, `_last_updated_sequence_number`)
  expect_equal(as.numeric(counts$n), 3:2)
  expect_equal(nrow(distinct(tbl, `_file`)), 2L)
  # A column that is not there is still an error that names it, and the verb.
  error <- expect_error(select(tbl, id, `_rowid`), "_rowid")
  expect_equal(as.character(error$call[[1L]]), "select")
})

test_that("files that were added number their rows as well", {
  tbl <- in_v3(list(data.frame(id = 1L)))
  tbl <- quiet(icebergr_add_files(tbl, foreign_file("ids")))
  got <- numbered(tbl)
  expect_equal(anyDuplicated(got$row), 0L)
  expect_false(anyNA(got))
  tbl <- quiet(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  expect_equal(numbered(tbl)[order(got$row), ], got[order(got$row), ], ignore_attr = "row.names")
})

# --- Defaults ---------------------------------------------------------------------

test_that("a column of any plain type has its default in rows from before it", {
  skip_if_not_installed("hms")
  tbl <- in_v3(list(data.frame(id = 1:2)))
  add <- as.data.frame(lapply(default_values, function(x) if (is.raw(x)) I(list(x)) else x), check.names = FALSE)
  add[] <- lapply(add, function(x) if (is.list(x)) unclass(x) else x)
  types <- stats::setNames(nm = names(default_values))
  tbl <- icebergr_update_schema(tbl, add = add, types = types, default = default_values)
  schema <- icebergr_schema(tbl)
  expect_equal(schema$type[-1L], unname(types))
  expect_false(anyNA(schema$initial_default[-1L]))
  expect_equal(schema$initial_default, schema$write_default)

  got <- icebergr_collect(tbl)
  plain <- function(x) if (is.list(x)) unclass(x)[[1L]] else x[[1L]]
  for (type in names(default_values)) {
    have <- plain(got[[type]])
    expect_equal(if (type == "long") as.numeric(have) else as.vector(have), as.vector(default_values[[type]]), info = type)
  }

  # The same for rows that are added without them, in an append and an upsert.
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = 4L), by = "id"))
  got <- icebergr_collect(tbl)
  expect_equal(sort(got$id), 1:4)
  for (type in names(default_values)) expect_length(unique(unclass(got[[type]])), 1L)
  expect_equal(icebergr_check(tbl)$problem, character())
})

test_that("the default of old rows stays, and that of new ones changes", {
  tbl <- in_v3(list(data.frame(id = 1:2)))
  tbl <- icebergr_update_schema(tbl, add = data.frame(status = character(), n = integer()), default = list(status = "old"))
  tbl <- icebergr_append(tbl, data.frame(id = 3L, n = 1L))
  tbl <- icebergr_update_schema(tbl, default = list(status = "new", n = 0))
  schema <- icebergr_schema(tbl)
  expect_equal(schema$initial_default, c(NA, "old", NA))
  expect_equal(schema$write_default, c(NA, "new", "0"))
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  # A value that is said to be missing is.
  tbl <- icebergr_append(tbl, data.frame(id = 5L, status = NA_character_, n = NA_integer_))
  got <- as.data.frame(icebergr_collect(tbl))
  got <- got[order(got$id), ]
  expect_equal(got$status, c("old", "old", "old", "new", NA))
  expect_equal(got$n, c(NA, NA, 1L, 0L, NA))
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = status == "old"))$id), 1:3)

  # Without one, the column has to be in the data again.
  tbl <- icebergr_update_schema(tbl, default = list(status = NA))
  expect_equal(icebergr_schema(tbl)$write_default, c(NA, NA, "0"))
  expect_equal(icebergr_schema(tbl)$initial_default, c(NA, "old", NA))
  expect_error(icebergr_append(tbl, data.frame(id = 6L)), "missing column \"status\"")

  # A default goes with its column to a wider type, and to another name.
  tbl <- icebergr_update_schema(tbl, types = c(n = "long"))
  tbl <- icebergr_update_schema(tbl, rename = c(count = "n"))
  expect_equal(icebergr_schema(tbl)$write_default, c(NA, NA, "0"))
  tbl <- icebergr_append(tbl, data.frame(id = 6L, status = "x"))
  expect_equal(as.numeric(icebergr_collect(icebergr_scan(tbl, filter = id == 6L))$count), 0)
})

test_that("a required column can be added with a default", {
  tbl <- in_v3(list(data.frame(id = 1:2)))
  tbl <- icebergr_update_schema(tbl, add = data.frame(status = character()), required = "status", default = list(status = "new"))
  expect_equal(icebergr_schema(tbl)$required, c(FALSE, TRUE))
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  expect_equal(icebergr_collect(tbl)$status, rep("new", 3L))
  expect_error(icebergr_append(tbl, data.frame(id = 4L, status = NA_character_)), "status")
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = 3:4), by = "id"))
  expect_equal(icebergr_collect(tbl)$status, rep("new", 4L))
  # Once it is taken away, the data has to say it.
  tbl <- icebergr_update_schema(tbl, default = list(status = NA))
  expect_error(icebergr_append(tbl, data.frame(id = 5L)), "missing column \"status\"")
  expect_error(icebergr_upsert(tbl, data.frame(id = 5L), by = "id"), "missing column \"status\"")

  add <- data.frame(more = integer())
  expect_error(icebergr_update_schema(tbl, add = add, required = "more"), "have no value for it")
  expect_error(icebergr_update_schema(tbl, add = add, required = "more", default = list(more = NA)), "have no value for it")
  expect_error(icebergr_update_schema(tbl, required = "id"), "`required` names what is not in `add`: \"id\"")
})

test_that("a default is a single plain value", {
  tbl <- in_v3(list(tibble::tibble(id = 1L, st = tibble::tibble(a = 1), tags = list("x"))))
  set <- function(...) icebergr_update_schema(tbl, default = list(...))
  expect_error(set(id = 1:2), "must have a single value for \"id\"")
  expect_error(set(1), "must name each column once")
  expect_error(set(id = 1, id = 2), "must name each column once")
  expect_error(set(no = 1), "no")
  expect_error(set(st = 1), "only a column of plain values has one")
  expect_error(set(tags = "a"), "only a column of plain values has one")
  expect_error(set(st.a = 1), "a field inside a column not yet")
  expect_error(set(id = "a"), "Cannot set this default: column \"id\" is int in the table, which cannot hold \"a\".", fixed = TRUE)
  expect_error(set(id = 1.5), "Cannot set this default: column \"id\" is int in the table, which cannot hold 1.5 exactly.", fixed = TRUE)
  tbl <- icebergr_update_schema(tbl, add = data.frame(x = double()))
  for (value in c(NaN, Inf)) expect_error(set(x = value), "must be a number, and not NaN or infinite")
  # Nothing was changed by any of these.
  expect_equal(icebergr_reload(tbl)$metadata_location, tbl$metadata_location)
  expect_identical(icebergr_update_schema(tbl, default = list()), tbl)

  # Before version 3 there are none, and no way to have a required column.
  old <- icebergr_write(local_directory_catalog(), "db.t", data.frame(id = 1L))
  expect_error(icebergr_update_schema(old, default = list(id = 1)), "tables have those from format version 3 on")
  expect_error(
    icebergr_update_schema(old, add = data.frame(x = 1), default = list(x = 1)),
    "`icebergr_upgrade_format(tbl, version = 3)` upgrades it",
    fixed = TRUE
  )
})

test_that("any column can be missing that has a default, also what the table is partitioned or sorted by", {
  tbl <- in_v3(list(data.frame(id = 1:2)))
  tbl <- icebergr_update_schema(tbl, add = data.frame(g = character(), k = integer()), default = list(g = "a", k = 5))
  tbl <- icebergr_update_partitions(tbl, add = "g")
  tbl <- icebergr_update_sort_order(tbl, "k")
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  tbl <- quiet(icebergr_overwrite(tbl, data.frame(id = 4L, k = 1L), where = id == 1L))
  expect_true("g=a" %in% icebergr_files(tbl)$partition)
  got <- as.data.frame(icebergr_collect(tbl))
  got <- got[order(got$id), ]
  expect_equal(got$g, rep("a", 3L))
  expect_equal(got$k, c(5L, 5L, 1L))
  # The rows of a partition that the data only names by its default.
  tbl <- quiet(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  tbl <- quiet(icebergr_overwrite(tbl, data.frame(id = 9L), partitions = "dynamic"))
  expect_equal(icebergr_collect(tbl)$id, 9L)
})

# --- Types ------------------------------------------------------------------------

test_that("the types of version 3 are in tables of version 3, and in no other", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  blob <- tibble::tibble(id = 1L, x = list(as.raw(1)))
  at <- data.frame(id = 1L, x = as.POSIXct("2026-01-02", tz = "UTC"))
  data <- list(
    timestamp_ns = at, timestamptz_ns = at, variant = data.frame(id = 1L, x = "{}"), geometry = blob, geography = blob,
    unknown = data.frame(id = 1L, x = NA)
  )
  for (type in names(data)) {
    create <- function(version, name = paste0("db.", type)) {
      icebergr_create_table(catalog, name, data[[type]], types = c(x = type), format_version = version)
    }
    for (version in 1:2) {
      expect_error(create(version), paste0("\"x\" cannot be of the type ", type, ".* format version ", version), info = type)
      old <- icebergr_write(catalog, paste0("db.old_", type, version), data.frame(id = 1L), format_version = version)
      error <- expect_error(icebergr_update_schema(old, add = data[[type]]["x"], types = c(x = type)), "tables have it from version 3 on")
      expect_match(conditionMessage(error), "icebergr_upgrade_format(tbl, version = 3)", fixed = TRUE)
    }
    tbl <- create(3)
    expect_match(icebergr_schema(tbl)$type[[2L]], paste0("^", type), info = type)
    added <- icebergr_update_schema(icebergr_upgrade_format(old, 3), add = data[[type]]["x"], types = c(x = type))
    expect_match(icebergr_schema(added)$type[[2L]], paste0("^", type), info = type)
    expect_true(is.na(as.vector(icebergr_collect(added)$x)[[1L]]) || is.null(icebergr_collect(added)$x[[1L]]), info = type)
  }
  # Inside a column as well.
  st <- tibble::tibble(id = 1L, st = tibble::tibble(v = "1"))
  expect_error(icebergr_create_table(catalog, "db.st", st, types = c(st.v = "variant")), "\"st.v\" cannot be of the type variant")
  expect_error(icebergr_create_table(catalog, "db.no", data.frame(id = 1L), types = c(id = "json")), "variant, geometry, geography and unknown")
})

test_that("times to the nanosecond are written and read", {
  # 1, 2 and 1,000,000,003 nanoseconds after 1970 began, as pairs of 32 bits.
  bits <- c(1L, 0L, 2L, 0L, 1000000003L, 0L)
  ns <- nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_timestamp("ns", "")),
    list(length = 3L, null_count = 0L, buffers = list(NULL, bits))
  )
  rows <- nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_struct(list(id = nanoarrow::na_int32(), at = nanoarrow::na_timestamp("ns", "")))),
    list(length = 3L, null_count = 0L, buffers = list(NULL), children = list(id = nanoarrow::as_nanoarrow_array(1:3), at = ns))
  )
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  schema <- nanoarrow::infer_nanoarrow_schema(rows)
  error <- expect_error(icebergr_create_table(catalog, "db.t", schema), "times to the nanosecond")
  expect_match(conditionMessage(error), "format_version = 3", fixed = TRUE)
  tbl <- icebergr_append(icebergr_create_table(catalog, "db.t", schema, format_version = 3), rows)
  expect_equal(icebergr_schema(tbl)$type, c("int", "timestamp_ns"))
  nanoseconds <- function(tbl) round(as.numeric(icebergr_collect(tbl)$at) * 1e9)
  expect_silent(got <- nanoseconds(tbl))
  expect_equal(got, c(1, 2, 1000000003))
  tbl <- quiet(icebergr_delete(tbl, id == 2L))
  expect_equal(nanoseconds(tbl), c(1, 1000000003))
})

test_that("a variant is JSON text, whatever is in it", {
  json <- c(
    "{\"a\":1,\"b\":[true,null,\"x\"]}", "[]", "\"text\"", "1.5", "null", NA, "9007199254740993", "{\"a\":{\"b\":{\"c\":\"\\u00e9 \\\"\"}}}",
    "-0.1", "\"\""
  )
  json <- gsub("\\u00e9", "\u00e9", json, fixed = TRUE)
  tbl <- in_v3(list(data.frame(id = seq_along(json), v = json)), types = c(v = "variant"))
  expect_equal(icebergr_schema(tbl)$type, c("int", "variant"))
  got <- icebergr_collect(tbl)
  expect_identical(got$v[order(got$id)], json)
  # Nor is a digit lost that a double has no room for.
  long <- c("12345678901234567890.25", "{\"a\":[-0.10000000000000000001,1]}", "18446744073709551617", "0.30000000000000004")
  tbl <- icebergr_append(tbl, data.frame(id = 101:104, v = long))
  got <- icebergr_collect(icebergr_scan(tbl, filter = id > 100L))
  expect_identical(got$v[order(got$id)], long)
  tbl <- quiet(icebergr_delete(tbl, id > 100L))
  # Spaces and the order of names are not part of it.
  tbl <- icebergr_append(tbl, data.frame(id = 100L, v = " { \"z\": 1, \"a\" : 2 } "))
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = id == 100L))$v, "{\"a\":2,\"z\":1}")

  # It goes through every change of its row, and of others.
  tbl <- quiet(icebergr_delete(tbl, id %in% c(1L, 100L)))
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = c(2L, 50L), v = c("{\"now\":true}", NA)), by = "id"))
  tbl <- quiet(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  got <- icebergr_collect(tbl)
  expect_identical(got$v[order(got$id)], c("{\"now\":true}", json[-(1:2)], NA))
  expect_equal(icebergr_check(tbl)$problem, character())
  expect_equal(icebergr_count(quiet(icebergr_scan(tbl, filter = is.na(v), unsupported = "local"))), 2)

  # An upsert that has nothing to change changes nothing.
  same <- quiet(icebergr_upsert(tbl, data.frame(id = 2L, v = "{ \"now\": true }"), by = "id"))
  expect_equal(same$metadata_location, tbl$metadata_location)
})

test_that("what is no JSON is refused with its row, and nothing is written", {
  tbl <- in_v3(list(data.frame(id = 1L, v = "1")), types = c(v = "variant"))
  files <- parquet_files(tbl$catalog)
  add <- function(v) icebergr_append(tbl, tibble::tibble(id = seq_len(NROW(v)), v = v))
  expect_error(add(c("1", NA, "abc")), "column \"v\" holds \"abc\", which is not JSON: .* \\(row 3\\)", ignore.case = TRUE)
  expect_error(add("{\"a\":}"), "jsonlite::toJSON(x, auto_unbox = TRUE)", fixed = TRUE)
  expect_error(add(""), "which is not JSON")
  expect_error(add(c("1", "1e400")), "holds \"1e400\", which has a number that is too large for a variant \\(row 2\\)")
  expect_error(add(strrep("1", 39)), "which has the number 1{39}, and a variant holds 38 digits")
  expect_error(add(paste0(strrep("[", 200), strrep("]", 200))), "which is nested more than 127 levels deep")
  for (v in list(1.5, TRUE, list(1:2), tibble::tibble(a = 1))) expect_error(add(v), "holds variants in the table")
  expect_equal(parquet_files(tbl$catalog), files)
  # A column with nothing in it can be of any type.
  expect_equal(sort(icebergr_collect(add(NA))$v, na.last = TRUE), c("1", NA))
})

test_that("a variant inside a column is JSON text too", {
  tbl <- in_v3(
    list(tibble::tibble(id = 1:3, st = tibble::tibble(v = c("{\"a\":1}", NA, "2"), n = 1:3), l = list(c("1", NA), character(), NULL))),
    types = c(st.v = "variant", l.element = "variant")
  )
  got <- icebergr_collect(tbl)
  expect_equal(got$st$v, c("{\"a\":1}", NA, "2"))
  expect_equal(got$l[[1L]], c("1", NA))
  expect_length(got$l[[2L]], 0L)
  expect_null(got$l[[3L]])
})

test_that("a condition on a variant is refused by name, or is for R", {
  tbl <- in_v3(list(data.frame(id = 1:3, v = c("{\"kind\":\"a\"}", "{\"kind\":\"b\"}", NA))), types = c(v = "variant"))
  expect_error(icebergr_collect(icebergr_scan(tbl, filter = v == "1")), "\"v\"|`v`", class = "icebergr_unsupported_filter")
  local <- quiet(icebergr_scan(tbl, filter = grepl("\"kind\":\"b\"", v, fixed = TRUE), unsupported = "local"))
  expect_equal(icebergr_collect(local)$id, 2L)
})

test_that("what needs an order or a key says why a column of a new type is neither", {
  data <- tibble::tibble(id = 1L, v = "1", g = list(as.raw(1:3)), u = NA)
  types <- c(v = "variant", g = "geometry", u = "unknown")
  catalog <- local_directory_catalog()
  make <- function(...) icebergr_write(catalog, "db.t", data, types = types, format_version = 3, ...)
  expect_error(make(partition_by = "v"), "by identity: that transform does not apply to variant columns")
  expect_error(make(partition_by = "bucket(4, g)"), "does not apply to geometry(OGC:CRS84) columns", fixed = TRUE)
  expect_error(make(sort_by = "v"), "Cannot sort by \"v\": Iceberg has no order for variant columns")
  expect_error(make(sort_by = "g"), "Cannot sort by \"g\": Iceberg has no order for geometry")
  tbl <- make()
  expect_error(icebergr_upsert(tbl, data, by = "v"), "Rows cannot be told apart by \"v\", which is a variant.", fixed = TRUE)
  expect_error(icebergr_upsert(tbl, data, by = c("id", "u")), "by \"u\", which has no values yet.", fixed = TRUE)
  expect_error(
    icebergr_collect(icebergr_scan(tbl, filter = g == "a")), "Iceberg has no comparison for a column of type geometry",
    class = "icebergr_unsupported_filter"
  )
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = is.na(u) & !is.na(g)))), 1L)
  tbl <- icebergr_write(catalog, "db.r", data["v"], types = types["v"], required = "v", format_version = 3)
  expect_error(icebergr_update_schema(tbl, identifier = "v"), "its values are of no single type")
})

test_that("an Arrow stream has variants as Iceberg and Parquet do", {
  skip_if_not_installed("blob")
  tbl <- in_v3(list(data.frame(id = 1:2, v = c("{\"a\":1}", NA))), types = c(v = "variant"))
  schema <- nanoarrow::infer_nanoarrow_schema(nanoarrow::as_nanoarrow_array_stream(tbl))
  expect_equal(schema$children$v$metadata[["ARROW:extension:name"]], "arrow.parquet.variant")
  expect_equal(names(schema$children$v$children), c("metadata", "value"))
  # And goes back in as it is.
  tbl <- icebergr_append(tbl, nanoarrow::as_nanoarrow_array_stream(tbl))
  expect_equal(sort(icebergr_collect(tbl)$v, na.last = TRUE), c("{\"a\":1}", "{\"a\":1}", NA, NA))
  # Unless it is not one.
  array <- nanoarrow::as_nanoarrow_array(tibble::tibble(
    id = 1:2, v = tibble::tibble(metadata = blob::blob(as.raw(c(1, 0, 0)), as.raw(c(1, 0, 0))), value = blob::blob(as.raw(0), as.raw(2:1)))
  ))
  expect_error(icebergr_append(tbl, array), "\"v\" holds what is not a variant: .* \\(row 2\\)")
})

test_that("geometries are well-known binary", {
  # POINT (1 2), and POINT (0 0).
  point <- list(as.raw(c(1, 1, rep(0, 9), 0xf0, 0x3f, rep(0, 7), 0x40)), NULL, as.raw(c(1, 1, rep(0, 19))))
  data <- tibble::tibble(id = 1:3, shape = point, place = point)
  tbl <- in_v3(list(data), types = c(shape = "geometry", place = "geography"))
  expect_match(icebergr_schema(tbl)$type[2:3], "^(geometry|geography)")
  check <- function(tbl, rows) {
    got <- icebergr_collect(tbl)
    got <- got[order(got$id), ]
    for (column in c("shape", "place")) expect_equal(lapply(got[[column]], identity), point[rows], info = column)
  }
  check(tbl, 1:3)
  tbl <- quiet(icebergr_delete(tbl, id == 2L))
  tbl <- quiet(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
  check(tbl, c(1, 3))
  expect_error(icebergr_collect(icebergr_scan(tbl, filter = shape == "POINT (1 2)")), "shape")
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = !is.na(shape))), 2)
})

test_that("a column of no type is in no file, and can get one later", {
  parts <- list(tibble::tibble(id = 1:2, later = NA, st = tibble::tibble(a = 1:2, b = NA)))
  tbl <- in_v3(parts, types = c(later = "unknown", st.b = "unknown"))
  expect_equal(icebergr_schema(tbl)$type[[2L]], "unknown")
  expect_equal(icebergr_collect(tbl)$later, c(NA, NA))
  expect_equal(icebergr_collect(tbl)$st$a, 1:2)
  expect_error(icebergr_append(tbl, transform(as.data.frame(parts[[1L]]["id"]), later = 1L)), "later|st")
  tbl <- quiet(icebergr_delete(tbl, id == 1L))
  tbl <- quiet(icebergr_upsert(tbl, data.frame(id = 3L), by = "id"))
  expect_equal(sort(icebergr_collect(tbl)$id), 2:3)

  tbl <- icebergr_update_schema(tbl, types = c(later = "string"))
  tbl <- icebergr_append(tbl, tibble::tibble(id = 4L, later = "now", st = tibble::tibble(a = 1L, b = NA)))
  got <- as.data.frame(icebergr_collect(icebergr_scan(tbl, select = c("id", "later"))))
  expect_equal(got$later[order(got$id)], c(NA, NA, "now"))
  expect_equal(icebergr_check(tbl)$problem, character())
  expect_error(icebergr_update_schema(tbl, types = c(later = "unknown")), "later")
})

# --- Versions ---------------------------------------------------------------------

test_that("a table is made in any version, and upgraded to a later one", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  for (version in 1:3) {
    tbl <- icebergr_create_table(catalog, paste0("db.t", version), data.frame(id = 1L), format_version = version)
    expect_equal(summary(tbl)$format_version, version)
    for (to in 2:3) {
      if (to < version) {
        expect_error(icebergr_upgrade_format(tbl, to), "already format version 3; versions cannot go down")
      } else if (to == version) {
        expect_identical(icebergr_upgrade_format(tbl, to), tbl)
      } else {
        expect_equal(summary(tbl <- icebergr_upgrade_format(tbl, to))$format_version, to)
        version <- to
      }
    }
  }
  for (version in list(0, 4, "3", 1:2, NA, 2.5)) {
    expect_error(icebergr_create_table(catalog, "db.no", data.frame(id = 1L), format_version = version), "must be 1, 2 or 3")
    expect_error(icebergr_upgrade_format(tbl, version), "must be 2 or 3")
  }
  expect_error(icebergr_upgrade_format(tbl, 1), "must be 2 or 3")
})
