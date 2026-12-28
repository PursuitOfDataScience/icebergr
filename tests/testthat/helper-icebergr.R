# Test fixtures.
#
# Everything here is local and offline: an in-process `memory` catalog over a
# warehouse directory under tempdir(). No network, no catalog server, no
# credentials. That is both a CRAN requirement and the only way these tests could
# be reliable.
#
# The example table is built rather than loaded from inst/. An Iceberg table
# records absolute paths in its metadata and inside its Avro manifests, so a
# table committed to the package would carry the build machine's paths and stop
# resolving once installed elsewhere. See R/example.R.

# A fresh warehouse and catalog, cleaned up when the calling test finishes.
local_catalog <- function(env = parent.frame()) {
  warehouse <- withr::local_tempdir("warehouse", .local_envir = env)
  icebergr_catalog("memory", warehouse = warehouse)
}

# A catalog with an empty namespace ready to hold tables.
local_namespace <- function(namespace = "db", env = parent.frame()) {
  catalog <- local_catalog(env = env)
  icebergr_create_namespace(catalog, namespace)
  catalog
}

# Create a table from `data` and append it, returning the handle.
seed_table <- function(catalog, table, data) {
  tbl <- icebergr_create_table(catalog, table, data)
  icebergr_append(tbl, data)
}

# The multi-snapshot example table. Kept small: these tests care about structure,
# not volume.
local_fixture_table <- function(rows = 50L, env = parent.frame()) {
  warehouse <- withr::local_tempdir("fixture", .local_envir = env)
  icebergr_example_table(warehouse = warehouse, rows = rows)
}

# A metadata file name Iceberg can derive the *next* one from.
#
# Iceberg names these <version>-<uuid>.metadata.json and parses the current name
# to build the successor, so a hand-written file needs a real uuid in it or the
# table reads fine and fails its first append. Every engine produces conforming
# names, so the helpers below use one too rather than exercising a shape no real
# warehouse contains.
metadata_file_name <- function(version = 99999L) {
  hex <- paste(sample(c(0:9, letters[1:6]), 32L, replace = TRUE), collapse = "")
  uuid <- paste(
    substr(hex, 1, 8), substr(hex, 9, 12), substr(hex, 13, 16),
    substr(hex, 17, 20), substr(hex, 21, 32),
    sep = "-"
  )
  sprintf("%05d-%s.metadata.json", version, uuid)
}

# Rewrite a warehouse's newest table metadata as though the table had been rolled
# back to `to_snapshot`, and hand back a handle on the result.
#
# Built by hand because icebergr cannot roll a table back itself, and a rollback
# is the one shape where Iceberg's snapshot *log* and snapshot *list* give
# different answers: the rollback appends a log entry pointing at the earlier
# snapshot, while the snapshot it abandoned stays in the list carrying its own,
# later, timestamp. `as_of` has to follow the log. Only the three fields a
# rollback touches are rewritten; the field names are the Iceberg spec's, not
# iceberg-rust's.
rolled_back_table <- function(warehouse, table, to_snapshot) {
  files <- list.files(warehouse,
    pattern = "metadata\\.json$",
    recursive = TRUE, full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  json <- paste(readLines(newest, warn = FALSE), collapse = "")

  updated <- as.numeric(sub('.*"last-updated-ms"[ ]*:[ ]*([0-9]+).*', "\\1", json))
  rolled_at <- sprintf("%.0f", updated + 1000)

  json <- sub(
    '("snapshot-log"[ ]*:[ ]*\\[[^]]*)\\]',
    paste0(
      '\\1,{"snapshot-id":', to_snapshot,
      ',"timestamp-ms":', rolled_at, "}]"
    ),
    json
  )
  json <- sub(
    '"current-snapshot-id"[ ]*:[ ]*-?[0-9]+',
    paste0('"current-snapshot-id":', to_snapshot), json
  )
  # The main branch ref moves with it. iceberg-rust refuses metadata whose
  # current-snapshot-id and main ref disagree, which is the right thing to refuse:
  # they are two records of the same fact.
  json <- sub(
    '("refs"[ ]*:[ ]*\\{[ ]*"main"[ ]*:[ ]*\\{[^}]*"snapshot-id"[ ]*:[ ]*)-?[0-9]+',
    paste0("\\1", to_snapshot), json
  )
  json <- sub(
    '"last-updated-ms"[ ]*:[ ]*[0-9]+',
    paste0('"last-updated-ms":', rolled_at), json
  )

  path <- file.path(dirname(newest), metadata_file_name())
  writeLines(json, path)

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, sub("[.][^.]*$", "", table))
  list(
    table = icebergr_register_table(reopened, table, path),
    rolled_at = as.POSIXct(as.numeric(rolled_at) / 1000, origin = "1970-01-01", tz = "UTC")
  )
}

# Give a freshly created, empty table a partition spec, and hand back a handle.
#
# icebergr cannot create a partitioned table -- that is out of scope, and stated
# as such -- but it is documented as *reporting* one, and a table registered from
# another engine is exactly how a user would meet one. So the spec is written by
# hand. Only ever applied to a table with no data: rewriting the spec of a table
# that already holds files would contradict the partition tuples in its manifests.
#
# `fields` is a list of list(source_id =, field_id =, transform =, name =).
partitioned_table <- function(warehouse, table, fields) {
  files <- list.files(warehouse,
    pattern = "metadata\\.json$",
    recursive = TRUE, full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  json <- paste(readLines(newest, warn = FALSE), collapse = "")

  entries <- vapply(
    fields,
    function(f) {
      sprintf(
        '{"source-id":%d,"field-id":%d,"transform":"%s","name":"%s"}',
        f$source_id, f$field_id, f$transform, f$name
      )
    },
    character(1)
  )
  spec <- paste0(
    '"partition-specs":[{"spec-id":0,"fields":[',
    paste(entries, collapse = ","), "]}]"
  )
  spec <- sub('"$', "", spec)

  replaced <- sub('"partition-specs":\\[[^]]*\\]\\}\\]', spec, json)
  # A silent no-op here would leave the table unpartitioned and the test would
  # then assert nothing at all.
  stopifnot(!identical(replaced, json))
  json <- sub(
    '"last-partition-id":[0-9]+',
    paste0('"last-partition-id":', max(vapply(fields, function(f) f$field_id, numeric(1)))),
    replaced
  )

  path <- file.path(dirname(newest), metadata_file_name())
  writeLines(json, path)

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, sub("[.][^.]*$", "", table))
  icebergr_register_table(reopened, table, path)
}

# Give a table a set of table properties, and hand back a handle.
#
# icebergr cannot write these -- that needs an update_properties transaction,
# which is out of scope and documented as such -- so a table that has any can
# only be met by registering one whose metadata already carries them, the way
# another engine would leave it. Written by hand for the same reason
# partitioned_table() is, and worth having because otherwise every table these
# tests can build has an empty property map: iceberg-rust's TableCreation starts
# with one and icebergr never sets it.
#
# The key is *inserted* rather than rewritten. iceberg-rust omits "properties"
# from the JSON entirely when the map is empty, so there is nothing to rewrite;
# inserting straight after the opening brace is unambiguous, and the order of
# keys in a JSON object carries no meaning.
with_properties <- function(warehouse, table, properties) {
  stopifnot(is.character(properties), !is.null(names(properties)))
  files <- list.files(warehouse,
    pattern = "metadata\\.json$",
    recursive = TRUE, full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  json <- paste(readLines(newest, warn = FALSE), collapse = "")

  entries <- paste0(
    '"', names(properties), '":"', unname(properties), '"',
    collapse = ","
  )
  replaced <- sub("^\\{", paste0('{"properties":{', entries, "},"), json)
  # A silent no-op would leave the table with no properties and the test would
  # then assert nothing, which is the very thing this helper exists to fix.
  stopifnot(!identical(replaced, json))

  path <- file.path(dirname(newest), metadata_file_name())
  writeLines(replaced, path)

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, sub("[.][^.]*$", "", table))
  icebergr_register_table(reopened, table, path)
}

# Make a new schema current by hand, for what icebergr_update_schema() cannot make, and
# hand back a handle.
#
# icebergr has no schema evolution of its own, yet two behaviours can only be
# seen on a table that has had some: a schema changed with no write since, so
# that the current snapshot still names the old one, and a column that older
# data files predate. `fields` is the JSON of the new schema's field list,
# keeping the field id of every column that persists, and `last_column_id` is
# the highest id now in use. The snapshot is left alone, as ALTER TABLE leaves
# it. Relies on iceberg-rust writing "current-schema-id" straight after the
# "schemas" array, which the stopifnot() below turns into a loud failure if it
# ever stops doing so.
with_schema <- function(warehouse, table, fields, last_column_id) {
  files <- list.files(warehouse,
    pattern = "metadata\\.json$",
    recursive = TRUE, full.names = TRUE
  )
  newest <- files[order(file.mtime(files))][length(files)]
  json <- paste(readLines(newest, warn = FALSE), collapse = "")

  ids <- regmatches(json, gregexpr('(?<="schema-id":)[0-9]+', json, perl = TRUE))
  new_id <- max(as.integer(ids[[1L]])) + 1L
  replaced <- sub(
    '("schemas":\\[.*?)\\](,"current-schema-id":)[0-9]+',
    sprintf('\\1,{"schema-id":%d,"type":"struct","fields":%s}]\\2%d', new_id, fields, new_id),
    json,
    perl = TRUE
  )
  stopifnot(!identical(replaced, json))
  replaced <- sub(
    '"last-column-id":[0-9]+',
    sprintf('"last-column-id":%d', last_column_id), replaced
  )

  path <- file.path(dirname(newest), metadata_file_name())
  writeLines(replaced, path)

  reopened <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(reopened, sub("[.][^.]*$", "", table))
  icebergr_register_table(reopened, table, path)
}

# The JSON for one optional field of a schema, for with_schema().
schema_field <- function(id, name, type) {
  sprintf('{"id":%d,"name":"%s","required":false,"type":"%s"}', id, name, type)
}

# A fresh directory catalog over a temporary warehouse.
local_directory_catalog <- function(env = parent.frame()) {
  warehouse <- withr::local_tempdir("dirwh", .local_envir = env)
  icebergr_catalog("directory", warehouse = warehouse)
}

# A mock server in a process of its own. A busy machine can need longer to start it
# than webfakes' five seconds, which can be changed, and callr's three, which cannot:
# hence the second try, and the third.
local_web <- function(app, env = parent.frame()) {
  web <- webfakes::local_app_process(app, process_timeout = 60000L, .local_envir = env)
  for (i in 1:5) {
    if (!is.null(tryCatch(web$start(), error = function(e) NULL))) break
  }
  web
}

# Let icebergr_catalog("rest") build a handle with no server to answer it.
#
# Connecting asks the server for its configuration, so a test of what R does
# around that call, and not of the call, needs it to succeed without one.
local_offline_rest <- function(env = parent.frame()) {
  ptr <- local_catalog(env = env)$ptr
  testthat::local_mocked_bindings(
    rs_catalog_connect = function(...) ptr,
    .package = "icebergr", .env = env
  )
}

# Every function that changes a table, for the promises that all of them have to keep.
# `data` is what to append, to a table that has an integer column `id`. An upgrade is a change
# only for a table in format 1, and a rollback one for a table that has two snapshots.
table_changes <- function(data) {
  key <- names(data)[[1L]]
  list(
    append = function(tbl) icebergr_append(tbl, data),
    evolve = function(tbl) icebergr_append(tbl, cbind(data, more = 1L), evolve = TRUE),
    delete = function(tbl) suppressMessages(icebergr_delete(tbl, TRUE)),
    overwrite = function(tbl) suppressMessages(icebergr_overwrite(tbl, data)),
    upsert = function(tbl) suppressMessages(icebergr_upsert(tbl, data, by = key)),
    add_files = function(tbl) suppressMessages(icebergr_add_files(tbl, foreign_file("ids"))),
    compact = function(tbl) {
      # None if the table was dropped.
      files <- tryCatch(icebergr_files(tbl)$file_path, icebergr_error = function(e) NULL)
      suppressMessages(icebergr_compact(tbl, files = files, dry_run = FALSE))
    },
    # Forward from the first snapshot, to where `main` is.
    fast_forward = function(tbl) icebergr_fast_forward(tbl, "old", to = "main"),
    properties = function(tbl) icebergr_update_properties(tbl, set = c(owner = "me")),
    schema = function(tbl) icebergr_update_schema(tbl, add = data.frame(added = character())),
    partitions = function(tbl) icebergr_update_partitions(tbl, add = key),
    sort_order = function(tbl) icebergr_update_sort_order(tbl, key),
    tag = function(tbl) icebergr_create_tag(tbl, "mine"),
    rollback = function(tbl) icebergr_rollback(tbl, icebergr_snapshots(tbl)$snapshot_id[[1L]]),
    expire = function(tbl) icebergr_expire_snapshots(tbl, older_than = Sys.time(), retain_last = 1),
    upgrade = function(tbl) icebergr_upgrade_format(tbl, 2)
  )
}

# Make every kind of change to one table from four processes at once, and look for all
# of them. `open` is the line of R that opens the catalog, with `args` in `a`, and
# `name` the table, which has a column `id` and one row in it.
expect_all_changes_land <- function(catalog, name, open, args) {
  tbl <- icebergr_table(catalog, name)
  # The default, 4, is for fewer writers than this.
  icebergr_update_properties(tbl, set = c("commit.retry.num-retries" = "30"))
  said <- in_processes(4, c(
    open,
    paste0("tbl <- icebergr_table(catalog, '", name, "')"),
    "latest <- function(tbl) with(icebergr_refs(tbl), snapshot_id[name == 'main'])",
    "row <- function(tbl, id) {",
    "  values <- lapply(stats::setNames(nm = icebergr_schema(tbl)$name), function(x) NA_integer_)",
    "  values$id <- id",
    "  as.data.frame(values)",
    "}",
    "for (i in 1:2) {",
    "  mine <- function(what) paste0(what, w, '_', i)",
    "  more <- cbind(row(tbl, 100L * w + i), stats::setNames(data.frame(1L), mine('e')))",
    "  tbl <- icebergr_append(tbl, more, evolve = TRUE)",
    "  old <- latest(tbl)",
    "  tbl <- icebergr_update_properties(tbl, set = stats::setNames('yes', mine('p')))",
    "  tbl <- icebergr_update_schema(tbl, add = stats::setNames(data.frame(integer()), mine('c')))",
    "  tbl <- icebergr_update_sort_order(tbl, if (i == 1) 'id' else mine('c'))",
    "  tbl <- icebergr_update_partitions(tbl, add = paste0('bucket(', 10 * w + i, ', id)'))",
    "  tbl <- icebergr_append(tbl, row(tbl, 10L * w + i))",
    # Rows of its own, in files that the others write again as well.
    "  own <- 1000L * w + i",
    "  suppressMessages({",
    "    tbl <- icebergr_upsert(tbl, data.frame(id = own + c(0L, 100L)), by = 'id', conflict = 'retry')",
    "    tbl <- icebergr_delete(tbl, id == !!own, conflict = 'retry')",
    "    tbl <- icebergr_overwrite(tbl, row(tbl, own + 200L), where = id == !!(own + 100L), conflict = 'retry')",
    "    tbl <- icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE, conflict = 'retry')",
    "  })",
    # Each process tags and expires only snapshots of its own. One that another process
    # has just expired cannot be tagged, and a tag that comes a moment before the
    # expiration goes with the snapshot, since a REST server has no check for that.
    "  tbl <- icebergr_create_tag(tbl, mine('t'), snapshot_id = latest(tbl))",
    "  tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = old)",
    "}"
  ), args = args)
  testthat::expect_equal(said, rep("", 4L))
  tbl <- icebergr_table(catalog, name)
  each <- as.vector(outer(1:4, 1:2, paste, sep = "_"))
  rows <- icebergr_collect(tbl)
  testthat::expect_equal(sort(rows$id), sort(c(
    0L, outer(10L * 1:4, 1:2, `+`), outer(100L * 1:4, 1:2, `+`), outer(1000L * 1:4 + 200L, 1:2, `+`)
  )))
  testthat::expect_true(all(paste0("p", each) %in% icebergr_properties(tbl)$name))
  testthat::expect_setequal(icebergr_schema(tbl)$name, c("id", paste0("c", each), paste0("e", each)))
  # A row and the column that came with it are the same commit.
  for (one in each) {
    id <- sum(as.integer(strsplit(one, "_")[[1]]) * c(100L, 1L))
    testthat::expect_equal(rows$id[which(rows[[paste0("e", one)]] == 1L)], id)
  }
  testthat::expect_setequal(icebergr_partitions(tbl)$transform, sprintf("bucket[%d]", outer(10L * 1:4, 1:2, `+`)))
  testthat::expect_true(all(paste0("t", each) %in% icebergr_refs(tbl)$name))
  # The first one and five for each round, of which one was expired. A compaction makes none if
  # others have replaced all of its files in the meantime.
  testthat::expect_equal(sum(icebergr_snapshots(tbl)$operation != "replace"), 1L + 4L * 2L * 4L)
  testthat::expect_equal(icebergr_check(tbl)$problem, character())
}

# Each of `filters` finds the rows of `tbl` that R finds in `data`, told apart by `key`.
expect_filters_agree <- function(tbl, data, filters, key = "id") {
  for (filter in filters) {
    want <- data[[key]][which(rlang::eval_tidy(filter, data))]
    got <- icebergr_collect(icebergr_scan(tbl, filter = !!filter))[[key]]
    testthat::expect_equal(sort(as.numeric(got)), sort(as.numeric(want)), info = rlang::expr_text(filter))
  }
}

# Reading after a snapshot finds the rows by which the state `to` has more than that one, if
# there are only appends in between, and files that were put together. Else it is an error.
expect_incremental <- function(tbl, after, to, info = NULL) {
  history <- icebergr_snapshots(tbl)
  between <- character()
  at <- to
  while (!identical(at, after) && at %in% history$snapshot_id) {
    between <- c(between, at)
    at <- history$parent_snapshot_id[history$snapshot_id == at]
  }
  did <- history$operation[history$snapshot_id %in% between]
  if (!identical(at, after) || !all(did %in% c("append", "replace"))) {
    testthat::expect_error(
      icebergr_scan(tbl, snapshot_id = to, after = after),
      class = "icebergr_not_incremental", info = info
    )
    return(invisible())
  }
  read <- function(...) icebergr_collect(icebergr_scan(tbl, ...), decimal = "character")
  got <- read(snapshot_id = to, after = after)
  there <- read(snapshot_id = to)
  before <- read(snapshot_id = after)
  # A column that has been changed since is another one.
  columns <- lapply(c(to, after), function(id) icebergr_schema(tbl, id)[c("field_id", "name", "type")])
  same <- do.call(paste, columns[[1]]) %in% do.call(paste, columns[[2]])
  same <- columns[[1]]$name[same]
  numbered <- function(x) paste(x, stats::ave(seq_along(x), x, FUN = seq_along))
  have <- row_texts(there[same])
  want <- have[!numbered(have) %in% numbered(row_texts(before[same]))]
  testthat::expect_equal(names(got), names(there), info = info)
  testthat::expect_equal(row_texts(got[same]), want, info = info)
}

# A copy of a Parquet file that a program without Iceberg wrote; tests/engines/parquet_files.py
# made them. A file that is added belongs to its table, which may delete it.
foreign_file <- function(name, to = paste0(name, ".parquet"), dir = withr::local_tempdir(.local_envir = env),
                         env = parent.frame()) {
  path <- file.path(dir, to)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  file.copy(testthat::test_path("parquet", paste0(name, ".parquet")), path)
  path
}

# The columns of the file `types` for a table to have, some of them wider than they are in it.
foreign_types <- function() {
  flagged <- function(x, flags) nanoarrow::nanoarrow_schema_modify(x, list(flags = flags))
  optional <- function(x) flagged(x, 2L)
  nanoarrow::na_struct(list(
    flag = nanoarrow::na_bool(), tiny = nanoarrow::na_int32(), small = nanoarrow::na_int32(),
    byte = nanoarrow::na_int32(), count = nanoarrow::na_int64(), n = nanoarrow::na_int64(),
    big = nanoarrow::na_int64(), single = nanoarrow::na_double(), x = nanoarrow::na_double(),
    price = nanoarrow::na_decimal128(12, 2), day = nanoarrow::na_date32(),
    clock = nanoarrow::na_time64("us"), local = nanoarrow::na_timestamp("us", ""),
    at = nanoarrow::na_timestamp("us", "UTC"), name = nanoarrow::na_string(),
    long_name = nanoarrow::na_string(), level = nanoarrow::na_string(), raw = nanoarrow::na_binary(),
    four = nanoarrow::na_fixed_size_binary(4), many = nanoarrow::na_list(nanoarrow::na_int64()),
    place = optional(nanoarrow::na_struct(list(lat = nanoarrow::na_double(), tag = nanoarrow::na_string()))),
    # The keys of a map are never missing.
    scores = nanoarrow::na_map(flagged(nanoarrow::na_string(), 0L), nanoarrow::na_int64())
  ))
}

# The data files a table's warehouse holds, relative to it.
parquet_files <- function(catalog) {
  list.files(catalog$warehouse, pattern = "\\.parquet$", recursive = TRUE)
}

# Run `code`, lines of R, in `n` processes at the same time and return what each
# printed. A process finds its number in `w` and `args` in `a`, has icebergr
# attached, and begins when all of them are ready. An error is printed, not raised.
# `env` is for environment variables, as "NAME=value". A single process runs in the
# foreground, because a shell makes the ones in the background ignore Ctrl-C.
in_processes <- function(n, code, args = character(), timeout = 120, env = character()) {
  dir <- withr::local_tempdir("processes")
  script <- file.path(dir, "script.R")
  writeLines(c(
    "a <- commandArgs(TRUE)",
    "dir <- a[[1]]; n <- as.integer(a[[2]]); w <- as.integer(a[[3]]); a <- a[-(1:3)]",
    "library(icebergr)",
    "invisible(file.create(file.path(dir, paste0('ready', w))))",
    "while (length(list.files(dir, '^ready')) < n) Sys.sleep(0.01)",
    "tryCatch({", code, "}, error = function(e) cat('ERROR:', conditionMessage(e), '\n'))",
    "invisible(file.create(file.path(dir, paste0('done', w))))"
  ), script)
  logs <- file.path(dir, paste0("log", seq_len(n)))
  for (w in seq_len(n)) {
    system2(file.path(R.home("bin"), "Rscript"), shQuote(c(script, dir, n, w, args)),
      wait = n == 1, timeout = if (n == 1) timeout else 0,
      stdout = logs[[w]], stderr = logs[[w]], env = env
    )
  }
  deadline <- Sys.time() + timeout
  while (length(list.files(dir, "^done")) < n && Sys.time() < deadline) Sys.sleep(0.05)
  # On Windows a log cannot be opened before its process has ended.
  said <- function(log) tryCatch(readLines(log, warn = FALSE), error = function(e) NULL, warning = function(w) NULL)
  vapply(logs, function(log) {
    for (i in 1:100) {
      if (!is.null(lines <- said(log))) break
      Sys.sleep(0.1)
    }
    if (is.null(lines)) stop("a process still has its log open: ", log)
    paste(lines, collapse = "\n")
  }, "", USE.NAMES = FALSE)
}

# Every file below the table's location, as a path from there. The hint is no file of the
# table, and the checksum that Hadoop keeps beside a file goes with that.
files_in <- function(tbl) {
  at <- sub("^file:(//)?", "", summary(tbl)$location)
  files <- setdiff(sort(list.files(at, recursive = TRUE, all.files = TRUE)), "metadata/version-hint.text")
  setdiff(files, file.path(dirname(files), paste0(".", basename(files), ".crc")))
}

# The files that the table says it needs, in the same way.
needed_by <- function(tbl) {
  at <- paste0(sub("^file:(//)?", "", summary(tbl)$location), "/")
  snapshots <- icebergr_snapshots(tbl)
  each <- function(f) unlist(lapply(snapshots$snapshot_id, f))
  paths <- c(
    tbl$metadata_location, icebergr_metadata_log(tbl)$metadata_file, snapshots$manifest_list,
    each(function(id) icebergr_manifests(tbl, id)$manifest_path),
    each(function(id) icebergr_files(tbl, id)$file_path)
  )
  sort(unique(sub(at, "", sub("^file:(//)?", "", paths), fixed = TRUE)))
}

expire_all <- function(tbl, ...) {
  icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1, delete_files = TRUE, ...)
}

# Delete everything that is left over, whoever may be writing.
sweep_all <- function(tbl, ...) {
  icebergr_remove_orphans(tbl, older_than = Sys.time() + 1, dry_run = FALSE, force = TRUE, ...)
}
