# Tables that Spark and PyIceberg wrote, read and appended to by icebergr.
#
# The scripts in tests/engines make them. Paths inside Iceberg metadata are
# absolute, so the tables are made where they are read and are not kept in the
# repository. These tests run where ICEBERGR_TEST_ENGINES names the directory they
# were made in, as the `engines` job in CI does.

# A table PyIceberg wrote. Its catalog is a SQLite file, so the newest metadata is
# registered in a catalog of our own.
pyiceberg_table <- function(name, env = parent.frame()) {
  tables <- utils::read.delim(file.path(engines(), "pyiceberg.tsv"),
    header = FALSE, col.names = c("name", "metadata")
  )
  catalog <- local_namespace(env = env)
  # `confine = FALSE` because the files are PyIceberg's, outside this warehouse.
  icebergr_register_table(
    catalog, paste0("db.", name), tables$metadata[tables$name == name],
    confine = FALSE
  )
}

# A table Spark wrote to a Hadoop catalog, which a directory catalog opens in place.
spark_table <- function(name) {
  catalog <- icebergr_catalog("directory", warehouse = file.path(engines(), "spark"))
  icebergr_table(catalog, paste0("db.", name))
}

# A copy of one to write to. It shares the files of the original, and gets its own
# metadata with a location of its own, so that what a test adds goes there.
spark_copy <- function(name, namespace = "db", env = parent.frame()) {
  warehouse <- file.path(engines(), "spark")
  from <- file.path(warehouse, namespace, name, "metadata")
  versions <- list.files(from, pattern = "^v[0-9]+\\.metadata\\.json$")
  newest <- versions[[which.max(as.numeric(gsub("[^0-9]", "", versions)))]]
  text <- paste(readLines(file.path(from, newest), warn = FALSE, encoding = "UTF-8"), collapse = "\n")

  copies <- file.path(warehouse, "copies")
  dir <- tempfile(paste0(name, "_"), copies)
  dir.create(file.path(dir, "metadata"), recursive = TRUE)
  withr::defer(unlink(dir, recursive = TRUE), envir = env)
  place <- "(\"location\"\\s*:\\s*\")[^\"]*"
  writeLines(sub(place, paste0("\\1", dir), text), file.path(dir, "metadata", "v1.metadata.json"), useBytes = TRUE)
  writeLines("1", file.path(dir, "metadata", "version-hint.text"))
  icebergr_table(icebergr_catalog("directory", warehouse = warehouse), paste0("copies.", basename(dir)))
}

ids <- function(tbl, ...) {
  sort(as.numeric(icebergr_collect(icebergr_scan(tbl, ...))$id))
}

test_that("icebergr_check() has nothing against the tables of other engines", {
  for (engine in c("pyiceberg", "spark")) {
    warehouse <- file.path(engines(), engine)
    catalog <- icebergr_catalog("memory", warehouse = warehouse)
    icebergr_create_namespace(catalog, "db")
    tables <- list.dirs(file.path(warehouse, "db"), recursive = FALSE)
    expect_gt(length(tables), 10L)
    for (dir in tables) {
      files <- list.files(file.path(dir, "metadata"), "metadata[.]json$", full.names = TRUE)
      version <- as.integer(gsub("^v?0*([0-9]+).*$", "\\1", basename(files)))
      tbl <- icebergr_register_table(catalog, paste0("db.", basename(dir)), files[[which.max(version)]])
      expect_equal(icebergr_check(tbl)$problem, character(), info = dir)
    }
  }
})

# --- PyIceberg -------------------------------------------------------------------

test_that("filters on a widened column keep the rows written before the change", {
  tbl <- pyiceberg_table("widened")
  expect_equal(ids(tbl), c(1, 2, 3, 2^33))
  expect_equal(ids(tbl, filter = id < 2^31), 1:3)
  expect_equal(ids(tbl, filter = id != 2), c(1, 3, 2^33))
  expect_equal(ids(tbl, filter = id %in% c(1, 2^33)), c(1, 2^33))
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = id < 2^31)), 3)
  expect_equal(ids(tbl, filter = x < 2), 1:2)
  expect_equal(ids(tbl, filter = x >= 2.5), c(3, 2^33))
})

test_that("an identity partition on a widened column prunes to its rows", {
  tbl <- pyiceberg_table("widened_partition")
  expect_equal(ids(tbl, filter = id == 3), 3)
  expect_equal(ids(tbl, filter = id >= 3), c(3, 2^33))
})

test_that("renamed, moved and swapped columns keep their own values", {
  tbl <- pyiceberg_table("renamed")
  got <- icebergr_collect(tbl)
  got <- got[order(got$k), ]
  expect_equal(got$payment, c(10, 20, 30))
  expect_equal(got$refund, c(1, 2, 3))
  got <- icebergr_collect(icebergr_scan(tbl, select = c("refund", "payment", "k")))
  expect_equal(got$payment[order(got$k)], c(10, 20, 30))
  expect_equal(
    icebergr_collect(icebergr_scan(tbl, filter = payment == 20))$refund, 2
  )

  got <- icebergr_collect(pyiceberg_table("swapped"))
  expect_equal(sort(got$b), 1:3)
  expect_equal(sort(got$a), 11:13)
})

test_that("changes inside a struct reach the rows written before them", {
  nested <- function(name) {
    got <- icebergr_collect(pyiceberg_table(name))
    got$n[order(got$k), , drop = FALSE]
  }
  got <- nested("struct_added")
  expect_equal(got$a, 1:3)
  expect_equal(got$b, c("x", "y", "z"))
  expect_equal(got$c, c(NA, NA, 0.5))
  got <- nested("struct_renamed")
  expect_equal(got$bb, c("x", "y", "z"))
  got <- nested("struct_dropped")
  expect_named(got, "b")
  expect_equal(got$b, c("x", "y", "z"))
  got <- nested("struct_widened")
  expect_equal(as.numeric(got$a), c(1, 2, 2^33))
  got <- nested("struct_moved")
  expect_named(got, c("b", "a"))
  expect_equal(got$a, 1:3)
  expect_equal(got$b, 11:13)
})

test_that("changes inside a list or a map reach the rows written before them", {
  nested <- function(name) {
    got <- icebergr_collect(pyiceberg_table(name))
    as.list(got$n[order(got$k)])
  }
  got <- nested("list_added")
  expect_equal(got[[1]]$b, c("x", "y"))
  expect_equal(got[[1]]$c, c(NA_real_, NA_real_))
  expect_equal(NROW(got[[2]]), 0L)
  expect_equal(got[[3]]$c, 0.5)
  got <- nested("list_renamed")
  expect_equal(got[[1]]$bb, c("x", "y"))
  expect_equal(got[[3]]$bb, "z")
  got <- nested("map_widened")
  expect_equal(vapply(got, function(m) as.numeric(m$value), 0), c(1, 2, 2^33))
})

# --- Files another tool wrote, registered by Spark's add_files --------------------

test_that("tables migrated from Hive read their partitions and old timestamps", {
  tbl <- spark_table("mig")
  got <- icebergr_collect(tbl)
  got <- got[order(got$id), ]
  expect_equal(got$g, c("a", "a", "b", NA))
  expect_equal(got$v, c("x", "y", NA, "z"))
  expect_equal(
    as.numeric(got$ts),
    as.numeric(as.POSIXct(
      c("2020-01-01 12:00:00", "1969-07-20 20:17:40", NA, "2026-01-01 00:00:00"),
      tz = "UTC"
    )) + c(0, 5e-6, 0, 0),
    tolerance = 1e-12
  )
  expect_equal(ids(tbl, filter = g == "a"), 1:2)
  expect_equal(ids(tbl, filter = is.na(g)), 4)
  expect_equal(ids(tbl, filter = !is.na(g)), 1:3)
  expect_equal(ids(tbl, filter = v == "x"), 1)
  expect_equal(ids(tbl, filter = ts < as.POSIXct("1970-01-01", tz = "UTC")), 2)
})

test_that("nested columns of a migrated table are found by name", {
  got <- icebergr_collect(spark_table("mignest"))
  got <- got[order(got$id), ]
  expect_equal(got$st$a, c(1L, NA))
  expect_equal(got$st$b, c("x", NA))
  expect_equal(as.integer(got$li[[1]]), 1:2)
  expect_equal(got$mp[[1]]$value, 1L)
})

test_that("files that Spark wrote are added as Spark adds them", {
  by_id <- function(x) x[order(x$id), ]
  for (name in c("mig", "mignest")) {
    theirs <- by_id(icebergr_collect(spark_table(name)))
    raw <- file.path(engines(), "raw", name)
    # They belong to the table of the test, which could delete them.
    dir <- withr::local_tempdir()
    file.copy(raw, dir, recursive = TRUE)
    files <- list.files(file.path(dir, name), "[.]parquet$", recursive = TRUE, full.names = TRUE)
    expect_gt(length(files), 0)

    catalog <- local_directory_catalog()
    icebergr_create_namespace(catalog, "db")
    like <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(spark_table(name)))$get_schema()
    tbl <- icebergr_create_table(catalog, "db.t", like, partition_by = if (name == "mig") "g")
    tbl <- suppressMessages(icebergr_add_files(tbl, files))
    expect_equal(by_id(icebergr_collect(tbl)), theirs)
    expect_equal(nrow(icebergr_check(tbl)), 0)
    if (name == "mig") {
      expect_equal(ids(tbl, filter = g == "a"), 1:2)
      expect_equal(ids(tbl, filter = is.na(g)), 4)
      expect_equal(ids(tbl, filter = ts < as.POSIXct("1970-01-01", tz = "UTC")), 2)
    }
  }
})

# --- Partitioning that changed ----------------------------------------------------

test_that("tables whose partitioning changed read and filter", {
  tbl <- spark_table("dh")
  expect_equal(ids(tbl), 1:3)
  expect_equal(ids(tbl, filter = ts >= as.POSIXct("2026-01-02", tz = "UTC")), 2:3)
  tbl <- spark_table("bid")
  expect_equal(ids(tbl), 1:3)
  expect_equal(ids(tbl, filter = id == 3L), 3)
  expect_equal(ids(tbl, filter = id == 1L), 1)
  tbl <- spark_table("rebucket")
  expect_equal(ids(tbl), 1:3)
  expect_equal(ids(tbl, filter = id %in% c(1L, 3L)), c(1, 3))
  for (name in c("v1drop", "v2drop")) {
    tbl <- spark_table(name)
    expect_equal(ids(tbl), 1:3)
    expect_equal(ids(tbl, filter = g == "a"), c(1, 3))
  }
  for (name in c("v1up", "readd")) {
    tbl <- spark_table(name)
    expect_equal(ids(tbl), 1:4)
    expect_equal(ids(tbl, filter = g == "a"), c(1, 3))
    expect_equal(ids(tbl, filter = g != "a"), c(2, 4))
  }
  tbl <- spark_table("dropsrc")
  expect_named(icebergr_collect(tbl), "id")
  expect_equal(ids(tbl), 1:3)
  for (version in 1:3) {
    tbl <- spark_table(paste0("dropsrc_v", version))
    expect_named(icebergr_collect(tbl), "id")
    expect_equal(ids(tbl), 2:5)
    expect_equal(ids(tbl, filter = id >= 4L), 4:5)
    expect_equal(nrow(icebergr_files(tbl)), 4L)
  }
  for (name in c("again_v1", "again_v2")) {
    tbl <- spark_table(name)
    expect_equal(ids(tbl), 1:3)
    expect_equal(ids(tbl, filter = g == 3L), 3)
    expect_equal(ids(tbl, filter = is.na(g)), 1:2)
  }
})

test_that("a table that Spark partitioned by a field of a struct is changed like any other", {
  tbl <- spark_copy("inside")
  expect_equal(icebergr_partitions(tbl)$source_name, c("s.a", "s.b"))
  expect_equal(summary(tbl)$partitioned_by, c("identity(s.a)", "truncate(1, s.b)"))
  expect_equal(ids(tbl, filter = s$a == 1L), 1)
  expect_equal(ids(tbl, filter = is.na(s$a)), 3:4)
  expect_equal(ids(tbl, filter = startsWith(s$b, "x")), c(1, 4))
  new <- tibble::tibble(id = 5:7, s = data.frame(a = c(1L, NA, 9L), b = c("xc", "y", NA)))
  tbl <- icebergr_append(tbl, new)
  expect_equal(ids(tbl, filter = s$a == 1L), c(1, 5))
  expect_equal(nrow(icebergr_scan_plan(icebergr_scan(tbl, filter = s$a == 9L))), 1L)
  tbl <- suppressMessages(icebergr_delete(tbl, s$b == "y"))
  tbl <- suppressMessages(icebergr_upsert(tbl, tibble::tibble(id = 1L, s = data.frame(a = 3L, b = "z")), by = "id"))
  expect_equal(ids(tbl), c(1, 3:5, 7))
  expect_equal(ids(tbl, filter = s$a == 3L), 1)
  expect_error(icebergr_update_schema(tbl, drop = "s.a"), "partitioned by it")
  tables <- stats::setNames(list(icebergr_collect(tbl)), paste(tbl$ident, collapse = "."))
  expect_engines_agree(file.path(engines(), "spark"), tables)

  tbl <- icebergr_update_partitions(tbl, drop = c("s.a", "truncate(1, s.b)"))
  tbl <- icebergr_update_schema(tbl, drop = "s")
  tbl <- icebergr_append(tbl, data.frame(id = 8L))
  expect_equal(ids(tbl), c(1, 3:5, 7:8))
  expect_equal(icebergr_check(tbl)$problem, character())
})

test_that("a partition that is not known any more does not bring deleted rows back", {
  tables <- list()
  for (version in 2:3) {
    tbl <- spark_copy(paste0("dropsrc_v", version), "odd")
    rows <- c(2, 4, 5, 12, 13, 14)
    expect_equal(ids(tbl), rows)
    expect_equal(icebergr_count(tbl), length(rows))
    files <- icebergr_files(tbl)
    expect_true("position_deletes" %in% files$content)
    expect_equal(icebergr_check(tbl)$problem, character())

    tbl <- suppressMessages(icebergr_delete(tbl, id == 2))
    expect_equal(ids(tbl), rows[-1L])
    tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = c(2L, 4L)), by = "id", update = FALSE))
    expect_equal(ids(tbl), rows)
    # Every engine can read it once the files are written again.
    tbl <- suppressMessages(icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE))
    expect_equal(ids(tbl), rows)
    expect_equal(unique(icebergr_files(tbl)$content), "data")
    tables[[paste(tbl$ident, collapse = ".")]] <- icebergr_collect(tbl)
  }
  expect_engines_agree(file.path(engines(), "spark"), tables)
})

test_that("partition fields named by Spark after odd columns read and filter", {
  columns <- c(dash = "event-type", dot = "event.type", digit = "9col", accent = "\u00e9t\u00e9")
  for (name in names(columns)) {
    tbl <- spark_table(name)
    column <- as.name(columns[[name]])
    expect_equal(ids(tbl), 1:3)
    expect_equal(ids(tbl, filter = !!column == "a"), 1)
    expect_equal(ids(tbl, filter = !is.na(!!column)), 1:2)
    expect_equal(ids(tbl, filter = is.na(!!column)), 3)
    expect_equal(icebergr_count(icebergr_scan(tbl, filter = !!column == "b")), 1)
  }
})

test_that("partitions of times before 1970, decimals and accented text keep their rows", {
  tbl <- spark_table("old_days")
  at <- function(x) as.POSIXct(x, tz = "UTC")
  expect_equal(ids(tbl, filter = ts < at("1969-12-31")), 1)
  expect_equal(ids(tbl, filter = ts >= at("1969-12-31") & ts < at("1970-01-01")), 2)
  expect_equal(ids(tbl, filter = ts >= at("1970-01-01")), 3)

  tbl <- spark_table("old_zone")
  expect_equal(ids(tbl), 1:2)
  expect_equal(ids(tbl, filter = ts < at("1950-01-01")), 1)
  expect_equal(nrow(icebergr_files(tbl)), 2L)

  tbl <- spark_table("dec_trunc")
  expect_equal(ids(tbl, filter = d == 12.34), 3)
  expect_equal(ids(tbl, filter = d < 0), 4)
  expect_equal(ids(tbl, filter = d >= 1.05 & d < 2), 1:2)

  tbl <- spark_table("city")
  expect_equal(ids(tbl, filter = startsWith(city, "\u00c9v")), 1:2)
  expect_equal(ids(tbl, filter = startsWith(city, "Ev")), 3)
  expect_equal(ids(tbl, filter = city == "\u00c9pinal"), 4)
})

# --- Appends to tables another engine made ----------------------------------------

test_that("an append to a table Spark made is what every engine then reads", {
  at <- function(x) as.POSIXct(x, tz = "UTC")
  odd <- function(column) stats::setNames(data.frame(4:5, c("a", NA)), c("id", column))
  rows <- list(
    dash = odd("event-type"), dot = odd("event.type"), digit = odd("9col"),
    accent = odd("\u00e9t\u00e9"),
    # The current spec has no field, a `void` one, or one that was put back.
    v1drop = data.frame(id = 8:9, g = c("a", "c")), v1up = data.frame(id = 8:9, g = c("a", "c")),
    v2drop = data.frame(id = 8:9, g = c("a", "c")), readd = data.frame(id = 8:9, g = c("a", "c")),
    dropsrc = data.frame(id = 8:9), dropsrc_v1 = data.frame(id = 8:9), dropsrc_v3 = data.frame(id = 8:9),
    again_v1 = data.frame(id = 8:9, g = c(3L, NA)), again_v2 = data.frame(id = 8:9, g = c(3L, NA)),
    dh = data.frame(id = 8:9, ts = at(c("2026-01-02 02:30:00", "2026-01-05 23:59:59"))),
    bid = data.frame(id = 8:9, v = c("d", NA)), rebucket = data.frame(id = 8:9, v = c("d", NA)),
    old_days = data.frame(id = 8:9, ts = at(c("1969-12-31 00:00:00.25", "1960-02-29 12:00:00"))),
    old_zone = data.frame(id = 8:9, ts = at(c("1901-01-01", "1899-12-31 23:59:59"))),
    dec_trunc = data.frame(id = 8:9, d = c(1.07, -0.01)),
    city = data.frame(id = 8:9, city = c("\u00c9vreux", "\u65e5\u672c\u8a9e\u6587")),
    mig = data.frame(id = 8:9, v = c("x", "w"), ts = at(c("2020-01-01 12:00:00", NA)), g = c("a", "c")),
    objects = data.frame(id = 8:9, g = c("a", "c")),
    # A delete reaches the rows written before it only, so this "a" stays.
    eqdel = data.frame(id = 8:9, v = c("a", "b")), posdel = data.frame(id = 8:9, v = c("3", "6")),
    # In version 3 each row has a number, and those of `upgraded` get theirs now.
    dv = data.frame(id = 18:19, v = c("3", "6")), dflt = data.frame(id = 8:9, n = c(1L, NA)),
    moved = data.frame(id = 28:29, g = c("a", "c"), v = NA_character_),
    vectors = data.frame(id = 28:29, g = c("a", "c"), v = NA_character_),
    upgraded = data.frame(id = 28:29, g = c("a", "c"), v = NA_character_),
    upgraded_on = data.frame(id = 28:29, g = c("a", "c"), v = NA_character_),
    upgraded_twice = data.frame(id = 28:29, g = c("a", "c"), v = NA_character_),
    variants = data.frame(id = 28:29, v = c("{\"list\":[1,\"2\",{}],\"new\":-1.25}", NA))
  )
  # DuckDB does not read the accent that Spark leaves in a manifest, and PyIceberg
  # does not support equality deletes.
  cannot <- list(accent = "DuckDB", eqdel = "PyIceberg")
  tables <- skip <- list()
  for (name in names(rows)) {
    tbl <- spark_copy(name)
    before <- icebergr_collect(tbl)
    after <- icebergr_append(tbl, rows[[name]])
    got <- icebergr_collect(after)
    expect_equal(sort(got$id), sort(c(before$id, rows[[name]]$id)), label = name)
    column <- setdiff(names(rows[[name]]), "id")[1]
    if (!is.na(column) && name != "variants") {
      one <- rows[[name]][[column]][[1]]
      expect_equal(
        ids(after, filter = .data[[!!column]] == !!one),
        sort(got$id[!is.na(got[[column]]) & got[[column]] == one]),
        label = paste("filter on", name)
      )
    }
    table <- paste(after$ident, collapse = ".")
    tables[[table]] <- with_row_numbers(after)
    expect_false(anyNA(tables[[table]][["_row_id"]]))
    skip[[table]] <- cannot[[name]]
  }
  expect_engines_agree(file.path(engines(), "spark"), tables, skip = skip)
})

# --- Deletes ----------------------------------------------------------------------

test_that("the columns and partitions of any table that Spark made can change here", {
  as_rows <- function(data) sort(do.call(paste, c(unname(lapply(data, as_engine_text)), sep = "|")))
  changed <- 0L
  tables <- Sys.glob(file.path(engines(), "spark", "db", "*", "metadata", "v1.metadata.json"))
  for (name in basename(dirname(dirname(tables)))) {
    tbl <- spark_copy(name)
    # The ones in ORC and Avro, among others, are not read here at all.
    before <- tryCatch(icebergr_collect(tbl), error = function(e) NULL)
    if (is.null(before)) next
    changed <- changed + 1L
    old <- names(before)
    new <- paste0(old, "_2")
    tbl <- icebergr_update_schema(tbl,
      rename = stats::setNames(old, new), move = stats::setNames("last", new[[1L]]),
      add = data.frame(added = integer())
    )
    expect_equal(icebergr_schema(tbl)$name, c(new[-1L], "added", new[[1L]]), info = name)
    got <- icebergr_collect(tbl)
    expect_equal(as_rows(got[new]), as_rows(before), info = name)
    expect_true(all(is.na(got$added)), info = name)

    # And under their first names again, with the rows once more in other partitions.
    tbl <- icebergr_update_schema(tbl, rename = stats::setNames(new, old), drop = "added")
    tbl <- icebergr_update_partitions(tbl, drop = subset(icebergr_partitions(tbl), transform != "void")$name)
    if ("id" %in% old) tbl <- icebergr_update_partitions(tbl, add = "bucket(3, id)")
    tbl <- icebergr_append(tbl, before)
    expect_equal(as_rows(icebergr_collect(tbl)[old]), rep(as_rows(before), each = 2L), info = name)
    if ("id" %in% old) {
      one <- before$id[!is.na(before$id)][[1L]]
      expect_equal(icebergr_count(icebergr_scan(tbl, filter = id == !!one)), 2 * sum(before$id %in% one), info = name)
    }
  }
  expect_gt(changed, 25L)
})

test_that("the rows of any table that Spark made can change here", {
  as_rows <- function(data) sort(do.call(paste, c(unname(lapply(data, as_engine_text)), sep = "|")))
  tables <- skip <- list()
  made <- Sys.glob(file.path(engines(), "spark", "db", "*", "metadata", "v1.metadata.json"))
  for (name in basename(dirname(dirname(made)))) {
    tbl <- spark_copy(name)
    before <- tryCatch(icebergr_collect(tbl), error = function(e) NULL)
    if (is.null(before) || !"id" %in% names(before)) next
    is <- function(rows, what) expect_equal(as_rows(icebergr_collect(tbl)), as_rows(rows), info = paste(name, what))
    n <- nrow(before)
    first <- before$id[[1L]]
    last <- before$id[[n]]

    tbl <- suppressMessages(icebergr_delete(tbl, id == !!first))
    is(before[-1L, ], "after a delete")
    # That row is back, and the last one has the values of the first.
    new <- before[unique(c(1L, n)), ]
    new[-1L] <- before[rep(1L, nrow(new)), -1L]
    tbl <- suppressMessages(icebergr_upsert(tbl, new, by = "id"))
    is(rbind(before[-c(1L, n), ], new), "after an upsert")
    more <- before[rep(1L, 3L), ]
    more$id <- 101:103
    tbl <- suppressMessages(icebergr_overwrite(tbl, more, where = id %in% c(!!first, !!last)))
    is(rbind(before[-c(1L, n), ], more), "after an overwrite")
    expect_equal(icebergr_check(tbl)$problem, character(), info = name)
    table <- paste(tbl$ident, collapse = ".")
    tables[[table]] <- with_row_numbers(tbl)
    # An equality delete of rows that no change was about is still there.
    if (name %in% c("eqdel", "mor")) skip[[table]] <- "PyIceberg"
  }
  expect_gt(length(tables), 25L)

  # What cannot be read cannot be written again, and all of it can be replaced.
  for (name in c("orc", "avro", "eqdel_dropped")) {
    tbl <- spark_copy(name)
    if (name != "eqdel_dropped") {
      expect_error(icebergr_delete(tbl, id == 1L), paste0("write.format.default is \"", name, "\""))
      tbl <- icebergr_update_properties(tbl, set = c("write.format.default" = "parquet"))
    }
    expect_error(icebergr_delete(tbl, id == 1L), if (name == "eqdel_dropped") "has been dropped since" else "not supported")
    tbl <- suppressMessages(icebergr_overwrite(tbl, data.frame(id = 5:6)))
    expect_equal(ids(tbl), 5:6)
    tables[[paste(tbl$ident, collapse = ".")]] <- icebergr_collect(tbl)
  }
  expect_engines_agree(file.path(engines(), "spark"), tables, skip = skip)
})

# The rows of the table `mor`: thirty at a time, and what was done to all but the last of them.
mor_rows <- function() {
  rows <- data.frame(id = 0:149, g = rep_len(c("a", "b", "c"), 150), v = as.character(0:149 %% 10))
  before <- rows$id < 120
  rows$v[before & rows$v == "5"] <- "new"
  # A delete in a partition is not for the rows from before there were any.
  of_a <- rows$v == "4" & rows$g == "a" & rows$id >= 30
  rows[!(before & (rows$v %in% c("1", "2", "3") | of_a)), ]
}

test_that("a table whose rows other engines have deleted is compacted into one without delete files", {
  sorted <- function(tbl) as.data.frame(dplyr::arrange(icebergr_collect(tbl), id))
  plan <- function(...) suppressMessages(icebergr_compact(...))
  opened <- spark_copy("mor")
  rows <- mor_rows()
  expect_equal(sorted(opened), rows, ignore_attr = "row.names")
  files <- icebergr_files(opened)
  expect_setequal(files$content, c("data", "position_deletes", "equality_deletes"))

  # Every data file with a delete file is written again, and none of those stays.
  shown <- plan(opened)
  expect_equal(shown$partition, c(NA, "g=a", "g=b", "g=c"))
  expect_true(all(shown$delete_files > 0))
  said <- expect_message(tbl <- icebergr_compact(opened, dry_run = FALSE), class = "icebergr_compacted")
  expect_equal(said$delete_files, sum(files$content != "data"))
  expect_equal(sorted(tbl), rows, ignore_attr = "row.names")
  expect_equal(unique(icebergr_files(tbl)$content), "data")
  expect_equal(icebergr_check(tbl)$problem, character())
  summary <- icebergr_snapshots(tbl)$summary[[nrow(icebergr_snapshots(tbl))]]
  expect_match(summary, "\"total-delete-files\":\"0\"", fixed = TRUE)
  tables <- stats::setNames(list(icebergr_collect(tbl)), paste(tbl$ident, collapse = "."))

  # A part of the table: what applies to the rest of it is still there, and still does.
  opened <- spark_copy("mor")
  part <- plan(opened, where = g == "a", dry_run = FALSE)
  expect_equal(sorted(part), rows, ignore_attr = "row.names")
  left <- icebergr_files(part)
  expect_true("equality_deletes" %in% left$content)
  expect_equal(plan(part)$partition, c("g=b", "g=c"))
  # The one for the partition is gone with the rows it was for, and can be named.
  one <- with(files, file_path[content == "equality_deletes" & partition %in% "g=a"])
  expect_length(one, 1L)
  expect_false(one %in% left$file_path)
  expect_equal(plan(opened, files = one)$partition, "g=a")
  expect_equal(sorted(suppressMessages(icebergr_compact(part, dry_run = FALSE))), rows, ignore_attr = "row.names")

  # Those that apply to nothing go, though no row is written.
  opened <- spark_copy("dangling")
  expect_setequal(icebergr_files(opened)$content, c("data", "position_deletes"))
  expect_message(shown <- icebergr_compact(opened), "would take 2 delete files out of the table, which apply to nothing")
  expect_equal(nrow(shown), 0L)
  idle <- with(icebergr_files(opened), file_path[content != "data"])
  expect_equal(nrow(plan(opened, files = idle)), 0L)
  expect_message(tbl <- icebergr_compact(opened, dry_run = FALSE), "Took 2 delete files out of the table")
  expect_equal(icebergr_files(tbl), icebergr_files(opened)[icebergr_files(opened)$content == "data", ])
  expect_equal(ids(tbl), setdiff(1:10, c(3, 6, 9)))
  tables[[paste(tbl$ident, collapse = ".")]] <- icebergr_collect(tbl)
  expect_engines_agree(file.path(engines(), "spark"), tables)
})

test_that("the rows of a file that a table has twice are kept twice", {
  opened <- spark_copy("twice", "odd")
  rows <- c(1, 2, 2, 3, 3, 4, 4)
  expect_equal(ids(opened), rows)
  files <- subset(icebergr_files(opened), content == "data")
  expect_equal(nrow(files), 2L)
  expect_length(unique(files$file_path), 1L)
  # Its size is right, and one of the two has a delete file.
  tbl <- icebergr_update_properties(opened, set = c("write.target-file-size-bytes" = files$file_size_in_bytes[[1]]))
  expect_equal(suppressMessages(icebergr_compact(tbl))$data_files, 2)
  tbl <- suppressMessages(icebergr_compact(tbl, dry_run = FALSE))
  expect_equal(ids(tbl), rows)
  expect_equal(icebergr_check(tbl)$problem, character())
  expect_equal(ids(suppressMessages(icebergr_delete(spark_copy("twice", "odd"), id == 2))), c(1, 3, 3, 4, 4))
})

test_that("any table that Spark made is read by every engine once it is compacted", {
  as_rows <- function(data) sort(do.call(paste, c(unname(lapply(data, as_engine_text)), sep = "|")))
  tables <- list()
  made <- Sys.glob(file.path(engines(), "spark", "db", "*", "metadata", "v1.metadata.json"))
  for (name in basename(dirname(dirname(made)))) {
    tbl <- spark_copy(name)
    files <- icebergr_files(tbl)
    compact <- function() suppressMessages(icebergr_compact(tbl, files = unique(files$file_path), dry_run = FALSE))
    before <- tryCatch(with_row_numbers(tbl), error = function(e) NULL)
    if (is.null(before)) {
      expect_error(compact(), "write.format.default|has been dropped since", info = name)
      next
    }
    tables[[name]] <- with_row_numbers(after <- compact())
    if (name == "upgraded") {
      # Its rows had no numbers yet. This commit gives them theirs, as Java's does.
      got <- as.list(tables[[name]])
      expect_true(all(is.na(before[["_row_id"]])))
      expect_equal(anyDuplicated(got[["_row_id"]]), 0L)
      commit <- max(icebergr_snapshots(after)$sequence_number)
      expect_true(all(got[["_last_updated_sequence_number"]] == commit))
      before <- before[1:3]
    }
    expect_equal(as_rows(tables[[name]][names(before)]), as_rows(before), info = name)
    now <- icebergr_files(after)
    expect_true(all(now$content == "data"), info = name)
    expect_length(intersect(now$file_path, files$file_path), 0L)
    expect_equal(icebergr_snapshots(after)$operation[[nrow(icebergr_snapshots(after))]], "replace")
    expect_equal(icebergr_check(after)$problem, character(), info = name)
    names(tables)[[length(tables)]] <- paste(after$ident, collapse = ".")
  }
  expect_gt(length(tables), 25L)
  expect_engines_agree(file.path(engines(), "spark"), tables)
})

test_that("what was appended between any two states of Spark's tables can be read by itself", {
  tables <- Sys.glob(file.path(engines(), "spark", "*", "*", "metadata", "v1.metadata.json"))
  tables <- tables[basename(dirname(dirname(dirname(tables)))) != "copies"]
  pairs <- 0L
  for (table in dirname(dirname(tables))) {
    catalog <- icebergr_catalog("directory", warehouse = file.path(engines(), "spark"))
    name <- paste(basename(dirname(table)), basename(table), sep = ".")
    tbl <- icebergr_table(catalog, name)
    history <- icebergr_snapshots(tbl)$snapshot_id
    # The ones in ORC and Avro, among others, are not read here at all.
    readable <- function(id) !inherits(try(icebergr_collect(icebergr_scan(tbl, snapshot_id = id)), silent = TRUE), "try-error")
    history <- Filter(readable, history)
    for (from in history) {
      for (to in history) {
        expect_incremental(tbl, from, to, info = paste(name, from, to))
        pairs <- pairs + 1L
      }
    }
  }
  expect_gt(pairs, 100L)
})

test_that("rows Spark deleted stay deleted", {
  kept <- setdiff(1:10, c(3, 6, 9))
  expect_equal(ids(spark_table("posdel")), kept)
  expect_equal(icebergr_count(spark_table("posdel")), 7)
  expect_equal(ids(spark_table("posdel"), filter = id > 5L), kept[kept > 5])
  expect_equal(ids(spark_table("dv")), kept)
  expect_equal(icebergr_count(spark_table("dv")), 7)
  expect_equal(ids(spark_table("eqdel")), 2)
  expect_equal(icebergr_count(spark_table("eqdel")), 1)
})

# --- What files hold that their table does not say --------------------------------

test_that("a timestamp reads in whichever unit and zone its file has", {
  when <- as.POSIXct(c("2026-01-02 03:04:05", "2026-01-03 00:00:00"), tz = "UTC")
  long_ago <- as.POSIXct("2000-01-01", tz = "UTC")
  for (name in c("ts_ms", "ts_ns", "tstz_ms", "tstz_ns")) {
    tbl <- spark_table(name)
    expect_equal(icebergr_collect(tbl)$ts, when, label = name)
    # Nor does a filter lose rows, whichever columns come back.
    expect_equal(ids(tbl, filter = ts > !!long_ago, select = "id"), 1:2, label = name)
    expect_equal(ids(tbl, filter = ts < !!long_ago), integer(), label = name)
    expect_equal(ids(tbl, filter = ts == !!when[2]), 2L, label = name)
    expect_equal(ids(tbl, filter = ts < !!when[2]), 1L, label = name)
    expect_equal(icebergr_count(icebergr_scan(tbl, filter = ts >= !!when[2])), 1, label = name)
  }
})

test_that("a table that cannot be read says why, and what can be done", {
  for (name in c("orc", "avro")) {
    e <- expect_error(icebergr_collect(spark_table(name)), class = "icebergr_error")
    expect_match(conditionMessage(e), paste("Reading a data file in", name, "format is not supported"))
    expect_match(conditionMessage(e), paste0("\\(data_file: .*[.]", name, "\\)"))
    expect_match(conditionMessage(e), "The data is intact")
    expect_match(conditionMessage(e), "rewrite_data_files")
  }
  # Java's readers do not know the column of such a delete either.
  tbl <- spark_table("eqdel_dropped")
  e <- expect_error(icebergr_collect(tbl), class = "icebergr_error")
  expect_match(conditionMessage(e), "a column that has been dropped since")
  # Dropping it made no snapshot, so both of them still have the column.
  snapshots <- icebergr_snapshots(tbl)
  snapshots <- snapshots$snapshot_id[order(snapshots$timestamp)]
  expect_equal(ids(tbl, snapshot_id = snapshots[1]), 1:3)
  expect_equal(ids(tbl, snapshot_id = snapshots[2]), 2L)
})

# --- Format version 3 -------------------------------------------------------------

test_that("the default of a v3 column fills files older than the column", {
  tbl <- spark_table("dflt")
  expect_equal(icebergr_collect(tbl)$n, c(7L, 7L, 7L))
  expect_equal(ids(tbl, filter = n == 7L), 1:3)
  expect_equal(ids(tbl, filter = is.na(n)), numeric())
  expect_equal(ids(tbl, filter = n != 7L), numeric())
})

test_that("a v3 table opens whatever types its columns have", {
  read <- function(name) {
    tbl <- spark_table(name)
    expect_length(icebergr_schema(tbl)$name, 2L)
    got <- icebergr_collect(tbl)
    got[order(got$id), ]
  }
  expect_equal(as.data.frame(read("unk")), data.frame(id = 1:3, u = NA))
  expect_equal(as.data.frame(read("variant")), data.frame(id = 1:3, v = NA_character_))
  points <- lapply(
    c("0101000000000000000000f03f0000000000000040", "0101000000000000000000e0bf0000000000805640"),
    function(x) as.raw(strtoi(substring(x, seq(1, 41, 2), seq(2, 42, 2)), 16L))
  )
  for (name in c("geom", "geog")) {
    got <- read(name)
    expect_equal(got$id, 1:6)
    expect_equal(unclass(got$g), c(list(NULL, NULL, NULL), points, list(NULL)), ignore_attr = TRUE)
  }
})

test_that("variants that Java wrote are JSON, also of types that JSON does not have", {
  got <- icebergr_collect(spark_table("variants"))
  expect_equal(got$v[order(got$id)], c(
    "{\"a\":{\"b\":true},\"b\":7,\"list\":[\"x\",2,null]}", "[\"x\",2,null]", "\"t\u00e9xt \\\"1\\\"\"", "-5",
    "9007199254740993", "0.5", "false", "null", "12345678901234567890.25", "\"2026-01-02\"",
    "\"2026-01-02T03:04:05.250001+00:00\"", "\"1969-12-31T23:59:59.000000\"", "\"AP8Q\"", NA
  ))
})

test_that("the rows of a v3 table have the numbers that Spark reads", {
  want <- utils::read.delim(file.path(engines(), "spark_rows.tsv"),
    header = FALSE, col.names = c("name", "id", "_row_id", "_last_updated_sequence_number"), check.names = FALSE
  )
  expect_equal(unique(want$name), c("dv", "moved", "vectors", "upgraded", "upgraded_on", "upgraded_twice"))
  for (name in unique(want$name)) {
    got <- icebergr_collect(icebergr_scan(spark_table(name), select = names(want)[-1L]))
    got <- as.data.frame(lapply(got, as.numeric), check.names = FALSE)
    of <- want[want$name == name, -1L]
    expect_equal(got[order(got$id), ], of[order(of$id), ], ignore_attr = "row.names", info = name)
  }
})

# --- Layouts, compression, references ---------------------------------------------

test_that("object-storage layouts and compressed metadata read", {
  tbl <- spark_table("objects")
  expect_equal(ids(tbl), 1:2)
  expect_equal(ids(tbl, filter = g == "b"), 2)
  expect_equal(ids(spark_table("zipped")), 1:2)
})

test_that("branches and tags with retention settings read, on both older versions", {
  for (name in c("refs_v1", "refs_v2")) {
    tbl <- spark_table(name)
    expect_equal(ids(tbl), 1:2)
    refs <- icebergr_refs(tbl)
    expect_setequal(refs$name, c("main", "audit", "v1.0"))
    expect_equal(ids(tbl, ref = "v1.0"), 1:2)
    expect_equal(ids(tbl, ref = "audit"), 1:2)
  }
})
