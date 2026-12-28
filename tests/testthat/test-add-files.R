# Parquet files that were there before the table. Those in the directory parquet are from pyarrow,
# which numbers no columns; see tests/engines/parquet_files.py.

local_table <- function(data, ..., env = parent.frame()) {
  catalog <- local_directory_catalog(env = env)
  icebergr_create_namespace(catalog, "db")
  icebergr_create_table(catalog, "db.t", data, ...)
}

add <- function(tbl, files, ...) suppressMessages(icebergr_add_files(tbl, files, ...))
rows <- function(x, ...) {
  got <- as.data.frame(icebergr_collect(x, ...))
  got[order(got$id), , drop = FALSE]
}

test_that("the rows of a file are the table's, whatever types they have", {
  skip_if_not_installed("hms")
  tbl <- local_table(foreign_types())
  file <- foreign_file("types")
  expect_message(after <- icebergr_add_files(tbl, file), "Added 1 file with 3 rows", class = "icebergr_rows_changed")
  got <- icebergr_collect(after, decimal = "character")

  number <- function(x) as.numeric(as.character(x))
  expect_identical(got$flag, c(TRUE, FALSE, NA))
  expect_identical(got$tiny, c(-1L, 127L, NA))
  expect_identical(got$small, c(-1L, 32767L, NA))
  expect_identical(got$byte, c(1L, 255L, NA))
  expect_equal(number(got$count), c(1, 65535, NA))
  expect_equal(number(got$n), c(-1, 2^31 - 1, NA))
  if (requireNamespace("bit64", quietly = TRUE)) {
    expect_equal(as.character(got$big), c("-1", "9007199254740993", NA))
  }
  expect_equal(got$single, c(-1.5, 0.25, NA))
  expect_equal(got$x, c(-1.5, 1e300, NA))
  expect_equal(got$price, c("-1.50", "99.99", NA))
  expect_equal(got$day, as.Date(c("2026-12-01", "2026-12-02", NA)))
  expect_equal(as.numeric(got$clock), c(3723.000004, 86399.999999, NA))
  at <- as.POSIXct(c("2026-12-01 12:30:00", "1969-12-31 23:59:59", NA), tz = "UTC") + c(0.25, 0, 0)
  expect_equal(as.numeric(got$local), as.numeric(at))
  expect_equal(as.numeric(got$at), as.numeric(at))
  expect_equal(got$name, c("b", "\u00e9", NA))
  expect_equal(got$long_name, got$name)
  expect_equal(got$level, c("low", "high", NA))
  expect_equal(lapply(got$raw, identity), list(as.raw(0:1), raw(), NULL))
  expect_equal(lapply(got$four, identity), list(charToRaw("abcd"), as.raw(rep(255, 4)), NULL))
  expect_equal(lapply(got$many, number), list(c(1, 2), numeric(), numeric()))
  expect_equal(got$place$lat, c(1.5, NA, NA))
  expect_equal(got$place$tag, c("a", "b", NA))
  expect_equal(got$scores[[1]]$key, "a")
  expect_equal(number(got$scores[[1]]$value), 1)

  # It is where it was, and the table says what is in it.
  files <- icebergr_files(after)
  expect_equal(files$file_path, icebergr:::as_iceberg_location(normalizePath(file)))
  expect_equal(files$file_size_in_bytes, file.size(file))
  expect_equal(files$record_count, 3)
  stats <- files$column_stats[[1]]
  of <- function(column, what) stats[[what]][stats$column == column]
  expect_equal(c(of("n", "lower_bound"), of("n", "upper_bound")), c("-1", "2147483647"))
  expect_equal(c(of("price", "lower_bound"), of("name", "upper_bound")), c("-1.50", "\u00e9"))
  expect_equal(c(of("name", "value_count"), of("name", "null_count")), c(3, 1))
  expect_true("schema.name-mapping.default" %in% icebergr_properties(after)$name)
  expect_equal(nrow(icebergr_check(after)), 0)
  # The handle that was passed in is as it was.
  expect_equal(icebergr_count(tbl), 0)
})

test_that("variants and places are the table's as well", {
  skip_if_not_installed("blob")
  data <- tibble::tibble(id = 1L, v = "1", place = blob::blob(as.raw(1)))
  made <- function(v = "variant", place = "geometry", env = parent.frame()) {
    local_table(data, types = c(v = v, place = place), format_version = 3, env = env)
  }
  # DuckDB has put parts of the variants into columns of their own.
  file <- foreign_file("variants")
  tbl <- add(made(), file)
  got <- rows(tbl)
  expect_equal(got$v, c('{"a":1,"b":"x","c":[1,2]}', '{"a":"two","b":"y"}', NA, '"text"'))
  wkb <- function(x, y) c(as.raw(c(1, 1, 0, 0, 0)), writeBin(c(x, y), raw(), endian = "little"))
  expect_equal(lapply(got$place, identity), list(wkb(1, 2), wkb(2, 2), wkb(3, 2), NULL))
  stats <- icebergr_files(tbl)$column_stats[[1]]
  expect_equal(stats$column, names(data))
  expect_equal(stats$value_count, c(4, 4, 4))
  expect_equal(stats$null_count, c(0, 1, 1))
  expect_equal(is.na(stats$upper_bound), c(FALSE, TRUE, FALSE))
  expect_equal(nrow(icebergr_check(tbl)), 0)
  expect_equal(rows(icebergr_scan(tbl, filter = is.na(place)))$id, 4L)

  # The rows are like any others.
  tbl <- suppressMessages(icebergr_delete(tbl, id == 1))
  expect_equal(rows(tbl)$v, got$v[-1])
  expect_equal(rows(suppressMessages(icebergr_append(tbl, tibble::as_tibble(got[1, ]))))$v, got$v)

  refused <- function(tbl, why, instead) {
    error <- expect_error(add(tbl, file), why, fixed = TRUE)
    expect_match(conditionMessage(error), instead, fixed = TRUE)
  }
  append <- "icebergr_append() takes the rows"
  refused(made(v = "string"), "\"v\" is variant, and the table's is string", append)
  refused(made(place = "binary"), "\"place\" is geometry(OGC:CRS84), and the table's is binary", append)
  refused(made(place = "geometry(srid:3857)"), "geometry(OGC:CRS84), and the table's is geometry(srid:3857)", append)
  refused(made(place = "geography"), "geometry(OGC:CRS84), and the table's is geography(OGC:CRS84, spherical)", append)
  refused(made(v = "unknown"), "\"v\" is variant, and the table's is unknown", "icebergr_update_schema() gives it a type")
  st <- tibble::tibble(id = 1L, v = data.frame(metadata = 1), place = data$place)
  refused(
    local_table(st, types = c(place = "geometry"), format_version = 3), "\"v\" is variant, and the table's is struct", append
  )
  expect_error(add(local_table(data["id"]), file), "columns that the table does not have: \"v\", \"place\"", fixed = TRUE)
})

test_that("a variant in another column is told from what it is in", {
  data <- tibble::tibble(
    id = 1:2, st = tibble::tibble(v = c('{"a":1}', NA)), v = c("2", "[3]"),
    more = tibble::tibble(v = c("true", "4"), n = 1:2), many = list(c("1", '"x"'), NULL)
  )
  types <- c(st.v = "variant", v = "variant", more.v = "variant", many.element = "variant")
  from <- icebergr_append(local_table(data, types = types, format_version = 3), data)
  file <- withr::local_tempfile(fileext = ".parquet")
  file.copy(icebergr_files(from)$file_path, file)
  tbl <- add(local_table(data, types = types, format_version = 3), file)
  expect_equal(rows(tbl), rows(from))
  expect_equal(nrow(icebergr_check(tbl)), 0)

  refused <- function(data, types, why) {
    expect_error(add(local_table(data, types = types, format_version = 3), file), why, fixed = TRUE)
  }
  flat <- data
  flat$st <- "1"
  refused(flat, c(st = "variant", types[-1]), "\"st\" is struct, and the table's is variant")
  refused(data, types[-1], "\"st.v\" is variant, and the table's is string")
  refused(data, types[-4], "\"many.element\" is variant, and the table's is string")
})

test_that("a filter finds the rows of a file that was added", {
  tbl <- add(local_table(data.frame(id = 1L, name = "", x = 1)), foreign_file("groups"))
  data <- data.frame(
    id = 1:6, name = c("a", "b", "c", strrep(c("x", "y", "z"), 100)), x = c(1, NaN, NA, 4, 5, 6)
  )
  expect_equal(rows(tbl), data)
  expect_filters_agree(tbl, data, rlang::exprs(
    id > 4, id == 4, name == !!strrep("z", 100), name > "x", name <= "c", x > 3, !(x > 3),
    is.na(x), is.nan(x), !is.na(x), x %in% c(1, 6), id %in% 2:5 & x < 5
  ))
})

test_that("rows of a file that was added change like any others, and the file stays", {
  file <- foreign_file("groups")
  tbl <- add(local_table(data.frame(id = 1L, name = "", x = 1)), file)
  tbl <- suppressMessages(icebergr_delete(tbl, x > 5))
  tbl <- suppressMessages(icebergr_upsert(tbl, data.frame(id = c(1L, 9L), name = "new", x = 0), by = "id"))
  got <- rows(tbl)
  expect_equal(got$id, c(1:5, 9L))
  expect_equal(got$x, c(0, NaN, NA, 4, 5, 0))
  expect_true(file.exists(file))
  expect_equal(nrow(rows(icebergr_scan(tbl, snapshot_id = icebergr_snapshots(tbl)$snapshot_id[[1]]))), 6)

  # Its columns can get other names, too.
  tbl <- icebergr_update_schema(tbl, rename = c(label = "name"), drop = "x")
  expect_equal(rows(tbl)$label[2:5], c("b", "c", strrep(c("x", "y"), 100)))
})

test_that("a column can stand in the names of the directories", {
  dir <- withr::local_tempdir()
  places <- c(
    "region=north/year=2026/part-0.parquet", "region=a%2Fb%3D%C3%A9/year=2027/part-0.parquet",
    "region=__HIVE_DEFAULT_PARTITION__/year=__HIVE_DEFAULT_PARTITION__/part-0.parquet"
  )
  # Only the directories right above a file are about its rows.
  files <- vapply(file.path("run=7", "export", places), foreign_file, "", name = "part", dir = dir)
  data <- data.frame(id = 1L, amount = 1, kind = "", sold = Sys.Date(), gone = "", region = "", year = 1)
  tbl <- local_table(data, partition_by = c("region", "year"))
  expect_message(tbl <- icebergr_add_files(tbl, files), "Added 3 files with 6 rows")
  got <- icebergr_collect(icebergr_scan(tbl, filter = id == 1L))
  got <- got[order(got$year), ]
  expect_equal(got$region, c("north", "a/b=\u00e9", NA))
  expect_equal(got$year, c(2026, 2027, NA))
  expect_equal(got$amount, c(1.5, 1.5, 1.5))

  # A filter on such a column leaves out the other files.
  north <- icebergr_scan(tbl, filter = region == "north")
  expect_equal(nrow(icebergr_scan_plan(north)), 1)
  expect_equal(icebergr_count(north), 2)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(year))), 2)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = year > 2026)), 2)
  tbl <- suppressMessages(icebergr_delete(tbl, region == "north" & id == 1))
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = region == "north")), 1)

  expect_error(add(local_table(data), files[[1]]), "no column \"region\".*partition the table by it: .*add = \"region\"")
  expect_error(
    add(local_table(data[-6], partition_by = "year"), files[[1]]),
    "a directory for one value of \"region\", which is neither a column of the file nor of the table"
  )
  wrong <- foreign_file("part", "region=north/year=soon/part-0.parquet")
  expect_error(add(local_table(data, partition_by = c("region", "year")), wrong), "\"soon\" for \"year\", which is not a double")
  expect_error(
    add(local_table(data, partition_by = c("region", "year"), required = "year"), files[[3]]),
    "no column \"year\", and the table needs a value of it in every row"
  )
})

test_that("what the file records tells its partition", {
  data <- data.frame(id = 1L, amount = 1, kind = "", sold = Sys.Date(), gone = "")
  by <- c("kind", "truncate(10, id)", "month(sold)", "bucket(4, kind)", "void(sold)", "gone")
  for (properties in list(NULL, c("write.metadata.metrics.default" = "none"))) {
    tbl <- add(local_table(data, partition_by = by, properties = properties), foreign_file("part"))
    # The same rows, written by icebergr, are the reference.
    same <- icebergr_append(tbl, icebergr_collect(tbl))
    files <- icebergr_files(same)
    expect_equal(files$partition[[1]], files$partition[[2]])
    expect_match(files$partition[[1]], "kind=a/id_trunc=0/sold_month=2026-12/kind_bucket=")
    expect_equal(icebergr_count(icebergr_scan(same, filter = kind == "a" & sold > as.Date("2026-12-24"))), 2)
    if (!is.null(properties)) expect_true(all(is.na(files$column_stats[[1]]$value_count)))
  }

  refused <- function(name, data, by, why) {
    tbl <- local_table(data, partition_by = by)
    expect_error(add(tbl, foreign_file(name)), why, info = paste(name, by))
  }
  refused("part", data, "day(sold)", "same partition of the table, and its values of \"sold\" are from 2026-12-01 to 2026-12-31")
  refused("part", data, "bucket(4, id)", "values of \"id\" are from 1 to 2")
  refused("part", data, "amount", "some have a value in \"amount\" and some do not")
  # It has the same value everywhere, or that and NaN.
  refused("more", data.frame(id = 1L, note = "", other = 1), "other", "no file says whether it has NaN in \"other\"")
  refused("silent", data.frame(id = 1L, note = ""), "note", "does not say whether values are missing in \"note\"")
  refused("int96", data.frame(id = 1L, at = Sys.time()), "day(at)", "does not say .* \"at\"")
})

test_that("a file that is not one of the table is refused, with the reason", {
  two <- data.frame(id = 1L, note = "")
  refused <- function(name, data, why, ...) {
    tbl <- local_table(data, ...)
    good <- if (identical(data, two)) foreign_file("silent")
    error <- expect_error(add(tbl, c(good, foreign_file(name))), why, info = name)
    expect_match(conditionMessage(error), paste0(name, ".parquet\" cannot be added: "), fixed = TRUE)
    # None is added if one cannot be.
    expect_equal(icebergr_count(icebergr_reload(tbl)), 0)
    expect_equal(nrow(icebergr_properties(icebergr_reload(tbl))), 0)
  }
  at <- data.frame(id = 1L, at = Sys.time())
  refused("milliseconds", at, "\"at\" has times in milliseconds, and the table's are in microseconds")
  refused("nanoseconds", at, "\"at\" has times in nanoseconds")
  refused("clock", data.frame(id = 1L, clock = 1), "times in milliseconds", types = c(clock = "time"))
  refused("unsigned", data.frame(id = 1), "\"id\" is an unsigned integer, and the table's is double")
  refused("text", two, "\"id\" is string, and the table's is int")
  refused("types", data.frame(flag = 1L), "columns that the table does not have: \"tiny\", \"small\"")
  refused("more", two, "a column that the table does not have: \"other\".*icebergr_update_schema\\(\\) adds")
  refused("ids", data.frame(note = "", id = 1L), "no column \"note\", and the table needs a value", required = "note")
  refused("more", cbind(two, other = 1), "has missing values in \"note\", and the table allows none", required = "note")
  # Whoever counts its columns as pyarrow once did has other numbers than the table.
  refused("silent", data.frame(note = "", id = 1L), "does not say whether it has missing values in \"note\"", required = "note")
  refused("numbered", two, "\"note\" does not have the number that it has in the table")
  # Narrower than what is in the file.
  refused("part", data.frame(id = 1L, amount = 1, kind = "", sold = Sys.Date(), gone = ""),
    "\"amount\" is double, and the table's is float",
    types = c(amount = "float")
  )

  tbl <- local_table(two)
  text <- withr::local_tempfile(lines = "id,note", fileext = ".parquet")
  expect_error(add(tbl, text), "not a Parquet file that can be read")
  file.create(nothing <- withr::local_tempfile(fileext = ".parquet"))
  expect_error(add(tbl, nothing), "not a Parquet file that can be read")
})

test_that("a column that the file does not have is NA in its rows", {
  tbl <- add(local_table(data.frame(id = 1L, note = "", more = 1)), foreign_file("silent"))
  expect_equal(rows(tbl), data.frame(id = 1:3, note = c("a", "b", NA), more = NA_real_))
  # What the file does not count, nobody takes for zero.
  expect_equal(rows(icebergr_scan(tbl, filter = is.na(note)))$id, 3L)
  expect_equal(rows(icebergr_scan(tbl, filter = note == "b"))$id, 2L)
})

test_that("times as Spark writes them are read as what they are", {
  tbl <- add(local_table(data.frame(id = 1L, at = Sys.time())), foreign_file("int96"))
  at <- as.POSIXct(c("2026-12-01 12:30:00", "1969-12-31 23:59:59", NA), tz = "UTC") + c(0.25, 0, 0)
  expect_equal(as.numeric(rows(tbl)$at), as.numeric(at))
  expect_equal(rows(icebergr_scan(tbl, filter = at < as.POSIXct("2000-01-01", tz = "UTC")))$id, 2L)
  # Their smallest and largest value are in no order that anybody defined.
  stats <- icebergr_files(tbl)$column_stats[[1]]
  expect_true(is.na(stats$lower_bound[stats$column == "at"]))
})

test_that("a file that numbers its columns as the table does needs no names", {
  tbl <- add(local_table(data.frame(note = "", id = 1L)), foreign_file("numbered"))
  expect_equal(rows(tbl), data.frame(note = c("a", "b", NA), id = 1:3))
  expect_equal(nrow(icebergr_properties(tbl)), 0)
  # Files of another table with the same columns do, also in directories for its partitions.
  other <- icebergr_write(local_directory_catalog(), "db.o", data.frame(note = "z", id = 4L), partition_by = "bucket(2, id)")
  tbl <- add(tbl, icebergr_files(other)$file_path)
  expect_equal(rows(tbl)$note, c("a", "b", NA, "z"))
})

test_that("a file has the names that its columns had when it was written", {
  tbl <- add(local_table(data.frame(id = 1L, note = "")), foreign_file("silent"))
  tbl <- icebergr_update_schema(tbl, rename = c(remark = "note"), add = data.frame(other = 1))
  tbl <- add(tbl, foreign_file("more"))
  expect_equal(rows(tbl)$remark, rep(c("a", "b", NA), each = 2))
  expect_equal(sort(rows(tbl)$other), c(1.5, 2.5, 3.5))
})

test_that("no file is in a table twice", {
  tbl <- local_table(data.frame(id = 1L))
  file <- foreign_file("ids")
  # Not even if it is named twice, however.
  tbl <- add(tbl, c(file, file.path(dirname(file), ".", basename(file)), paste0("file://", normalizePath(file))))
  expect_equal(rows(tbl)$id, 1:3)
  error <- expect_error(add(tbl, c(foreign_file("ids"), file)), "The table has this file already",
    class = "icebergr_already_exists"
  )
  # What the message says to do instead works, however the paths are written.
  advice <- regmatches(conditionMessage(error), regexpr("setdiff[(].*", conditionMessage(error)))
  for (files in c(file, normalizePath(file), file.path(dirname(file), ".", basename(file)))) {
    expect_equal(eval(parse(text = advice)), character(), info = files)
  }
  files <- basename(c(file, foreign_file("more", dir = dirname(file))))
  new <- withr::with_dir(dirname(file), eval(parse(text = advice)))
  expect_equal(basename(new), files[[2]])
  # Once its rows are gone it can come again.
  tbl <- suppressMessages(icebergr_delete(tbl, TRUE))
  expect_equal(rows(add(tbl, file))$id, 1:3)
})

test_that("processes that add the same files add each of them once", {
  skip_on_cran()
  tbl <- local_table(data.frame(id = 1L))
  icebergr_update_properties(tbl, set = c("commit.retry.num-retries" = "30"))
  dir <- withr::local_tempdir()
  files <- vapply(sprintf("%d.parquet", 1:6), foreign_file, "", name = "ids", dir = dir)
  said <- in_processes(4, c(
    "catalog <- icebergr_catalog('directory', warehouse = a[[1]])",
    "added <- 0",
    "for (file in list.files(a[[2]], full.names = TRUE)) repeat {",
    "  tbl <- icebergr_table(catalog, 'db.t')",
    "  done <- tryCatch(suppressMessages(icebergr_add_files(tbl, file)), error = function(e) e)",
    "  if (inherits(done, 'icebergr_table')) added <- added + 1",
    "  if (inherits(done, c('icebergr_table', 'icebergr_already_exists'))) break",
    "  if (!inherits(done, 'icebergr_concurrent_commit')) stop(done)",
    "}",
    "cat(added)"
  ), args = c(tbl$catalog$warehouse, dir))
  expect_equal(sum(as.numeric(said)), 6)
  tbl <- icebergr_reload(tbl)
  expect_equal(sort(basename(icebergr_files(tbl)$file_path)), sprintf("%d.parquet", 1:6))
  expect_equal(icebergr_count(tbl), 18)
})

test_that("a change of the columns is in the way, and other rows are not", {
  tbl <- local_table(data.frame(id = 1L))
  icebergr_append(tbl, data.frame(id = 9L))
  tbl <- add(tbl, foreign_file("ids"))
  expect_equal(rows(tbl)$id, c(1:3, 9L))
  icebergr_update_schema(tbl, add = data.frame(note = ""))
  expect_error(add(tbl, foreign_file("ids")), "changed the table's columns since", class = "icebergr_concurrent_commit")
  expect_equal(rows(add(icebergr_reload(tbl), foreign_file("ids")))$id, c(1L, 1:3, 2:3, 9L)[c(1, 2, 3, 5, 4, 6, 7)])
})

test_that("files go to a branch, and leave a note", {
  tbl <- icebergr_create_branch(icebergr_append(local_table(data.frame(id = 1L)), data.frame(id = 9L)), "new")
  tbl <- add(tbl, foreign_file("ids"), branch = "new", properties = c(source = "export"))
  expect_equal(rows(tbl)$id, 9L)
  expect_equal(rows(icebergr_scan(tbl, ref = "new"))$id, c(1:3, 9L))
  expect_match(icebergr_snapshots(tbl)$summary[[2]], "\"source\":\"export\"", fixed = TRUE)
  # It has the first file only where that is.
  expect_error(add(tbl, icebergr_files(tbl)$file_path, branch = "new"), class = "icebergr_already_exists")
  expect_error(add(tbl, foreign_file("ids"), branch = "old"), "no branch \"old\"")
})

test_that("files without rows, and no files, change nothing", {
  tbl <- local_table(data.frame(id = 1L, note = ""))
  expect_message(same <- icebergr_add_files(tbl, foreign_file("empty")), "None of the files has any rows")
  expect_identical(same, tbl)
  expect_message(same <- icebergr_add_files(tbl, character()), "`files` is empty")
  expect_identical(same, tbl)
  expect_equal(nrow(icebergr_snapshots(icebergr_reload(tbl))), 0)

  said <- tryCatch(icebergr_add_files(tbl, c(foreign_file("empty"), foreign_file("silent"))),
    icebergr_rows_changed = identity
  )
  expect_match(conditionMessage(said), "Added 1 file with 3 rows.*1 file without rows left out")
  expect_equal(c(said$added, said$files_added, said$files_empty), c(3, 1, 1))
})

test_that("what is not a list of files is an error that says so", {
  tbl <- local_table(data.frame(id = 1L))
  dir <- withr::local_tempdir()
  expect_error(icebergr_add_files(tbl, 1), "`files` must be the paths of Parquet files")
  expect_error(icebergr_add_files(tbl, NA_character_), "`files` must be the paths")
  expect_error(icebergr_add_files(tbl, dir), "this is a directory.*list[.]files\\(")
  missing <- expect_error(icebergr_add_files(tbl, file.path(dir, c("a.parquet", "b.parquet"))),
    "There is no file .*a.parquet.*b.parquet",
    class = "icebergr_not_found"
  )
  expect_equal(as.character(missing$call[[1]]), "icebergr_add_files")
  error <- expect_error(icebergr_add_files(tbl, foreign_file("text")))
  expect_equal(as.character(error$call[[1]]), "icebergr_add_files")
  if (!"s3" %in% icebergr_spec_support()$storage) {
    expect_error(icebergr_add_files(tbl, "s3://bucket/a.parquet"), "without the optional \"s3\" feature")
  }
})

test_that("a file that was added goes when the table is purged", {
  tbl <- local_table(data.frame(id = 1L))
  file <- foreign_file("ids")
  add(tbl, file)
  icebergr_drop_table(tbl$catalog, "db.t", purge = TRUE)
  expect_false(file.exists(file))
})
