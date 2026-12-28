# Rows for DuckDB, and back.

local_duckdb <- function(env = parent.frame()) {
  skip_if_not_installed("DBI", "1.2.0")
  skip_if_not_installed("duckdb", "2.0.0")
  con <- suppressMessages(DBI::dbConnect(duckdb::duckdb()))
  withr::defer(DBI::dbDisconnect(con), envir = env)
  # Nothing here may need what DuckDB downloads.
  DBI::dbExecute(con, "SET autoinstall_known_extensions = false")
  con
}

ask_duckdb <- function(con, ...) DBI::dbGetQuery(con, paste0(...))

# Tables of DuckDB, as "database.schema.name rows".
in_duckdb <- function(con) {
  found <- ask_duckdb(con, "SELECT database_name AS d, schema_name AS s, table_name AS t FROM duckdb_tables()")
  sort(paste(found$d, found$s, found$t, sep = "."))
}

test_that("every type arrives as it is, and comes back", {
  con <- local_duckdb()
  catalog <- local_directory_catalog()
  data <- tibble::tibble(
    yes = c(TRUE, NA, FALSE), int = c(1L, NA, -3L), long = c("9007199254740993", NA, "-5"),
    float = c(1.5, NA, -0.25), double = c(0.1, NaN, NA), dec = c("12345678901234567890.12", NA, "-0.01"),
    day = as.Date(c("2026-01-02", NA, "1890-05-06")),
    local = as.POSIXct(c("2026-07-01 12:00:00.123457", NA, "1950-01-01 00:00:00"), tz = "UTC"),
    zoned = as.POSIXct(c("2026-07-01 12:00:00.123457", NA, "1950-01-01 00:00:00"), tz = "UTC"),
    text = c("a", NA, "\u00e9"), id = c("f79c3e09-677c-4bbd-a479-3f349cb785e7", NA, "00000000-0000-0000-0000-000000000001"),
    place = data.frame(lat = c(1.5, NA, 2), name = c("x", "y", NA)),
    tags = list(1:3, NULL, integer()), prices = list(c("1.10", "2.20"), NULL, "3.30")
  )
  tbl <- icebergr_write(catalog, "db.t", data, types = c(
    long = "long", float = "float", dec = "decimal(38, 2)", local = "timestamp", id = "uuid",
    prices.element = "decimal(9, 2)"
  ))
  expect_identical(expect_invisible(icebergr_to_duckdb(tbl, con, "t")), "t")
  types <- ask_duckdb(con, "SELECT column_name AS name, data_type AS type FROM duckdb_columns() WHERE table_name = 't'")
  expect_equal(types$name, names(data))
  expect_equal(types$type, c(
    "BOOLEAN", "INTEGER", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL(38,2)", "DATE", "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE", "VARCHAR", "UUID", "STRUCT(lat DOUBLE, \"name\" VARCHAR)", "INTEGER[]",
    "DECIMAL(9,2)[]"
  ))
  as_text <- ask_duckdb(con, "SELECT long::VARCHAR AS long, dec::VARCHAR AS dec, id::VARCHAR AS id,
    local::VARCHAR AS local, epoch_us(zoned)::VARCHAR AS zoned FROM t")
  expect_equal(as_text$long, data$long)
  expect_equal(as_text$dec, data$dec)
  expect_equal(as_text$id, data$id)
  expect_equal(as_text$local, c("2026-07-01 12:00:00.123457", NA, "1950-01-01 00:00:00"))
  expect_equal(as_text$zoned, c("1782907200123457", NA, "-631152000000000"))
  expect_equal(ask_duckdb(con, "SELECT isnan(double) AS nan FROM t")$nan, c(FALSE, TRUE, NA))

  # DuckDB has a uuid as text in Arrow, and everything else has its type.
  back <- icebergr_write(catalog, "db.back", DBI::dbGetQueryArrow(con, "SELECT * FROM t"))
  want <- icebergr_schema(tbl)
  expect_equal(icebergr_schema(back)$type, sub("uuid", "string", want$type))
  exact <- function(x) icebergr_collect(x, decimal = "character")
  expect_equal(exact(back), exact(tbl))
  again <- icebergr_append(tbl, DBI::dbGetQueryArrow(con, "SELECT * FROM t WHERE int = 1"))
  expect_equal(exact(icebergr_scan(again, filter = int == 1)), exact(tbl)[c(1, 1), ])
})

test_that("a map is a map in DuckDB", {
  con <- local_duckdb()
  catalog <- local_namespace()
  schema <- nanoarrow::na_struct(list(
    id = nanoarrow::na_int32(),
    scores = nanoarrow::na_map(nanoarrow::na_string(nullable = FALSE), nanoarrow::na_double())
  ))
  rows <- tibble::tibble(
    id = 1:3,
    scores = list(data.frame(key = c("k", "l"), value = c(1.5, NA)), NULL, data.frame(key = character(), value = double()))
  )
  tbl <- icebergr_append(icebergr_create_table(catalog, "db.t", schema), rows)
  icebergr_to_duckdb(tbl, con, "t")
  got <- ask_duckdb(con, "SELECT typeof(scores) AS type, scores['k'] AS k, cardinality(scores) AS n FROM t")
  expect_equal(got$type, rep("MAP(VARCHAR, DOUBLE)", 3))
  expect_equal(got$k, c(1.5, NA, NA))
  expect_equal(as.numeric(got$n), c(2, NA, 0))
  back <- icebergr_write(catalog, "db.back", DBI::dbGetQueryArrow(con, "SELECT * FROM t"))
  expect_equal(icebergr_schema(back)$type, icebergr_schema(tbl)$type)
  expect_equal(icebergr_collect(back), icebergr_collect(tbl))
})

test_that("variants and geometries are DuckDB's own, there and back", {
  con <- local_duckdb()
  catalog <- local_directory_catalog()
  point <- function(x, y) c(as.raw(c(1, 1, 0, 0, 0)), writeBin(c(x, y), raw(), endian = "little"))
  data <- tibble::tibble(
    id = 1:3, v = c("{\"a\":1,\"b\":[1.5,\"x\"]}", "\"text\"", NA), place = list(point(1, 2), NULL, point(3, 4.5)), u = NA,
    st = tibble::tibble(v = c("7", NA, "[]"), n = 1:3)
  )
  types <- c(v = "variant", place = "geometry", u = "unknown", st.v = "variant")
  tbl <- icebergr_write(catalog, "db.t", data, types = types, format_version = 3)
  icebergr_to_duckdb(tbl, con, "t")
  types <- ask_duckdb(con, "SELECT data_type AS type FROM duckdb_columns() WHERE table_name = 't'")$type
  expect_equal(types, c("INTEGER", "VARIANT", "GEOMETRY", "\"NULL\"", "STRUCT(v VARIANT, n INTEGER)"))
  got <- ask_duckdb(con, "SELECT v::VARCHAR AS v, v.b[1]::DOUBLE AS b, place::VARCHAR AS place, u, st.v::VARCHAR AS st FROM t")
  expect_equal(got$v, c("{'a': 1, 'b': [1.5, x]}", "text", NA))
  expect_equal(got$b, c(1.5, NA, NA))
  expect_equal(got$place, c("POINT (1 2)", NA, "POINT (3 4.5)"))
  expect_true(all(is.na(got$u)))
  expect_equal(got$st, c("7", NA, "[]"))

  back <- icebergr_append(tbl, DBI::dbGetQueryArrow(con, "SELECT * FROM t"))
  rows <- icebergr_collect(back)
  expect_equal(rows[order(rows$id), ], icebergr_collect(tbl)[rep(1:3, each = 2), ])
  new <- icebergr_write(catalog, "db.new", DBI::dbGetQueryArrow(con, "SELECT * FROM t"), format_version = 3)
  expect_equal(icebergr_schema(new)$type[-3L], icebergr_schema(tbl)$type[-3L])
  # DuckDB does not say where on earth the points are.
  expect_equal(icebergr_schema(new)$type[[3L]], "geometry(srid:0)")
  expect_equal(icebergr_collect(new), icebergr_collect(tbl))
})

test_that("a scan is handed over with its filter, names and limit", {
  con <- local_duckdb()
  tbl <- local_fixture_table(rows = 50)
  scan <- icebergr_scan(tbl, filter = id > 1010, select = c("id", value = "amount"), limit = 20)
  icebergr_to_duckdb(scan, con, "few")
  expect_equal(ask_duckdb(con, "SELECT * FROM few"), as.data.frame(scan))
  scan <- suppressMessages(icebergr_scan(tbl, filter = nchar(event) > 5, unsupported = "local"))
  icebergr_to_duckdb(scan, con, "long")
  got <- ask_duckdb(con, "SELECT id, event FROM long")
  expect_equal(got, as.data.frame(scan)[c("id", "event")])

  icebergr_to_duckdb(icebergr_scan(tbl, filter = id < 0), con, "none")
  expect_equal(ask_duckdb(con, "SELECT * FROM none")$id, integer())
  expect_equal(names(ask_duckdb(con, "SELECT * FROM none")), names(tbl))
})

test_that("a dplyr pipeline goes on in DuckDB", {
  con <- local_duckdb()
  skip_if_not_installed("dplyr")
  skip_if_not_installed("tidyselect")
  skip_if_not_installed("dbplyr")
  withr::local_package("dplyr", warn.conflicts = FALSE)
  tbl <- local_fixture_table(rows = 50)
  lazy <- tbl |>
    filter(id <= 40) |>
    select(event, value = amount) |>
    icebergr_to_duckdb(con, "events") |>
    tbl(src = con) |>
    group_by(event) |>
    summarise(top = max(value, na.rm = TRUE)) |>
    arrange(event)
  want <- collect(tbl) |>
    filter(id <= 40) |>
    group_by(event) |>
    summarise(top = max(amount)) |>
    arrange(event)
  expect_equal(collect(lazy), want)
  out <- icebergr_write(local_directory_catalog(), "db.tops", DBI::dbGetQueryArrow(con, dbplyr::sql_render(lazy)))
  expect_equal(collect(out), want)
})

test_that("many rows pass in parts, in order, and leave no files", {
  con <- local_duckdb()
  local_mocked_bindings(duckdb_part_bytes = 1e5)
  data <- data.frame(id = 1:100000, text = as.character(100000:1))
  tbl <- icebergr_write(local_directory_catalog(), "db.t", data)
  parts <- 0
  local_mocked_bindings(rs_reader_parquet = function(...) {
    parts <<- parts + 1
    rust(.Call(wrap__rs_reader_parquet, ...))
  })
  icebergr_to_duckdb(tbl, con, "t")
  expect_gt(parts, 4)
  expect_identical(ask_duckdb(con, "SELECT * FROM t"), data)
  expect_length(list.files(tempdir(), "^icebergr-.*parquet$"), 0L)
})

test_that("a name that is taken is refused, or replaced once every row is there", {
  con <- local_duckdb()
  tbl <- local_fixture_table(rows = 5)
  count <- function(name) ask_duckdb(con, "SELECT count(*) AS n FROM ", name)$n
  icebergr_to_duckdb(tbl, con, "t")
  expect_error(icebergr_to_duckdb(tbl, con, "t"), "has a table `t` already", fixed = TRUE)
  expect_error(icebergr_to_duckdb(tbl, con, "T"), "has a table `T` already", fixed = TRUE)
  expect_error(icebergr_to_duckdb(tbl, con, "t", temporary = FALSE), "overwrite = TRUE", fixed = TRUE)
  icebergr_to_duckdb(head(tbl, 3), con, "t", overwrite = TRUE)
  expect_equal(count("t"), 3)

  # What is in the database itself is not replaced by a temporary table.
  icebergr_to_duckdb(tbl, con, "kept", temporary = FALSE)
  expect_error(icebergr_to_duckdb(tbl, con, "kept"), "already", fixed = TRUE)
  icebergr_to_duckdb(head(tbl, 2), con, "kept", overwrite = TRUE)
  expect_equal(count("kept"), 2)
  expect_equal(count("memory.main.kept"), 10)
  icebergr_to_duckdb(head(tbl, 4), con, "kept", temporary = FALSE, overwrite = TRUE)
  expect_equal(count("kept"), 2)
  expect_equal(count("memory.main.kept"), 4)

  # A read that fails leaves the old one, and nothing else.
  file <- sub("^file://", "", icebergr_files(tbl)$file_path[[2]])
  file.rename(file, paste0(file, ".away"))
  before <- in_duckdb(con)
  expect_error(icebergr_to_duckdb(tbl, con, "t", overwrite = TRUE), class = "icebergr_error")
  expect_error(icebergr_to_duckdb(tbl, con, "new"), class = "icebergr_error")
  expect_equal(in_duckdb(con), before)
  expect_equal(count("t"), 3)
  expect_length(list.files(tempdir(), "^icebergr-.*parquet$"), 0L)
})

test_that("names of all kinds are for DuckDB to have", {
  con <- local_duckdb()
  tbl <- local_fixture_table(rows = 5)
  icebergr_to_duckdb(tbl, con, "a.b \"c\" 'd'")
  expect_true("temp.main.a.b \"c\" 'd'" %in% in_duckdb(con))
  DBI::dbExecute(con, "CREATE SCHEMA s")
  DBI::dbExecute(con, "ATTACH ':memory:' AS other")
  for (name in list(DBI::Id("s", "x"), DBI::Id("other", "y"), DBI::Id(catalog = "other", schema = "main", table = "z"))) {
    expect_identical(icebergr_to_duckdb(tbl, con, name, temporary = FALSE), name)
    expect_error(icebergr_to_duckdb(tbl, con, name, temporary = FALSE), "already")
    icebergr_to_duckdb(tbl, con, name, temporary = FALSE, overwrite = TRUE)
    expect_error(icebergr_to_duckdb(tbl, con, name), "in no schema")
  }
  expect_true(all(c("memory.s.x", "other.main.y", "other.main.z") %in% in_duckdb(con)))

  two <- icebergr_write(local_directory_catalog(), "db.two", data.frame(id = 1L, ID = 2L))
  expect_error(icebergr_to_duckdb(two, con, "two"), "`id` and `ID` would be the same column", fixed = TRUE)
  icebergr_to_duckdb(icebergr_scan(two, select = c("id", other = "ID")), con, "two")
  expect_equal(ask_duckdb(con, "SELECT * FROM two"), data.frame(id = 1L, other = 2L))
})

test_that("a transaction of the caller goes on", {
  con <- local_duckdb()
  tbl <- local_fixture_table(rows = 5)
  DBI::dbBegin(con)
  DBI::dbExecute(con, "CREATE TEMPORARY TABLE mine (a INTEGER)")
  expect_error(icebergr_to_duckdb(tbl, con, "mine"), "already")
  icebergr_to_duckdb(tbl, con, "t")
  icebergr_to_duckdb(head(tbl, 3), con, "t", overwrite = TRUE)
  DBI::dbCommit(con)
  expect_equal(ask_duckdb(con, "SELECT count(*) AS n FROM t")$n, 3)
  expect_equal(in_duckdb(con), c("temp.main.mine", "temp.main.t"))
})

test_that("mistakes are named", {
  tbl <- local_fixture_table(rows = 5)
  expect_error(icebergr_to_duckdb(tbl, "con", "t"), "must be a connection to DuckDB")
  con <- local_duckdb()
  expect_error(icebergr_to_duckdb(tbl, con, 1), "must be the name of the table")
  expect_error(icebergr_to_duckdb(tbl, con, ""), "must be the name of the table")
  expect_error(icebergr_to_duckdb(tbl, con, "t", tmp = TRUE), class = "rlib_error_dots_nonempty")
  expect_error(icebergr_to_duckdb(tbl, con, "t", temporary = NA), "temporary")
  expect_error(icebergr_to_duckdb(data.frame(), con, "t"), "icebergr_scan")
})
