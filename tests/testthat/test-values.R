# Every type at the edges of what it holds, everywhere that a value can be, and what
# becomes of a value that a column cannot hold.

# The rows in the order they were written, which a table does not promise.
collect_in_order <- function(tbl, ...) {
  got <- icebergr_collect(tbl, ...)
  got[order(got$row), setdiff(names(got), "row"), drop = FALSE]
}

# Every element twice, in place.
rep_each <- function(x) {
  i <- rep(seq_len(NROW(x)), each = 2L)
  if (is.data.frame(x)) x[i, , drop = FALSE] else x[i]
}

test_that("every value of every type comes back as it was, wherever it is", {
  catalog <- local_directory_catalog()
  all <- edge_values()
  for (type in names(all)) {
    x <- all[[type]]
    n <- length(x)
    d <- tibble::tibble(
      row = seq_len(n),
      plain = x,
      struct = tibble::tibble(a = x, b = tibble::tibble(c = rev(x))),
      list = lapply(row, function(i) if (i %% 2) x[seq_len(i)] else if (i == 2) NULL else x[0]),
      nested = lapply(row, function(i) list(x[i], NULL, x)),
      structs = lapply(row, function(i) if (i == 1) NULL else data.frame(v = x)),
      pairs = lapply(row, function(i) tibble::tibble(key = c("one", "all"), value = list(x[i], x)))
    )
    tbl <- icebergr_write(catalog, paste0("db.", type), d)
    expect_equal(
      icebergr_schema(tbl)$type[-1],
      gsub("T", type, fixed = TRUE, c(
        "T", "struct<a: T, b: struct<c: T>>", "list<T>", "list<list<T>>", "list<struct<v: T>>",
        "list<struct<key: string, value: list<T>>>"
      ))
    )
    got <- collect_in_order(tbl)
    for (col in names(got)) expect_same(got[[col]], d[[col]], info = paste(type, col))

    # What came back goes in again.
    tbl <- icebergr_append(tbl, icebergr_collect(tbl))
    got <- collect_in_order(tbl)
    for (col in names(got)) {
      expect_same(got[[col]], rep_each(d[[col]]), info = paste(type, col, "again"))
    }
  }
})

test_that("a column is written as the type that its table was made with", {
  # Two functions find it, one without converting anything.
  formats <- function(schema) c(schema$format, unlist(lapply(unname(schema$children), formats)))
  for (x in edge_values()) {
    d <- tibble::tibble(plain = x, struct = tibble::tibble(a = x), list = lapply(seq_along(x), function(i) x[i]))
    d$structs <- lapply(seq_along(x), function(i) d[i, ])
    before <- icebergr:::column_schema(d, "", NULL)
    after <- nanoarrow::infer_nanoarrow_schema(icebergr:::column_array(d, "", NULL))
    expect_identical(formats(before), formats(after))
  }
})

test_that("a map holds any type, and comes back as pairs", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  int32 <- nanoarrow::na_int32
  for (type in names(edge_values())) {
    x <- edge_values()[[type]]
    pairs <- tibble::tibble(key = as.character(seq_along(x)), value = x)
    d <- tibble::tibble(row = 1:3, m = list(pairs, NULL, pairs[0, ]))
    schema <- nanoarrow::na_struct(list(
      row = int32(),
      m = nanoarrow::na_map(nanoarrow::na_string(nullable = FALSE), icebergr:::column_schema(x, "x", NULL))
    ))
    tbl <- icebergr_append(icebergr_create_table(catalog, paste0("db.", type), schema), d)
    expect_equal(icebergr_schema(tbl)$type[[2L]], paste0("map<string, ", type, ">"))
    expect_same(collect_in_order(tbl)$m, d$m, info = type)
  }
})

test_that("every value of the types that R has no vector for comes back as it was", {
  catalog <- local_directory_catalog()
  float <- c(0, -0, 1.5, 2^-149, 2^127, -2^127, Inf, -Inf, NaN, NA)
  exact <- c("0.0000000000", "-0.0000000001", "9999999999999999999999999999.9999999999", "-1.5000000000", NA)
  uuid <- c("00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff", NA)
  wall <- .POSIXct(c(0, -1e-6, 1790000000.123456, 253402300799, NA), tz = "UTC")
  given <- list(
    float = float, "decimal(38, 10)" = exact, "decimal(1, 0)" = c("-9", "0", "9", NA),
    uuid = uuid, timestamp = wall
  )
  if (requireNamespace("blob", quietly = TRUE)) {
    given[["fixed[2]"]] <- blob::blob(as.raw(c(0, 0)), as.raw(c(255, 255)), NULL)
  }
  for (type in names(given)) {
    d <- tibble::tibble(row = seq_along(given[[type]]), x = given[[type]])
    tbl <- icebergr_write(catalog, paste0("db.t", match(type, names(given))), d, types = c(x = type))
    expect_same(collect_in_order(tbl, decimal = "character")$x, d$x, info = type)
    tbl <- icebergr_append(tbl, icebergr_collect(tbl, decimal = "character"))
    expect_same(collect_in_order(tbl, decimal = "character")$x, rep_each(d$x), info = type)
  }
})

test_that("a filter on any type keeps the rows that R would, whatever the bound", {
  skip_on_cran()
  catalog <- local_directory_catalog()
  withr::local_collate("C")
  all <- edge_values()
  for (type in setdiff(names(all), c("boolean", "binary"))) {
    x <- all[[type]]
    d <- tibble::tibble(row = seq_along(x), x = x)
    # One file for each value, so that the statistics of files decide as well as the rows.
    tbl <- icebergr_write(catalog, paste0("db.", type), d[1, ])
    for (i in seq_along(x)[-1]) tbl <- icebergr_append(tbl, d[i, ])
    ids <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ..., select = "row"))$row)
    # No bound can be infinite, and none missing.
    bounds <- if (is.double(x) && type != "long") x[is.finite(x)] else x[!is.na(x)]
    if (type == "date") bounds <- c(bounds, bounds + 0.5)
    for (i in seq_along(bounds)) {
      v <- bounds[i]
      for (op in c("==", "!=", "<", "<=", ">", ">=")) {
        holds <- get(op)(in_byte_order(x), in_byte_order(v))
        filter <- rlang::call2(op, quote(x), v)
        expect_identical(ids(filter = !!filter), d$row[which(holds)], info = paste(type, op, format(v)))
        expect_identical(ids(filter = !(!!filter)), d$row[which(!holds)], info = paste(type, "not", op, format(v)))
      }
    }
    some <- bounds[c(1L, length(bounds))]
    # As numbers, because before R 4.6 a date is matched by its text, without a part of a day.
    # As text, because an older bit64 finds its NA where there is a 0.
    bare <- if (inherits(x, c("Date", "POSIXct"))) unclass else if (inherits(x, "integer64")) as.character else identity
    found <- bare(x) %in% bare(some)
    expect_identical(ids(filter = x %in% !!some), d$row[found], info = type)
    expect_identical(ids(filter = !(x %in% !!some)), d$row[!found], info = type)
    expect_identical(ids(filter = is.na(x)), d$row[is.na(x)], info = type)
  }
})

test_that("text of any length is found, wherever in a file it is", {
  skip_on_cran()
  catalog <- local_directory_catalog()
  withr::local_collate("C")
  # Of a longer text Parquet keeps the first 64 bytes as a statistic, for each group of
  # rows. Groups of two kinds in one file used to leave it with the bounds of one kind.
  long <- c(strrep("a", 100), strrep("z", 100), strrep("\u00e9", 100), strrep("\U0010ffff", 40))
  x <- rep(c("b", "m"), 2000L)
  x[c(1, 2, 2000, 4000)] <- long
  few <- c("write.parquet.row-group-size-bytes" = "2000")
  d <- data.frame(id = seq_along(x), x = x)
  tbl <- icebergr_write(catalog, "db.t", d, properties = few)
  tbl <- icebergr_append(tbl, d[rev(seq_along(x)), ])
  if (requireNamespace("blob", quietly = TRUE)) {
    d <- tibble::tibble(id = d$id, x = blob::as_blob(lapply(d$x, charToRaw)))
    bytes <- icebergr_write(catalog, "db.b", d, properties = few)
    bytes <- icebergr_append(bytes, d[rev(seq_along(x)), ])
  }
  all <- icebergr_collect(tbl)
  for (v in c(long, "b", "m", strrep("a", 64), strrep("z", 65), "\u00e9", "~")) {
    for (op in c("==", "!=", "<", "<=", ">", ">=")) {
      expect_identical(
        icebergr_count(icebergr_scan(tbl, filter = !!rlang::call2(op, quote(x), v))),
        as.numeric(sum(get(op)(in_byte_order(all$x), in_byte_order(v)))),
        info = paste(op, substr(v, 1, 5))
      )
    }
    if (exists("bytes")) {
      expect_identical(
        icebergr_count(icebergr_scan(bytes, filter = x == !!charToRaw(v))), as.numeric(sum(all$x == v))
      )
    }
  }
})

test_that("a double is found by its own value, whatever its digits", {
  # The JSON between R and Rust was read to within its last digit, so that one double in
  # five became the number next to it, and `x == 0.30490678913` did not find its own row.
  withr::local_seed(20261226)
  x <- c(stats::runif(500), stats::rnorm(500) * 10^stats::runif(500, -30, 30))
  tbl <- seed_table(local_namespace(), "db.t", data.frame(row = seq_along(x), x = x))
  ids <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ..., select = "row"))$row)
  expect_equal(ids(filter = x %in% !!x), seq_along(x))
  for (i in c(1:10, 501:510)) {
    expect_equal(ids(filter = x == !!x[[i]]), i)
    expect_equal(ids(filter = x < !!x[[i]]), which(x < x[[i]]))
  }
})

test_that("a bound that the column cannot hold is where R puts it", {
  catalog <- local_directory_catalog()
  # 0.1 is not among the numbers that a float holds, and R reads what it holds as doubles.
  d <- data.frame(
    row = 1:5, int = c(-2L, 0L, 1L, .Machine$integer.max, NA), float = c(0.1, 0.5, -0.1, Inf, NA),
    amount = c(-1.25, 0, 1.23, 1.24, NA)
  )
  tbl <- icebergr_write(catalog, "db.t", d, types = c(float = "float", amount = "decimal(5, 2)"))
  back <- icebergr_collect(tbl)
  back <- back[order(back$row), ]
  bounds <- c(-Inf, -1e300, -3e9, -1.5, -0.1, 0.1, 0.5, 1.235, 1.24, 3e9, 1e300, Inf)
  for (col in c("int", "float", "amount")) {
    for (v in bounds) {
      for (op in c("==", "!=", "<", "<=", ">", ">=")) {
        filter <- rlang::call2(op, as.name(col), v)
        expect_identical(
          sort(icebergr_collect(icebergr_scan(tbl, filter = !!filter))$row),
          back$row[which(eval(filter, back))],
          info = deparse1(filter)
        )
      }
    }
    set <- call("%in%", as.name(col), bounds)
    expect_identical(
      sort(icebergr_collect(icebergr_scan(tbl, filter = !!set))$row),
      back$row[eval(set, back)],
      info = deparse1(set)
    )
  }
  # Dates and times can be open-ended too.
  d <- data.frame(row = 1:2, day = as.Date("2026-01-01") + 0:1, at = as.POSIXct("2026-01-01", tz = "UTC") + 0:1)
  tbl <- icebergr_write(catalog, "db.u", d)
  kept <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ...))$row)
  expect_equal(kept(filter = day < as.Date(Inf) & at > .POSIXct(-Inf)), 1:2)
  expect_equal(kept(filter = day >= as.Date(Inf) | at == .POSIXct(Inf)), integer())
})

test_that("times come back to the microsecond, and equal to what was written", {
  skip_if_not_installed("hms")
  withr::local_seed(16)
  # The double nearest to a microsecond is as often below it as above, and one that was
  # cut off came back a microsecond early.
  n <- 20000L
  d <- data.frame(
    row = seq_len(n),
    at = .POSIXct((1.7e15 + sample(1e13, n)) / 1e6, tz = "UTC"),
    clock = hms::hms(sample(86400e6, n) / 1e6 - 1e-6)
  )
  got <- collect_in_order(seed_table(local_namespace(), "db.t", d))
  expect_identical(got$at, d$at)
  expect_identical(as.numeric(got$clock), round(as.numeric(d$clock) * 1e6) / 1e6)
  # More digits than microseconds have go to the nearest one.
  late <- data.frame(row = 1:2, at = .POSIXct(c(0.9999996, 0.9999994), tz = "UTC"))
  got <- collect_in_order(seed_table(local_namespace(), "db.t", late))
  expect_equal(as.numeric(got$at), c(1, 0.999999), tolerance = 0)
})

test_that("any name can be a column's", {
  catalog <- local_directory_catalog()
  names <- c(
    "row", "a.b", "a b", " a", "a-b", "a/b", "a=b", "a%20b", "a`b", "a\"b", "a\\b", "a\nb", "1a", "if", "TRUE",
    "NA", "NULL", "...", "A", "a", "_id", "\u00e9t\u00e9", "\u65e5\u672c", "\U0001f600"
  )
  d <- as.data.frame(lapply(seq_along(names), function(i) 1:3 * i))
  names(d) <- names
  tbl <- icebergr_write(catalog, "db.t", d)
  expect_equal(icebergr_schema(tbl)$name, names)
  expect_equal(as.data.frame(collect_in_order(tbl)), d[-1], ignore_attr = TRUE)
  for (i in seq_along(names)) {
    name <- names[[i]]
    got <- icebergr_collect(icebergr_scan(tbl, filter = .data[[name]] == !!(2L * i), select = name))
    expect_identical(as.list(got), stats::setNames(list(2L * i), name))
  }
  # The same names one level down, where a dot separates a column from its fields.
  nested <- tibble::tibble(row = 1:3, s = d[-1])
  tbl <- icebergr_write(catalog, "db.nested", nested)
  expect_equal(as.data.frame(collect_in_order(tbl)$s), d[-1], ignore_attr = TRUE)
  sorted <- d[3:1, ]
  tbl <- icebergr_write(catalog, "db.sorted", sorted, sort_by = c("a.b", "desc(`a b`)", "_id"))
  expect_equal(icebergr_collect(tbl)$row, 1:3)
})

test_that("a stream's times come in whatever unit and zone they have", {
  skip_if_not_installed("hms")
  catalog <- local_directory_catalog()
  at <- .POSIXct(c(1790000000.5, NA, -0.5), tz = "UTC")
  day <- hms::hms(c(1, NA, 86399.5))
  stream <- function(name, x, type) {
    d <- stats::setNames(data.frame(x), name)
    nanoarrow::as_nanoarrow_array_stream(d, schema = nanoarrow::na_struct(stats::setNames(list(type), name)))
  }
  for (unit in c("ms", "us", "ns")) {
    for (zone in c("", "UTC", "America/Chicago", "+02:00")) {
      name <- paste0("db.", unit, match(zone, c("", "UTC", "America/Chicago", "+02:00")))
      type <- nanoarrow::na_timestamp(unit, zone)
      stored <- if (nzchar(zone)) "timestamptz" else "timestamp"
      types <- NULL
      if (unit == "ns") {
        expect_error(
          icebergr_write(catalog, name, stream("t", at, type)),
          paste0("`types = c(\"t\" = \"", stored, "\")`"),
          fixed = TRUE
        )
        types <- c(t = stored)
      }
      tbl <- icebergr_write(catalog, name, stream("t", at, type), types = types)
      expect_equal(icebergr_schema(tbl)$type, stored, info = name)
      expect_same(icebergr_collect(tbl)$t, at, info = name)
      # And into the column that is there by then.
      tbl <- icebergr_append(tbl, stream("t", at, type))
      expect_same(sort(icebergr_collect(tbl)$t), sort(c(at, at)), info = name)
      # A new column takes the same way.
      tbl <- icebergr_update_schema(tbl, add = nanoarrow::na_struct(list(u = nanoarrow::na_timestamp("s", zone))))
      expect_equal(icebergr_schema(tbl)$type, c(stored, stored), info = name)
    }
  }
  tbl <- icebergr_write(catalog, "db.day", stream("t", day, nanoarrow::na_time32("ms")))
  expect_equal(icebergr_schema(tbl)$type, "time")
  expect_same(icebergr_collect(tbl)$t, day)
  schema <- nanoarrow::na_struct(list(n = nanoarrow::na_uint64()))
  expect_error(icebergr_create_table(catalog, "db.n", schema), "unsigned 64-bit integers")
  expect_equal(icebergr_schema(icebergr_create_table(catalog, "db.n", schema, types = c(n = "long")))$type, "long")
})

test_that("a name that Iceberg keeps for metadata is read, and not given to a new column", {
  catalog <- local_directory_catalog()
  kept <- c(
    "_file", "_pos", "_deleted", "_spec_id", "_partition", "_row_id", "_last_updated_sequence_number"
  )
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3))
  for (name in kept) {
    d <- stats::setNames(data.frame("a"), name)
    expect_error(icebergr_write(catalog, "db.new", d), "Iceberg keeps that name for metadata", info = name)
    expect_error(icebergr_update_schema(tbl, add = d), "Iceberg keeps that name for metadata", info = name)
  }
  expect_false(icebergr_table_exists(catalog, "db.new"))
  # Below the top level it means nothing.
  nested <- tibble::tibble(s = tibble::tibble(`_file` = "a"))
  expect_equal(icebergr_collect(icebergr_write(catalog, "db.nested", nested))$s$`_file`, "a")

  # Another writer's table can have one.
  warehouse <- withr::local_tempdir()
  memory <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(memory, "db")
  seed_table(memory, "db.t", data.frame(id = 1:3, name = c("a", "b", "c")))
  fields <- paste0("[", schema_field(1L, "id", "int"), ",", schema_field(2L, "_file", "string"), "]")
  tbl <- with_schema(warehouse, "db.t", fields, 2L)
  expect_equal(icebergr_collect(icebergr_scan(tbl, select = "_file"))[[1]], c("a", "b", "c"))
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = `_file` == "b"))$id, 2L)
})

test_that("every data frame that comes with R goes in and comes back", {
  catalog <- local_directory_catalog()
  known <- utils::data(package = "datasets")$results[, "Item"]
  frames <- list()
  for (name in unique(sub(" .*", "", known))) {
    x <- get(name, envir = asNamespace("datasets"))
    if (is.data.frame(x)) frames[[name]] <- x
  }
  expect_gt(length(frames), 40L)
  for (name in names(frames)) {
    x <- frames[[name]]
    want <- lapply(as.list(x), function(col) {
      if (is.factor(col)) {
        as.character(col)
      } else if (inherits(col, "ts")) {
        as.vector(col)
      } else {
        col
      }
    })
    # A matrix is no column.
    if (any(vapply(x, is.matrix, NA))) {
      expect_error(icebergr_write(catalog, paste0("db.", name), x), "is a matrix", info = name)
      next
    }
    got <- suppressMessages(icebergr_collect(icebergr_write(catalog, paste0("db.", name), x)))
    expect_equal(as.list(got), want, ignore_attr = TRUE, info = name)
  }
})

test_that("a column that Iceberg has no type for is refused by its name, before anything is written", {
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  refused <- function(x, ...) {
    d <- tibble::tibble(row = seq_len(NROW(x)), bad = x)
    expect_error(icebergr_write(catalog, "db.t", d), ..., fixed = TRUE)
    # And one level down, by its whole name.
    nested <- tibble::tibble(row = seq_len(NROW(x)), s = tibble::tibble(bad = x))
    expect_error(icebergr_write(catalog, "db.t", nested), "`s.bad`", fixed = TRUE)
  }
  labelled <- structure(c(1, 2), labels = c(no = 1, yes = 2), class = c("haven_labelled", "vctrs_vctr", "double"))
  refused(labelled, "haven::as_factor()")
  refused(matrix(1:4, 2), "Column `bad` is a matrix")
  refused(array(1:8, c(2, 2, 2)), "is a matrix")
  refused(c(1i, 2), "is complex")
  refused(as.raw(1:2), "a list of raw vectors")
  refused(as.difftime(1:2, units = "hours"), "Iceberg has no duration type")
  refused(numeric_version(c("1.2", "1.10")), "of class numeric_version")
  refused(data.frame(row.names = 1:2), "without columns")
  refused(list(1, "a"), "whose elements are of different types: double, character")
  refused(list(mean, 1), "not vectors")
  refused(list(matrix(1:4, 2), 1:2), "whose shape would be lost")
  refused(list(data.frame(a = 1), data.frame(b = 1)), "do not all have the same columns")
  refused(list(NULL, NULL), "it holds nothing but NULL")
  # tibble() has none of these.
  code <- structure(list(a = expression(x, y)), class = "data.frame", row.names = 1:2)
  expect_error(icebergr_write(catalog, "db.t", code), "Column `a` holds R code", fixed = TRUE)
  # As sf and wk have places, which tibble() knows only once they are loaded.
  places <- list(
    "sf::st_as_binary(x)" = structure(list(c(1, 2)), class = c("sfc_POINT", "sfc")),
    "wk::as_wkb(x)" = structure(list(as.raw(1)), class = c("wk_wkb", "wk_vctr"))
  )
  for (how in names(places)) {
    data <- structure(list(a = places[[how]]), class = "data.frame", row.names = 1L)
    expect_error(icebergr_write(catalog, "db.t", data), paste0("blob::as_blob(unclass(", how, "))"), fixed = TRUE)
  }
  expect_false(icebergr_table_exists(catalog, "db.t"))

  expect_error(icebergr_write(catalog, "db.t", stats::setNames(data.frame(1, 2), c("a", "a"))), "more than one column named \"a\"")
  expect_error(icebergr_write(catalog, "db.t", stats::setNames(data.frame(1, 2), c("a", ""))), "Column 2 of the data has no name")
  # Some code makes data frames by hand, and then a column can be too short.
  broken <- function(columns, rows) structure(columns, class = "data.frame", row.names = seq_len(rows))
  expect_error(
    icebergr_write(catalog, "db.t", broken(list(a = 1:3, b = 1:2), 3L)),
    "Column `b` has 2 values, and the data has 3 rows."
  )
  expect_error(
    icebergr_write(catalog, "db.t", broken(list(a = 1:2, s = broken(list(u = 1:2, v = 1), 2L)), 2L)),
    "Column `s.v` has 1 value, and column `s` has 2 rows."
  )
  expect_error(icebergr_write(catalog, "db.t", data.frame()), "has no columns")
  expect_false(icebergr_table_exists(catalog, "db.t"))

  # Values of a type that Iceberg has, beyond those that it can store.
  refused(.Date(c(1, Inf)), "an infinite date (row 2)")
  refused(.POSIXct(c(-Inf, 0)), "an infinite time (row 1)")
  refused(.POSIXct(c(0, 1e13)), "beyond those that Iceberg can store (row 2)")
  refused(.Date(c(0, 3e9)), "beyond those that Iceberg can store (row 2)")
  expect_false(icebergr_table_exists(catalog, "db.t"))
  expect_equal(parquet_files(catalog), character())
})

test_that("what a message says to do with matrices works", {
  catalog <- local_directory_catalog()
  m <- matrix(1:4, 2)
  got <- collect_in_order(icebergr_write(catalog, "db.t", tibble::tibble(row = 1:2, m = asplit(m, 1))))
  expect_equal(lapply(got$m, as.vector), list(c(1L, 3L), c(2L, 4L)))
  rows <- tibble::tibble(row = 1:2, m = lapply(list(m, m * 10L), asplit, 1))
  got <- collect_in_order(icebergr_write(catalog, "db.u", rows))
  expect_equal(lapply(got$m[[2]], as.vector), list(c(10L, 30L), c(20L, 40L)))
})

test_that("something that is not data is told apart from data", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(a = 1L))
  for (x in list(1:3, NULL, list(a = 1L), "a", mean, matrix(1:2), quote(a))) {
    expect_error(icebergr_append(tbl, x), "rows come from a data frame or an Arrow stream", info = deparse1(x))
    expect_error(icebergr_write(catalog, "db.u", x), "rows come from a data frame or an Arrow stream")
  }
  unknown <- structure(list(), class = "unheard_of")
  expect_error(icebergr_append(tbl, unknown), "of class unheard_of")
  expect_error(icebergr_create_table(catalog, "db.u", 1:3), "a data frame, or an Arrow schema")
  expect_false(icebergr_table_exists(catalog, "db.u"))
})

test_that("a value that does not fit is refused, or cut off when that is asked for", {
  catalog <- local_directory_catalog()
  types <- c(n = "int", d = "date", amount = "decimal(9, 2)")
  good <- data.frame(n = 1L, d = as.Date("2026-01-01"), amount = 0.1 + 0.2)
  tbl <- icebergr_write(catalog, "db.t", good, types = types["amount"])
  bad <- data.frame(n = c(1, 2.5), d = .POSIXct(c(0, 86399), tz = "UTC"), amount = c(1, 1.239))
  files <- parquet_files(catalog)
  one <- function(col) {
    x <- data.frame(n = 1:2, d = as.Date("2026-01-01"), amount = 1)
    x[[col]] <- bad[[col]]
    x
  }
  err <- expect_error(icebergr_append(tbl, one("n")), "\"n\" is int in the table, which cannot hold 2.5 exactly (row 2)", fixed = TRUE)
  expect_match(conditionMessage(err), "cast = \"lossy\"", fixed = TRUE)
  expect_error(icebergr_append(tbl, one("d")), "\"d\" is date in the table, which cannot hold 1970-01-01T23:59:59Z exactly (row 2)", fixed = TRUE)
  expect_error(icebergr_append(tbl, one("amount")), "\"amount\" is decimal(9, 2) in the table, which cannot hold 1.239 exactly (row 2)", fixed = TRUE)
  expect_equal(parquet_files(catalog), files)

  tbl <- icebergr_append(tbl, bad, cast = "lossy")
  got <- icebergr_collect(tbl, decimal = "character")
  expect_equal(got$n[got$n > 1], 2L)
  expect_equal(sort(got$d), as.Date(c("1970-01-01", "1970-01-01", "2026-01-01")))
  expect_setequal(got$amount, c("0.30", "1.00", "1.24"))
  # Out of range is not a matter of digits.
  expect_error(icebergr_append(tbl, data.frame(n = 3e9, d = good$d, amount = 1), cast = "lossy"), "cannot hold 3000000000")
  expect_error(icebergr_append(tbl, good, cast = "round"), "`cast` must be one of")
  tbl <- icebergr_write(catalog, "db.t", bad, cast = "lossy")
  expect_equal(icebergr_count(tbl), 5)
})

test_that("a column of lists needs no vctrs, and a factor's labels are what is stored", {
  catalog <- local_directory_catalog()
  d <- tibble::tibble(
    row = 1:3,
    films = list(c("A New Hope", "Return"), character(), NULL),
    size = factor(c("L", "S", NA), levels = c("S", "L"), ordered = TRUE),
    sizes = list(factor("b"), factor(c("a", NA)), factor())
  )
  got <- collect_in_order(icebergr_write(catalog, "db.t", d))
  expect_same(got$films, d$films)
  expect_equal(got$size, c("L", "S", NA))
  expect_same(got$sizes, list("b", c("a", NA), character()))
})

test_that("row names are not written, and that is said once", {
  withr::defer(assign("row_names_noted", NULL, envir = icebergr:::the))
  assign("row_names_noted", NULL, envir = icebergr:::the)
  catalog <- local_directory_catalog()
  expect_message(tbl <- icebergr_write(catalog, "db.t", datasets::mtcars), "rownames_to_column")
  expect_no_message(icebergr_append(tbl, datasets::mtcars))
  expect_equal(names(icebergr_collect(tbl)), names(datasets::mtcars))
})

# A column of text as another writer can fill it, from the bytes of each value.
text_array <- function(...) {
  values <- list(...)
  nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_string()),
    list(
      length = length(values), null_count = 0,
      buffers = list(NULL, c(0L, cumsum(lengths(values))), as.raw(unlist(values)))
    )
  )
}

test_that("text that R cannot hold is an error that names the column, and not other text", {
  catalog <- local_directory_catalog()
  columns <- list(id = 1:3, x = text_array(0x61, c(0x62, 0x00, 0x63), 0x64))
  columns$id <- nanoarrow::as_nanoarrow_array(columns$id)
  data <- nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_struct(list(id = nanoarrow::na_int32(), x = nanoarrow::na_string()))),
    list(length = 3, null_count = 0, buffers = list(NULL), children = columns)
  )
  tbl <- icebergr_write(catalog, "db.t", nanoarrow::basic_array_stream(list(data)))
  err <- expect_error(icebergr_collect(tbl), "Column \"x\" holds text with a NUL byte", class = "icebergr_error")
  expect_match(conditionMessage(err), "`select`", fixed = TRUE)
  expect_error(icebergr_scan_batches(tbl, nrow), "holds text with a NUL byte")
  # The other columns, the rows before it, and the text as it is.
  expect_equal(icebergr_collect(icebergr_scan(tbl, select = "id"))$id, 1:3)
  expect_equal(icebergr_collect(icebergr_scan(tbl, limit = 1))$x, "a")
  stream <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl))
  expect_equal(as.integer(as.raw(stream$get_next()$children$x$buffers[[3L]])), c(97L, 98L, 0L, 99L, 100L))
  expect_equal(icebergr_files(tbl)$column_stats[[1L]]$upper_bound[[2L]], "d")
})

test_that("text that is not UTF-8 is refused where it is, and other encodings are converted", {
  skip_if(l10n_info()[["Latin-1"]], "every byte is a letter in this locale")
  catalog <- local_directory_catalog()
  bad <- "caf\xe9"
  marked <- bad
  Encoding(marked) <- "bytes"
  latin1 <- bad
  Encoding(latin1) <- "latin1"
  refused <- function(data, message) {
    expect_error(icebergr_write(catalog, paste0("db.", basename(tempfile("t"))), data), message)
  }
  # R finds it or Rust does, depending on R's version and on how the text is marked.
  refused(data.frame(x = c("a", bad)), "[\"`]x[\"`] holds text that is not UTF-8 \\(row 2\\)")
  refused(data.frame(x = c("a", "b", marked)), "[\"`]x[\"`] holds text that is not UTF-8 \\(row 3\\)")
  refused(data.frame(x = factor(bad)), "[\"`]x[\"`] holds text that is not UTF-8 \\(row 1\\)")
  refused(tibble::tibble(x = list("a", c("b", bad))), "x.element")
  refused(stats::setNames(data.frame(1, 2), c("a", bad)), "The name of column 2 of the data is not UTF-8")
  refused(stats::setNames(data.frame(1), marked), "The name of column 1 of the data is not UTF-8")
  refused(tibble::tibble(s = stats::setNames(data.frame(1), bad)), "The name of column 1 of column `s` is not UTF-8")

  data <- stats::setNames(data.frame(latin1), latin1)
  tbl <- icebergr_write(catalog, "db.latin1", data)
  got <- icebergr_collect(tbl)
  expect_equal(got, stats::setNames(tibble::tibble("caf\u00e9"), "caf\u00e9"))
})

test_that("a number that R reads as NA is announced, by its column", {
  catalog <- local_directory_catalog()
  smallest <- -2147483648
  d <- tibble::tibble(id = 1:3, x = c(smallest, 5, NA), s = tibble::tibble(y = c(1, 2, smallest)))
  tbl <- icebergr_write(catalog, "db.t", d[0, ], types = c(x = "int", "s.y" = "int"))
  tbl <- icebergr_append(tbl, d)
  w <- expect_warning(got <- icebergr_collect(tbl), "-2147483648, which is `NA` in R")
  expect_match(conditionMessage(w), "`x` holds", fixed = TRUE)
  expect_match(conditionMessage(w), "`s.y` holds", fixed = TRUE)
  expect_match(conditionMessage(w), "The filter is.na(`x`)", fixed = TRUE)
  expect_same(got$x, c(NA, 5L, NA))
  expect_same(got$s$y, c(1L, 2L, NA))
  expect_warning(icebergr_scan_batches(tbl, function(b) NULL), "-2147483648")
  # Not where it was not read, and not twice for one read.
  expect_no_warning(icebergr_collect(icebergr_scan(tbl, select = "id")))
  expect_no_warning(icebergr_collect(icebergr_scan(tbl, filter = id == 2L)))
  # A filter still tells the number from no value.
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(x))), 1)
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = x < 0, select = "id"))$id, 1L)

  skip_if_not_installed("bit64")
  # bit64 cannot write it, since it is its NA.
  long <- nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_int64()),
    list(length = 2, null_count = 0, buffers = list(NULL, as.raw(c(rep(0, 7), 0x80, 1, rep(0, 7)))))
  )
  data <- nanoarrow::nanoarrow_array_modify(
    nanoarrow::nanoarrow_array_init(nanoarrow::na_struct(list(n = nanoarrow::na_int64()))),
    list(length = 2, null_count = 0, buffers = list(NULL), children = list(n = long))
  )
  tbl <- icebergr_write(catalog, "db.long", nanoarrow::basic_array_stream(list(data)))
  expect_warning(got <- icebergr_collect(tbl), "-9223372036854775808, which is `NA` in R")
  expect_equal(as.character(got$n), c(NA, "1"))
})
