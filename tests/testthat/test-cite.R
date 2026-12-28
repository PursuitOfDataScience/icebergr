# Citations: which rows were read, and whether others have the same.

# A citation of a scan, whose code R itself then runs.
expect_code_reads_the_same <- function(scan) {
  cited <- icebergr_cite(scan)
  again <- eval(parse(text = cited$code), new.env(parent = asNamespace("icebergr")))
  expect_same(again, icebergr_collect(scan), info = cited$code)
  expect_true(icebergr_verify(cited, unclass(scan)$tbl), info = cited$code)
  invisible(cited)
}

local_events <- function(env = parent.frame()) {
  catalog <- local_directory_catalog(env = env)
  events <- data.frame(
    id = 1:6, amount = c(1.5, NA, 3, 4, 5, NaN), kind = c("a", "b", NA, "a", "c", "b"),
    day = as.Date("2026-01-01") + 0:5
  )
  icebergr_write(catalog, "db.my_events", events)
}

test_that("a citation says what was read, and the code in it reads that again", {
  tbl <- local_events()
  first <- summary(tbl)$snapshot_id
  scan <- icebergr_scan(tbl, filter = id > 1 & kind %in% c("a", NA), select = c("id", when = "day"))
  cited <- expect_code_reads_the_same(scan)
  expect_s3_class(cited, c("icebergr_citation", "bibentry"), exact = TRUE)
  expect_equal(cited$snapshot, first)
  expect_equal(cited$table, "db.my_events")
  expect_equal(cited$rows, "2")
  expect_match(cited$checksum, "^icebergr-1:[0-9a-f]{32}$")
  expect_null(cited$tag)
  expect_equal(
    strsplit(cited$code, "\n")[[1L]][-1L],
    c(
      "  icebergr_table(\"db.my_events\") |>",
      "  icebergr_scan(",
      "    filter = id > 1 & kind %in% c(\"a\", NA),",
      "    select = c(\"id\", when = \"day\"),",
      paste0("    snapshot_id = \"", first, "\""),
      "  ) |>",
      "  icebergr_collect()"
    )
  )

  # The values of variables, and not their names.
  least <- 4L
  expect_match(expect_code_reads_the_same(icebergr_scan(tbl, filter = id >= least))$code, "filter = id >= 4,", fixed = TRUE)
  # The whole table, and as it was.
  all <- expect_code_reads_the_same(icebergr_scan(tbl))
  tbl <- icebergr_append(tbl, data.frame(id = 7L, amount = 0, kind = "z", day = as.Date("2026-02-01")))
  expect_true(icebergr_verify(all, tbl))
  expect_equal(icebergr_cite(icebergr_scan(tbl, snapshot_id = first))$checksum, all$checksum)
  expect_false(icebergr_cite(tbl)$checksum == all$checksum)

  # As a reference, and for a bibliography.
  shown <- format(all)
  expect_match(shown, "db.my_events", fixed = TRUE)
  expect_match(gsub("\\s+", " ", shown), paste("Snapshot", first, "of 20.* UTC, 6 rows, checksum icebergr-1:"))
  expect_match(toBibtex(all)[["title"]], "db.my\\_events", fixed = TRUE)
  odd <- icebergr_cite(icebergr_write(tbl$catalog, c("db", "r&d_50%#$"), data.frame(id = 1L)))
  expect_match(format(odd), "db.r&d_50%#$", fixed = TRUE)
  expect_match(format(odd, "html"), "db.r&amp;d_50%#$", fixed = TRUE)
  expect_match(toBibtex(odd)[["title"]], "db.r\\&d\\_50\\%\\#\\$", fixed = TRUE)
  mine <- icebergr_cite(tbl, author = person("Ann", "Smith"), title = "Events", note = "With thanks", key = "events", year = "2027")
  expect_match(format(mine), "Smith A (2027).", fixed = TRUE)
  expect_match(mine$note, "^With thanks[.] Snapshot [0-9]+ of ")
  expect_match(toBibtex(mine)[[1L]], "@Misc{events,", fixed = TRUE)
})

test_that("a tag keeps what is cited", {
  tbl <- local_events()
  cited <- icebergr_cite(icebergr_scan(tbl, filter = id < 3), tag = "smith-2027")
  expect_equal(cited$tag, "smith-2027")
  tbl <- icebergr_reload(tbl)
  tags <- subset(icebergr_refs(tbl), type == "tag")
  expect_equal(tags$snapshot_id, cited$snapshot)
  # For ever, whatever the table's own settings are.
  expect_gt(tags$max_ref_age_ms, 1e15)

  # The same script again, with a handle from before the first time too.
  versions <- nrow(icebergr_metadata_log(tbl))
  expect_equal(unclass(icebergr_cite(icebergr_scan(tbl, filter = id < 3), tag = "smith-2027")), unclass(cited))
  expect_equal(nrow(icebergr_metadata_log(icebergr_reload(tbl))), versions)
  # A scan of the tag says so by itself.
  expect_equal(icebergr_cite(icebergr_scan(tbl, ref = "smith-2027"))$tag, "smith-2027")
  expect_null(icebergr_cite(icebergr_scan(tbl, ref = "main"))$tag)

  untagged <- icebergr_cite(tbl)
  tbl <- icebergr_append(tbl, icebergr_collect(tbl))
  untagged <- icebergr_cite(tbl)
  tbl <- icebergr_append(tbl, icebergr_collect(icebergr_scan(tbl, filter = id == 1)))
  tbl <- suppressMessages(icebergr_expire_snapshots(tbl, older_than = Sys.time() + 60, retain_last = 1, delete_files = TRUE))
  expect_true(icebergr_verify(cited, tbl))
  err <- expect_error(icebergr_verify(untagged, tbl), class = "icebergr_not_found")
  expect_match(conditionMessage(err), paste0("The cited snapshot, ", untagged$snapshot, ", is not in the table"), fixed = TRUE)

  # A name that is taken.
  err <- expect_error(icebergr_cite(tbl, tag = "smith-2027"), class = "icebergr_already_exists")
  expect_match(conditionMessage(err), paste("It is at", cited$snapshot), fixed = TRUE)
  tbl <- icebergr_create_branch(tbl, "audit")
  expect_error(icebergr_cite(tbl, tag = "audit"), "already has a branch \"audit\"", class = "icebergr_already_exists")
  expect_error(icebergr_cite(tbl, tag = ""), "`tag` must not be empty")
})

test_that("a filter is written as code with every value that it can have", {
  catalog <- local_directory_catalog()
  values <- edge_values()
  for (type in names(values)) {
    x <- values[[type]]
    tbl <- icebergr_write(catalog, paste0("db.", type), tibble::tibble(x = x))
    known <- which(!is.na(x))
    for (i in known) {
      value <- x[[i]]
      scan <- if (is.logical(value)) {
        icebergr_scan(tbl, filter = x == !!value)
      } else {
        icebergr_scan(tbl, filter = !(x < !!value) | x == !!value)
      }
      # It has been read back and compared with what it is to say.
      expect_type(exact_filter(check_scan(scan)), "character")
    }
    expect_code_reads_the_same(icebergr_scan(tbl, filter = x %in% !!x[known] & !is.na(x)))
    expect_code_reads_the_same(icebergr_scan(tbl, filter = x %in% !!x))
    expect_code_reads_the_same(icebergr_scan(tbl, filter = x == !!x[[known[[2L]]]]))
  }
})

test_that("each condition is written as code that says the same", {
  skip_on_cran()
  catalog <- local_directory_catalog()
  data <- tibble::tibble(
    id = 1:4, flag = c(TRUE, FALSE, NA, TRUE), x = c(1, NaN, NA, Inf), `two words` = c("ab", "b", NA, "a"),
    `sp{ }ecial` = 4:1, summer = c(1L, NA, 3L, 4L),
    place = tibble::tibble(lat = c(1.5, 2, NA, 4), `the name` = c("a", NA, "c", "d"), inner = tibble::tibble(z = 1:4))
  )
  names(data)[names(data) == "summer"] <- "\u00e9t\u00e9"
  tbl <- icebergr_write(catalog, "db.t", data)
  for (filter in rlang::exprs(
    TRUE, FALSE, flag, !flag, flag == TRUE, is.na(flag), !is.na(x), is.nan(x), !is.nan(x), is.finite(x), is.infinite(x),
    (flag == TRUE) %in% TRUE, !((id > 2) %in% TRUE), xor(id > 2, flag), between(id, 2, 3), id %in% integer(),
    x %in% NaN, x %in% NA, x %in% c(1, NaN, NA), !(x %in% c(1, NA)), startsWith(`two words`, "a"), grepl("^a", `two words`),
    id > 1 & (flag | is.na(flag)) & x > 0, id > 1 & (flag & x > 0), (id > 1 & flag) | x > 0, id == 1 | (id == 2 | id == 3),
    !(id > 1 & flag), !(id == 1), `sp{ }ecial` > 2, .data[["\u00e9t\u00e9"]] >= 3, place$lat > 1.6, place$`the name` == "a",
    place$inner$z %in% c(1L, 4L), .data[["two words"]] == "b"
  )) {
    cited <- expect_code_reads_the_same(do.call(icebergr_scan, list(tbl, filter = filter)))
    # What is in braces has to be balanced in BibTeX.
    inside <- strsplit(cited$code, "")[[1L]]
    expect_false(any(inside %in% c("{", "}")), info = cited$code)
  }
  expect_code_reads_the_same(icebergr_scan(tbl, select = c("place", `a b` = "id", "sp{ }ecial", z = "two words")))
  expect_code_reads_the_same(icebergr_scan(tbl, select = "flag"))
  expect_code_reads_the_same(icebergr_scan(tbl, filter = ID > 2, select = "TWO WORDS", case_sensitive = FALSE))

  # A name with a dot in it.
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  dotted <- icebergr_append(icebergr_create_table(catalog, c("db", "daily.v2"), data["id"]), data["id"])
  expect_match(expect_code_reads_the_same(icebergr_scan(dotted))$code, "icebergr_table(c(\"db\", \"daily.v2\"))", fixed = TRUE)
})

test_that("code is the same in a locale without letters, and in one that has some", {
  schema <- list(name = c("\u00e9t\u00e9", "a b"), inside = list(parent = character(), name = character()))
  # Not every computer has a Latin-1 locale, and its name differs. Alpine takes any name for UTF-8.
  is_there <- function(locale) {
    withr::with_locale(c(LC_CTYPE = "C"), {
      nzchar(suppressWarnings(Sys.setlocale("LC_CTYPE", locale))) && !l10n_info()[["UTF-8"]]
    })
  }
  for (locale in Filter(is_there, c("C", "en_US.ISO8859-1", "en_US.iso88591"))) {
    withr::with_locale(c(LC_CTYPE = locale), {
      expect_equal(string_code(c("Z\u00fcrich \U0001f600", "a")), c("\"Z\\u00fcrich \\U0001f600\"", "\"a\""), info = locale)
      expect_equal(column_code("\u00e9t\u00e9", schema), ".data[[\"\\u00e9t\\u00e9\"]]", info = locale)
      expect_equal(column_code("a b", schema), "`a b`", info = locale)
    })
  }
})

test_that("what cannot be read again is not cited", {
  tbl <- local_events()
  first <- summary(tbl)$snapshot_id
  expect_error(icebergr_cite(icebergr_scan(tbl, limit = 3)), "A scan with a `limit` cannot be cited")
  expect_error(icebergr_cite(icebergr_scan(tbl, after = first)), "A scan with `after` cannot be cited")
  local <- suppressMessages(icebergr_scan(tbl, filter = nchar(kind) > 0, unsupported = "local"))
  expect_error(icebergr_cite(local), "conditions that R evaluates cannot be cited")
  expect_error(icebergr_cite(data.frame(a = 1)), "icebergr_scan")
  expect_error(icebergr_cite(tbl, "smith", "Ann"), "needs names of its own")
  expect_error(icebergr_cite(tbl, rows = 5), "`rows` is for icebergr_cite() itself to say", fixed = TRUE)
  catalog <- own(tbl, "catalog")
  empty <- icebergr_create_table(catalog, "db.empty", data.frame(a = 1))
  expect_error(icebergr_cite(empty), "no snapshot yet that could be cited")
  # None of them has left a tag.
  expect_error(icebergr_cite(icebergr_scan(tbl, limit = 3), tag = "x"), "limit")
  expect_equal(icebergr_refs(icebergr_reload(tbl))$name, "main")

  # The columns that a snapshot was written with are not those that the table has now.
  wider <- icebergr_update_schema(tbl, add = data.frame(more = 1), rename = c(sort = "kind"), types = c(id = "long"))
  for (scan in list(
    icebergr_scan(wider), icebergr_scan(wider, select = "more"), icebergr_scan(wider, filter = sort == "a", select = "day"),
    icebergr_scan(wider, select = "id"), icebergr_scan(wider, ref = "main")
  )) {
    err <- expect_error(icebergr_cite(scan), "columns were changed after its last snapshot")
    expect_match(conditionMessage(err), first, fixed = TRUE)
  }
  expect_code_reads_the_same(icebergr_scan(wider, select = c("day", "amount"), filter = amount > 1))
  expect_code_reads_the_same(icebergr_scan(wider, snapshot_id = first))
})

test_that("a checksum is of the rows, however they are stored", {
  catalog <- local_directory_catalog()
  data <- tibble::tibble(id = 1:5000, part = id %% 3L, x = sin(id), s = as.character(id %% 7L))
  sum_of <- function(x) {
    cited <- icebergr_cite(x)
    c(cited$rows, cited$checksum)
  }
  one <- icebergr_write(catalog, "db.one", data)
  want <- sum_of(one)
  expect_equal(want[[1L]], "5000")
  several <- icebergr_write(catalog, "db.several", data[5000:2001, ], partition_by = "part", properties = c(write.parquet.compression.codec = "gzip"))
  several <- icebergr_append(several, data[1:2000, ])
  expect_equal(sum_of(several), want)
  expect_true(icebergr_verify(icebergr_cite(one), icebergr_scan(several, batch_size = 7, concurrency = 1)))
  same <- suppressMessages(icebergr_compact(several, files = icebergr_files(several)$file_path, dry_run = FALSE))
  expect_equal(sum_of(same), want)
  # Of a part of the columns, and in another order.
  expect_false(sum_of(icebergr_scan(one, select = c("part", "id", "x", "s")))[[2L]] == want[[2L]])
  expect_equal(sum_of(icebergr_scan(one, select = c("id", "part"))), sum_of(icebergr_scan(several, select = c("id", "part"))))

  # One value that is another, and one row that is there twice while another is not.
  other <- data
  other$x[[17L]] <- other$x[[17L]] + 1e-15
  err <- expect_error(
    icebergr_verify(icebergr_cite(one), icebergr_scan(icebergr_write(catalog, "db.other", other))),
    class = "icebergr_not_as_cited"
  )
  expect_match(conditionMessage(err), "There are as many, 5,000 rows, but not all of them are the same", fixed = TRUE)
  twice <- icebergr_write(catalog, "db.twice", data[c(1, 1, 3:5000), ])
  expect_error(icebergr_verify(icebergr_cite(one), icebergr_scan(twice)), class = "icebergr_not_as_cited")
  expect_error(
    icebergr_verify(icebergr_cite(one), icebergr_scan(one, filter = id > 1)),
    "There were 5,000 rows, and here there are 4,999",
    class = "icebergr_not_as_cited"
  )
})

test_that("a checksum stays what it was", {
  # Worked out with PyIceberg and hashlib; see tests/engines/read_back.py. Citations are kept
  # for years, so another number here would be a bug and not a new expectation.
  skip_if_not_installed("bit64")
  skip_if_not_installed("hms")
  skip_if_not_installed("blob")
  catalog <- local_directory_catalog()
  icebergr_create_namespace(catalog, "db")
  data <- tibble::tibble(
    b = c(TRUE, NA), i = c(258L, NA), l = bit64::as.integer64(c("9007199254740993", "-1")), f = c(0.5, NaN), d = c(-0, NaN),
    dec = c("-1.29", "12345678901234567890.12"), day = as.Date(c("1969-12-31", "2026-12-27")),
    time = hms::hms(c(0.000001, 86399)), at = as.POSIXct(c(-1e-6, 1790000000.123456), origin = "1970-01-01", tz = "UTC"),
    s = c("", "\u00e9"), u = c("f79c3e09-677c-4bbd-a479-3f349cb785e7", NA), bin = blob::blob(as.raw(0:2), raw(0)),
    fix = blob::blob(as.raw(1:4), NULL), list = list(c(1L, NA), integer()), st = tibble::tibble(a = c(1L, NA), b = c("x", "y"))
  )
  types <- c(f = "float", dec = "decimal(38, 2)", u = "uuid", fix = "fixed[4]")
  tbl <- icebergr_append(icebergr_create_table(catalog, "db.t", data, types = types), data)
  expect_equal(icebergr_cite(tbl)$checksum, "icebergr-1:914dea4a6462a32e92f1b19862f9799d")
})

test_that("a citation is read from a bibliography, and nothing in it is run", {
  tbl <- local_events()
  scan <- icebergr_scan(tbl, filter = kind == "a" | day > as.Date("2026-01-04"), select = c(n = "id", "day"))
  cited <- icebergr_cite(scan, tag = "v1")
  # BibTeX has one space for any white space.
  text <- gsub("\\s+", " ", paste(toBibtex(cited), collapse = "\n"))
  field <- function(name) sub(paste0(".*[ ,]", name, " = [{](.*?)[}],? .*"), "\\1", text, perl = TRUE)
  from_file <- function(...) {
    fields <- list(rows = field("rows"), checksum = field("checksum"), code = field("code"))
    do.call(utils::bibentry, c(list("Misc", title = "Events"), utils::modifyList(fields, list(...))))
  }
  expect_false(grepl("\n", from_file()$code))
  expect_true(icebergr_verify(from_file(), tbl))

  touched <- withr::local_tempfile()
  bad <- function(code) from_file(code = code)
  runs <- paste0("file.create(\"", normalizePath(touched, "/", mustWork = FALSE), "\")")
  code <- field("code")
  for (evil in c(
    runs, paste0(code, "; ", runs), sub("filter = ", paste0("filter = id > ", runs, " & "), code, fixed = TRUE),
    sub("select = ", paste0("select = {", runs, "; \"id\"}, x = "), code, fixed = TRUE),
    sub("select = c(", paste0("select = c(", runs, ", "), code, fixed = TRUE),
    sub("filter = ", paste0("filter = id > base::", runs, " & "), code, fixed = TRUE),
    sub("filter = ", paste0("filter = id > (function() ", runs, ")() & "), code, fixed = TRUE),
    sub("snapshot_id = ", paste0("snapshot_id = ", runs, " + "), code, fixed = TRUE),
    sub("snapshot_id = ", paste0("batch_size = ", runs, ", snapshot_id = "), code, fixed = TRUE),
    "icebergr_collect(1)", "1 +", "", "x"
  )) {
    expect_error(icebergr_verify(bad(evil), tbl), info = evil)
    expect_false(file.exists(touched), info = evil)
  }
  # Where the code connects to is not looked at: the rows are those of the table that is given.
  expect_true(icebergr_verify(bad(sub("icebergr_catalog(.*?)[)]", "nowhere()", code, perl = TRUE)), tbl))

  expect_error(icebergr_verify(from_file(checksum = "icebergr-9:abc"), tbl), "does not know the checksum \"icebergr-9:abc\"")
  expect_error(icebergr_verify(utils::bibentry("Misc", title = "x"), tbl), "does not say what to compare with")
  expect_error(icebergr_verify("x", tbl), "must be what icebergr_cite() returned", fixed = TRUE)
  expect_error(icebergr_verify(from_file(), 5), "`x` must be a table")
  other <- icebergr_write(own(tbl, "catalog"), "db.other", data.frame(id = 1L))
  expect_error(icebergr_verify(cited, other), "or this is another table", class = "icebergr_not_found")
})

test_that("a citation says how far it has got", {
  tbl <- local_events()
  withr::local_options(icebergr.progress = TRUE)
  local_mocked_bindings(progress_after = 0, progress_every = 0)
  expect_match(paste(utils::capture.output(icebergr_cite(tbl), type = "message"), collapse = ""), "read [01] of 1 file")
})

test_that("a number in the code of a citation is the same one when the code runs", {
  withr::local_seed(20261228)
  x <- c(
    0.5, 0.1 + 0.2, 1 / 3, 1e-7, 2^56 + 16, 2^-1074, .Machine$double.xmax, -Inf,
    stats::rnorm(200) * 10^stats::runif(200, -30, 30)
  )
  read <- vapply(number_code(x), function(code) eval(parse(text = code)), 0)
  expect_identical(unname(read), x)
})
