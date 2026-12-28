# Text that R does not know to be UTF-8.

text_of <- function(...) rawToChar(as.raw(c(...)))
# "café" in UTF-8 and in Latin-1, and nothing says so.
plain_utf8 <- text_of(0x63, 0x61, 0x66, 0xc3, 0xa9)
plain_latin1 <- text_of(0x63, 0x61, 0x66, 0xe9)
latin1 <- plain_latin1
Encoding(latin1) <- "latin1"
cafe <- "caf\u00e9"

test_that("names and settings can be in Latin-1", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, c("db", latin1), data.frame(id = 1:2, name = c(latin1, "tea")))
  expect_true(icebergr_table_exists(catalog, c("db", cafe)))
  expect_true(icebergr_table_exists(catalog, c("db", latin1)))
  # A directory has no properties.
  memory <- local_catalog()
  icebergr_create_namespace(memory, latin1, properties = stats::setNames(latin1, latin1))
  expect_true(cafe %in% icebergr_list_namespaces(memory))
  properties <- icebergr_namespace_properties(memory, cafe)
  expect_equal(properties$value[properties$name == cafe], cafe)

  tbl <- icebergr_update_properties(tbl, set = stats::setNames(latin1, latin1))
  properties <- icebergr_properties(tbl)
  expect_equal(properties$value[properties$name == cafe], cafe)
  tbl <- icebergr_create_tag(tbl, latin1)
  expect_true(cafe %in% icebergr_refs(tbl)$name)
  expect_equal(icebergr_collect(icebergr_scan(tbl, ref = latin1))$name, c(cafe, "tea"))
  tbl <- icebergr_append(tbl, data.frame(id = 3L, name = NA_character_), properties = stats::setNames(latin1, latin1))
  tbl <- icebergr_update_schema(tbl, rename = stats::setNames("name", latin1), doc = c(id = latin1))
  expect_equal(icebergr_schema(tbl)$name, c("id", cafe))
  expect_equal(icebergr_schema(tbl)$doc[[1L]], cafe)
  expect_equal(icebergr_collect(icebergr_scan(tbl, select = latin1))[[cafe]], c(cafe, "tea", NA))
  tbl <- icebergr_update_partitions(tbl, add = latin1)
  expect_equal(icebergr_partitions(tbl)$source_name, cafe)
})

test_that("a name that is no text is an error", {
  skip_if(l10n_info()[["Latin-1"]], "every byte is a letter in this locale")
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2))
  expect_error(icebergr_update_properties(tbl, set = c(a = plain_latin1)), "is not UTF-8")
  expect_error(icebergr_table(catalog, c("db", plain_latin1)), "is not UTF-8")
  expect_error(icebergr_create_namespace(catalog, plain_latin1), "is not UTF-8")
  expect_error(icebergr_scan(tbl, select = plain_latin1), "is not UTF-8")
  # Whatever R code did not look at, on its way to Rust.
  expect_error(rs_table_exists(catalog$ptr, "db", plain_latin1), "is not UTF-8")
})

test_that("in the C locale, letters are UTF-8 if they can be", {
  # cron and many batch systems start R in it.
  skip_on_os("windows")
  withr::local_locale(LC_CTYPE = "C")
  skip_if(in_utf8_locale(), "this system's C locale knows UTF-8")
  catalog <- local_directory_catalog()
  data <- data.frame(id = 1:3, name = c(plain_utf8, "tea", NA), kind = factor(c("tea", plain_utf8, "tea")))
  data[[plain_utf8]] <- 1:3
  data$list <- list(plain_utf8, NULL, c("a", plain_utf8))
  tbl <- expect_silent(icebergr_write(catalog, "db.t", data, partition_by = plain_utf8, sort_by = "id"))
  got <- icebergr_collect(tbl)
  got <- got[order(got$id), ]
  expect_equal(names(got), c("id", "name", "kind", cafe, "list"))
  expect_equal(got$name, c(cafe, "tea", NA))
  expect_equal(got$kind, c("tea", cafe, "tea"))
  expect_equal(got$list[[3L]], c("a", cafe))
  expect_equal(icebergr_partitions(tbl)$source_name, cafe)

  ids <- function(...) sort(icebergr_collect(icebergr_scan(tbl, ..., select = "id"))$id)
  expect_equal(ids(filter = name == !!plain_utf8), 1L)
  expect_equal(ids(filter = name == !!cafe), 1L)
  expect_equal(ids(filter = kind %in% !!c(plain_utf8, "x")), 2L)
  # A name in code, as a script in UTF-8 has it, and as R makes one from text.
  for (name in suppressWarnings(list(as.name(plain_utf8), as.name(cafe)))) {
    expect_equal(ids(filter = !!name > 1L), 2:3)
    expect_equal(ids(filter = .data$id > 1L & !!name < 3L), 2L)
  }
  other <- icebergr_write(catalog, "db.u", data[1:2], partition_by = paste0("truncate(2, `", "name", "`)"))
  other <- icebergr_update_schema(other, rename = stats::setNames("name", plain_utf8))
  other <- expect_silent(icebergr_update_partitions(other, add = paste0("bucket(4, `", plain_utf8, "`)")))
  expect_equal(icebergr_partitions(other)$source_name, c(cafe, cafe))
  more <- data[1, ]
  more$id <- 9L
  tbl <- icebergr_upsert(tbl, more, by = c("id", plain_utf8))
  expect_equal(ids(filter = name == !!cafe), c(1L, 9L))
  tbl <- icebergr_delete(tbl, name == !!plain_utf8)
  expect_equal(ids(), 2:3)

  # And bytes that are not text in UTF-8 are not guessed at.
  expect_error(
    icebergr_append(tbl, data.frame(id = 4L, name = plain_latin1)),
    "[\"`]name[\"`] holds text that is not UTF-8 \\(row 1\\)"
  )
  expect_error(icebergr_scan(tbl, filter = name == !!plain_latin1), "is not UTF-8")
  expect_error(icebergr_append(tbl, stats::setNames(data.frame(1), plain_latin1)), "The name of column 1 of the data is not UTF-8")
})
