test_that("a report has what somebody else asks for first", {
  # One line of it for each field.
  local_reproducible_output(width = 500)
  got <- icebergr_sitrep()
  expect_equal(got$versions[["icebergr"]], as.character(packageVersion("icebergr")))
  expect_equal(got$versions[["iceberg-rust"]], icebergr_spec_support()$iceberg_rust_version)
  expect_equal(got$packages[["nanoarrow"]], as.character(packageVersion("nanoarrow")))
  expect_gte(got$threads, 1L)
  # A computer without root certificates is told so, and the rest is there all the same.
  expect_true(is.na(got$https) || nzchar(got$https))
  shown <- paste(capture.output(print(got)), collapse = "\n")
  expect_match(shown, paste0("versions: +icebergr ", got$versions[["icebergr"]], ", iceberg-rust 0"))
  expect_match(shown, paste0("R: +", getRversion(), " on "))
  expect_match(shown, "storage: +local")
  expect_match(shown, "threads: +[0-9]+\n")
})

test_that("a report names what is set and never says what it holds", {
  local_reproducible_output(width = 500)
  withr::local_envvar(
    ICEBERGR_REST_TOKEN = "hush-1", AWS_SECRET_ACCESS_KEY = "hush-2",
    https_proxy = "http://me:hush-3@proxy.example.com", ICEBERGR_REST_SCOPE = "",
    ICEBERGR_TIMEOUT_SECONDS = "7", MY_OWN = "hush-4"
  )
  withr::local_options(icebergr.unsupported = "local", icebergr.progress = NULL)
  got <- icebergr_sitrep()
  names <- toupper(got$variables)
  expect_true(all(c("ICEBERGR_REST_TOKEN", "AWS_SECRET_ACCESS_KEY", "HTTPS_PROXY") %in% names))
  # Empty is as good as not set, and what icebergr does not heed is nobody's business.
  expect_false(any(c("ICEBERGR_REST_SCOPE", "MY_OWN") %in% names))
  expect_equal(got$time_limit, 7)
  expect_equal(got$options, list(icebergr.unsupported = "local"))
  shown <- c(capture.output(print(got)), unlist(lapply(got, format)))
  expect_false(any(grepl("hush", shown)))
  expect_match(shown, "icebergr.unsupported = \"local\"", all = FALSE, fixed = TRUE)
  withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = "0")
  expect_match(capture.output(print(icebergr_sitrep())), "time limit: +none", all = FALSE)
})
