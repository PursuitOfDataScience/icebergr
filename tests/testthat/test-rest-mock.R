# A REST catalog, served by a local mock. Before storage followed each file's
# location, a REST catalog whose warehouse is a name (the common case) gave
# iceberg-rust no storage factory, and every icebergr_table() failed with
# "StorageFactory must be provided", although listing worked.

skip_if_not_installed("webfakes")
skip_on_cran()

json_escape <- function(x) {
  x <- gsub("\\", "\\\\", x, fixed = TRUE)
  gsub('"', '\\"', x, fixed = TRUE)
}

# A mock REST catalog serving one table, db.events, from `location`, with
# `metadata` as its metadata JSON.
mock_rest <- function(location, metadata, env = parent.frame()) {
  app <- webfakes::new_app()
  send <- function(res, body) {
    res$set_type("application/json")
    res$send(body)
  }
  app$get("/v1/config", function(req, res) {
    res$set_type("application/json")
    res$send('{"defaults":{},"overrides":{}}')
  })
  app$get("/v1/namespaces", function(req, res) {
    res$set_type("application/json")
    res$send('{"namespaces":[["db"]]}')
  })
  app$get("/v1/namespaces/db/tables", function(req, res) {
    res$set_type("application/json")
    res$send('{"identifiers":[{"namespace":["db"],"name":"events"}]}')
  })
  body <- sprintf('{"metadata-location":"%s","metadata":%s,"config":{}}', json_escape(location), metadata)
  app$get("/v1/namespaces/db/tables/events", function(req, res) {
    res$set_type("application/json")
    res$send(body)
  })
  local_web(app, env)
}

local_rest_table <- function(env = parent.frame()) {
  warehouse <- withr::local_tempdir(.local_envir = env)
  memory <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(memory, "db")
  tbl <- seed_table(memory, "db.events", data.frame(id = 1:3L))
  list(
    warehouse = warehouse,
    location = tbl$metadata_location,
    metadata = paste(readLines(tbl$metadata_location, warn = FALSE), collapse = "\n")
  )
}

test_that("a REST catalog opens and reads a table with the default storage", {
  fixture <- local_rest_table()
  web <- mock_rest(fixture$location, fixture$metadata)
  catalog <- icebergr_catalog("rest", uri = sub("/$", "", web$url()))
  expect_equal(icebergr_list_namespaces(catalog), "db")
  expect_equal(icebergr_list_tables(catalog, "db"), "events")
  tbl <- icebergr_table(catalog, "db.events")
  expect_equal(sort(icebergr_collect(tbl)$id), 1:3)
  # A warehouse given by name changes nothing.
  named <- icebergr_catalog("rest", uri = sub("/$", "", web$url()), warehouse = "analytics")
  expect_equal(icebergr_count(icebergr_table(named, "db.events")), 3)
})

test_that("a table in object storage this build cannot reach says which build can", {
  skip_if("s3" %in% icebergr_spec_support()$cargo_features)
  fixture <- local_rest_table()
  root <- icebergr:::as_iceberg_location(normalizePath(fixture$warehouse))
  remote <- gsub(root, "s3://bucket/wh", fixture$metadata, fixed = TRUE)
  web <- mock_rest(sub(root, "s3://bucket/wh", fixture$location, fixed = TRUE), remote)
  catalog <- icebergr_catalog("rest", uri = sub("/$", "", web$url()))
  tbl <- icebergr_table(catalog, "db.events")
  expect_error(icebergr_collect(tbl), "ICEBERGR_CARGO_FEATURES=s3")
  expect_error(icebergr_collect(tbl), "r-universe")
})

test_that("a table from the future says what in it is new", {
  fixture <- local_rest_table()
  opened <- function(from, to) {
    metadata <- sub(from, to, fixture$metadata)
    expect_false(identical(metadata, fixture$metadata))
    web <- mock_rest(fixture$location, metadata, env = parent.frame())
    icebergr_table(icebergr_catalog("rest", uri = sub("/$", "", web$url())), "db.events")
  }
  e <- expect_error(opened('"format-version": *[0-9]', '"format-version":4'), class = "icebergr_error")
  expect_match(conditionMessage(e), "Unsupported table format version: 4", fixed = TRUE)
  expect_match(conditionMessage(e), "versions 1 to 3. The data is intact", fixed = TRUE)
  e <- expect_error(opened('"type": *"int"', '"type":"color"'), class = "icebergr_error")
  expect_match(conditionMessage(e), 'Cannot read the field "id": Unknown type "color"', fixed = TRUE)
  expect_match(conditionMessage(e), "The data is intact", fixed = TRUE)
})
