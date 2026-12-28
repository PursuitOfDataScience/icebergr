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
# `metadata` as its metadata JSON and `more` in its answer. GET /asked says what
# X-Iceberg-Access-Delegation was in the last request for the table.
mock_rest <- function(location, metadata, more = NULL, env = parent.frame()) {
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
  body <- sprintf(
    '{"metadata-location":"%s","metadata":%s,%s}', json_escape(location), metadata,
    paste(c('"config":{}', more), collapse = ",")
  )
  app$get("/v1/namespaces/db/tables/events", function(req, res) {
    app$locals$asked <- req$get_header("X-Iceberg-Access-Delegation")
    res$set_type("application/json")
    res$send(body)
  })
  app$get("/asked", function(req, res) {
    res$send(paste0("asked: ", app$locals$asked))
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

test_that("a table of which the account may see only a part is not shown at all", {
  fixture <- local_rest_table()
  opened <- function(restrictions) {
    web <- mock_rest(fixture$location, fixture$metadata, paste0('"read-restrictions":', restrictions), env = parent.frame())
    icebergr_table(icebergr_catalog("rest", uri = sub("/$", "", web$url())), "db.events")
  }
  for (nothing in c("null", '{"required-column-projections":[],"required-row-filter":{"type":"true"}}')) {
    tbl <- opened(nothing)
    expect_equal(sort(icebergr_collect(tbl)$id), 1:3)
    expect_equal(icebergr_count(tbl), 3)
    expect_equal(nrow(icebergr_files(tbl)), 1L)
  }

  mask <- '"required-column-projections":[{"field-id":1,"action":"show-last-4"}]'
  rows <- '"required-row-filter":{"type":"eq","term":"id","value":1}'
  tbl <- opened(sprintf("{%s,%s}", mask, rows))
  shows <- list(
    rows = function() icebergr_collect(tbl),
    one_row = function() icebergr_collect(icebergr_scan(tbl, limit = 1)),
    batches = function() icebergr_scan_batches(tbl, identity),
    stream = function() nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl)),
    # Neither of these reads a row.
    count = function() icebergr_count(tbl),
    plan = function() icebergr_scan_plan(icebergr_scan(tbl, filter = id == 1L)),
    # These have the smallest and the largest value of each column, or numbers of rows.
    files = function() icebergr_files(tbl),
    manifests = function() icebergr_manifests(tbl),
    check = function() icebergr_check(tbl),
    # And these would tell how many rows there are of a kind.
    delete = function() icebergr_delete(tbl, id == 1L),
    overwrite = function() icebergr_overwrite(tbl, data.frame(id = 1L), where = TRUE),
    upsert = function() icebergr_upsert(tbl, data.frame(id = 1L), by = "id"),
    compact = function() icebergr_compact(tbl)
  )
  for (what in names(shows)) {
    err <- expect_error(shows[[what]](), class = "icebergr_restricted", info = what)
    expect_match(conditionMessage(err), "Cannot read db.events: the catalog lets this account see only a part of it.", fixed = TRUE)
    expect_match(conditionMessage(err), 'values of "id" masked and some of the rows left out', fixed = TRUE)
  }
  # The catalog has sent this itself.
  expect_equal(icebergr_schema(tbl)$name, "id")
  expect_equal(nrow(icebergr_snapshots(tbl)), 1L)
  expect_output(print(tbl), "db.events")

  err <- expect_error(icebergr_collect(opened(sprintf("{%s}", rows))), class = "icebergr_restricted")
  expect_match(conditionMessage(err), "It wants some of the rows left out,", fixed = TRUE)
  err <- expect_error(icebergr_collect(opened(sprintf("{%s}", mask))), class = "icebergr_restricted")
  expect_match(conditionMessage(err), 'It wants values of "id" masked,', fixed = TRUE)
})

test_that("a catalog is asked for keys to its storage where they are of use", {
  fixture <- local_rest_table()
  web <- mock_rest(fixture$location, fixture$metadata)
  withr::local_envvar(stats::setNames(rep(NA, length(credential_vars)), names(credential_vars)))
  asked <- function(...) {
    icebergr_table(icebergr_catalog("rest", uri = sub("/$", "", web$url()), ...), "db.events")
    readLines(web$url("/asked"), warn = FALSE)
  }
  remote <- any(c("s3", "gcs", "azure") %in% icebergr_spec_support()$cargo_features)
  expect_equal(asked(), if (remote) "asked: vended-credentials" else "asked: ")
  expect_equal(asked(storage = "local"), "asked: ")
  expect_equal(asked("header.x-iceberg-access-delegation" = "remote-signing"), "asked: remote-signing")
  expect_equal(asked("header.X-Iceberg-Access-Delegation" = ""), "asked: ")
  # The user has a key already.
  withr::local_envvar(ICEBERGR_S3_ACCESS_KEY_ID = "mine", ICEBERGR_S3_SECRET_ACCESS_KEY = "secret")
  expect_equal(asked(), "asked: ")
})

test_that("the levels of a namespace are asked for as the server wants them", {
  asked_for <- function(config) {
    app <- webfakes::new_app()
    app$locals$asked <- character()
    app$use(function(req, res) {
      app$locals$asked <- c(app$locals$asked, req$url)
      "next"
    })
    app$get("/v1/config", function(req, res) {
      res$set_type("application/json")
      res$send(config)
    })
    app$get("/asked", function(req, res) {
      res$send(paste(app$locals$asked, collapse = "\n"))
    })
    app$get(webfakes::new_regexp("^/v1/namespaces/.*/tables$"), function(req, res) {
      res$set_type("application/json")
      res$send('{"identifiers":[{"namespace":["a","b"],"name":"daily.v2"}]}')
    })
    web <- local_web(app, parent.frame())
    base <- sub("/$", "", web$url())
    catalog <- icebergr_catalog("rest", uri = base)
    expect_equal(icebergr_list_tables(catalog, "a.b"), "daily.v2")
    icebergr_list_tables(catalog, I("a.b"))
    icebergr_list_tables(catalog, c("a b", "c/d"))
    expect_false(icebergr_table_exists(catalog, c("a", "b", "daily.v2")))
    asked <- readLines(paste0(base, "/asked"), warn = FALSE)
    asked <- grep("/v1/namespaces/", asked, fixed = TRUE, value = TRUE)
    # webfakes has decoded some of it already.
    vapply(sub("^.*/v1/namespaces/", "", asked), utils::URLdecode, "", USE.NAMES = FALSE)
  }
  # The separator that Iceberg has always used, and one of those that some gateways need.
  unnamed <- asked_for('{"defaults":{},"overrides":{}}')
  expect_equal(unnamed, c("a\037b/tables", "a.b/tables", "a b\037c/d/tables", "a\037b/tables/daily.v2"))
  named <- asked_for('{"defaults":{},"overrides":{"namespace-separator":"%2E"}}')
  expect_equal(named, c("a.b/tables", "a.b/tables", "a b.c/d/tables", "a.b/tables/daily.v2"))
})
