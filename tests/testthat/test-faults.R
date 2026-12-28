# Commits whose answer is lost, refused or never comes, and the disk, the clock and
# the user getting in the way of one.
#
# What is at stake: a table's metadata names its data files. A commit that was made
# and is taken for a failure, whose files are then deleted, leaves a table that
# nobody can read. See src/rust/src/commit.rs.

# A REST catalog that can lose its answers, with a table of three rows in it.
faulty_catalog <- function(env = parent.frame()) {
  warehouse <- withr::local_tempdir(.local_envir = env)
  uri <- local_fault_server("rest_catalog.py", warehouse, env = env)
  withr::local_envvar(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = NA, .local_envir = env)
  catalog <- icebergr_catalog("rest", uri = uri)
  list(
    catalog = catalog, uri = uri, warehouse = warehouse,
    table = icebergr_write(catalog, "db.t", data.frame(id = 1:3)),
    # Nothing is wrong when the table is looked at from outside.
    now = function(name = "db.t") icebergr_table(icebergr_catalog("rest", uri = uri), name),
    # What becomes of changes from here on.
    mode = function(mode) invisible(ask(uri, "fault/", mode)),
    get = function(what) ask(uri, what)
  )
}

data_files <- function(warehouse) list.files(warehouse, "\\.parquet$", recursive = TRUE)

# How long to wait for an answer: not for ever where none comes, and otherwise as long as
# usual, since a busy computer can need seconds for anything.
patience <- function(fault) if (fault %in% c("hang", "silent")) "3" else NA

expect_ids <- function(tbl, ids) {
  expect_equal(sort(icebergr_collect(tbl)$id), ids)
}

test_that("a change that was made succeeds, whatever became of the answer", {
  on <- faulty_catalog()
  tbl <- on$table
  rows <- 3L
  for (fault in c("409once", "500", "502", "503", "504", "drop", "late", "hang")) {
    withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = patience(fault))
    on$mode(fault)
    tbl <- icebergr_append(tbl, data.frame(id = rows + 1:2))
    rows <- rows + 2L
    expect_ids(tbl, seq_len(rows))
    expect_ids(on$now(), seq_len(rows))
  }
  expect_length(data_files(on$warehouse), 9L)

  for (fault in c("500", "drop", "late", "hang")) {
    withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = patience(fault))
    on$mode(fault)
    tbl <- icebergr_update_properties(tbl, set = c(fault = fault))
    expect_equal(subset(icebergr_properties(tbl), name == "fault")$value, fault)
    column <- paste0("c", fault)
    tbl <- icebergr_update_schema(tbl, add = stats::setNames(data.frame(character()), column))
    expect_true(column %in% icebergr_schema(on$now())$name)
    tbl <- icebergr_update_sort_order(tbl, if (fault == "drop") "id" else paste0("desc(", column, ")"))
    expect_equal(icebergr_sort_order(on$now()), icebergr_sort_order(tbl))
  }
  on$mode("503")
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time(), retain_last = 1)
  expect_equal(nrow(icebergr_snapshots(on$now())), 1L)
  expect_ids(tbl, seq_len(rows))
})

test_that("a catalog that is busy is asked again", {
  on <- faulty_catalog()
  busy <- function(status, times, wait = 1) ask(on$uri, paste("busy", status, times, wait, sep = "/"))
  # Once for its configuration, and twice for the table.
  for (status in c(429, 503)) {
    busy(status, 3)
    took <- system.time(tbl <- on$now())[["elapsed"]]
    expect_gte(took, 3)
    expect_ids(tbl, 1:3)
  }
  # With 429 a server says that it did not look at the request, so a change is sent again.
  busy(429, 2)
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  expect_ids(on$now(), 1:4)
  expect_equal(nrow(icebergr_snapshots(tbl)), 2L)

  # Nobody waits for an hour, and who is not to wait at all does not.
  busy(429, 1, 3600)
  took <- system.time(err <- expect_error(on$now(), class = "icebergr_http_error"))[["elapsed"]]
  expect_equal(err$status, 429L)
  expect_match(conditionMessage(err), "429 Too Many Requests: busy", fixed = TRUE)
  expect_match(conditionMessage(err), "asks to wait 3600 seconds before the next try", fixed = TRUE)
  busy(503, 1, "Fri,%2031%20Dec%202100%2023:59:59%20GMT")
  err <- expect_error(on$now(), class = "icebergr_http_error")
  expect_match(conditionMessage(err), "asks to wait until Fri, 31 Dec 2100 23:59:59 GMT before", fixed = TRUE)
  busy(503, 1, "no")
  expect_error(
    icebergr_catalog("rest", uri = on$uri, "rest.client.max-retries" = 0), "503 Service Unavailable: busy",
    fixed = TRUE, class = "icebergr_http_error"
  )
})

test_that("a catalog is reached through a proxy where there is one", {
  on <- faulty_catalog()
  # The name leads nowhere, and the proxy knows better.
  open <- function() icebergr_table(icebergr_catalog("rest", uri = "http://catalog.invalid"), "db.t")
  withr::local_envvar(HTTP_PROXY = on$uri, http_proxy = NA, NO_PROXY = NA, no_proxy = NA, REQUEST_METHOD = NA)
  expect_ids(open(), 1:3)
  withr::local_envvar(NO_PROXY = "other.example,catalog.invalid")
  expect_error(open(), "http://catalog.invalid/v1/config", fixed = TRUE, class = "icebergr_error")
})

# Nothing that AWS's tools would find on this computer is to be of help.
local_no_aws_key <- function(env = parent.frame()) {
  withr::local_envvar(
    AWS_ACCESS_KEY_ID = NA, AWS_SECRET_ACCESS_KEY = NA, AWS_SESSION_TOKEN = NA, AWS_PROFILE = NA,
    AWS_REGION = NA, AWS_DEFAULT_REGION = NA, AWS_CONTAINER_CREDENTIALS_FULL_URI = NA,
    AWS_CONTAINER_CREDENTIALS_RELATIVE_URI = NA, AWS_ROLE_ARN = NA, AWS_WEB_IDENTITY_TOKEN_FILE = NA,
    AWS_EC2_METADATA_DISABLED = "true", AWS_CONFIG_FILE = "none", AWS_SHARED_CREDENTIALS_FILE = "none",
    .local_envir = env
  )
}

test_that("requests are signed with the AWS key that there is", {
  skip_if(!"s3" %in% icebergr_spec_support()$cargo_features, "this build has no S3")
  local_no_aws_key()
  on <- faulty_catalog()
  on$get("sign/glue/us-east-1")
  open <- function(..., region = "us-east-1") {
    suppressWarnings(icebergr_catalog(
      "rest",
      uri = on$uri, "rest.sigv4-enabled" = TRUE, "rest.signing-name" = "glue",
      "rest.signing-region" = region, ...
    ))
  }
  own <- c("rest.access-key-id" = "AKIDUSER", "rest.secret-access-key" = "se/cret+1")
  opened_with <- function(props, ...) do.call(open, c(as.list(props), list(...)))
  # With a body and without one, and with a path that has to be encoded.
  works <- function(catalog) {
    tbl <- icebergr_table(catalog, "db.t")
    rows <- icebergr_count(tbl)
    tbl <- icebergr_append(tbl, data.frame(id = rows + 1L))
    expect_ids(tbl, seq_len(rows + 1L))
    expect_true(icebergr_table_exists(catalog, "db.t"))
    expect_false(icebergr_table_exists(catalog, c("a b", "c/d+e")))
  }
  works(opened_with(own))
  guest <- c(AWS_ACCESS_KEY_ID = "ASIDGUEST", AWS_SECRET_ACCESS_KEY = "se/cret+2", AWS_SESSION_TOKEN = "a+token/=")
  withr::with_envvar(guest, works(open()))
  withr::with_envvar(c(AWS_CONTAINER_CREDENTIALS_FULL_URI = paste0(on$uri, "/key")), works(open()))
  file <- withr::local_tempfile(lines = c("[me]", "aws_access_key_id = AKIDUSER", "aws_secret_access_key = se/cret+1"))
  withr::with_envvar(c(AWS_SHARED_CREDENTIALS_FILE = file, AWS_PROFILE = "me"), works(open()))
  # The region can come from where AWS's tools have it, too.
  withr::with_envvar(c(guest, AWS_REGION = "us-east-1"), works(open(region = "")))

  refused <- function(code, message, class = "icebergr_error") {
    err <- expect_error(code, class = class)
    expect_match(conditionMessage(err), message, fixed = TRUE)
  }
  refused(open(), "found no AWS key to sign the request with")
  refused(open(), "Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
  refused(opened_with(own[1L]), "are of use only together")
  refused(opened_with(own, region = ""), "such as \"us-east-1\"")
  refused(opened_with(own, region = "eu-west-1"), "scoped to a valid region", "icebergr_http_error")
  own[[2L]] <- "another"
  refused(opened_with(own), "does not match the signature you provided", "icebergr_http_error")
})

test_that("AWS's own catalogs are signed for unasked, and see no other catalog's token", {
  skip_if(!"s3" %in% icebergr_spec_support()$cargo_features, "this build has no S3")
  local_no_aws_key()
  on <- faulty_catalog()
  on$get("sign/s3tables/eu-west-1")
  withr::local_envvar(
    AWS_ACCESS_KEY_ID = "AKIDUSER", AWS_SECRET_ACCESS_KEY = "se/cret+1", ICEBERGR_REST_TOKEN = "of-another",
    ICEBERGR_ALLOW_INSECURE_CREDENTIALS = "true",
    # The requests to Amazon end here.
    HTTP_PROXY = on$uri, http_proxy = NA, NO_PROXY = NA, no_proxy = NA, REQUEST_METHOD = NA
  )
  uri <- "http://s3tables.eu-west-1.amazonaws.com/iceberg"
  tbl <- icebergr_table(icebergr_catalog("rest", uri = uri), "db.t")
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  expect_ids(tbl, 1:4)
  expect_equal(on$get("seen"), "none")
  # Another catalog behind AWS's gateway may well want it.
  icebergr_catalog(
    "rest",
    uri = "http://catalog.invalid", "rest.auth.type" = "sigv4", "rest.signing-name" = "s3tables",
    "rest.signing-region" = "eu-west-1"
  )
  expect_equal(on$get("seen"), "Bearer of-another")

  # A signature is good for one address.
  on$get(paste0("move/", utils::URLencode("http://elsewhere.invalid/x?token=y", reserved = TRUE)))
  err <- expect_error(icebergr_catalog("rest", uri = uri), class = "icebergr_error")
  expect_match(
    conditionMessage(err), "refused to follow a redirect to http://elsewhere.invalid, because the request is signed",
    fixed = TRUE
  )
})

test_that("a change that was refused is an error and leaves nothing behind", {
  on <- faulty_catalog()
  files <- list.files(on$warehouse, recursive = TRUE)
  on$mode("409all")
  expect_error(
    icebergr_append(on$table, data.frame(id = 4:6)),
    "Commit conflict",
    class = "icebergr_concurrent_commit"
  )
  expect_error(icebergr_update_properties(on$table, set = c(a = "b")), class = "icebergr_concurrent_commit")
  # Nor when the catalog says that it is not allowed, which is no conflict.
  on$mode("403")
  expect_error(icebergr_append(on$table, data.frame(id = 4:6)), "403", class = "icebergr_permission")
  expect_error(icebergr_delete(on$table, id == 1), "403", class = "icebergr_permission")
  expect_equal(list.files(on$warehouse, recursive = TRUE), files)
  on$mode("ok")
  expect_ids(on$now(), 1:3)
  expect_equal(nrow(icebergr_properties(on$now())), 0L)
})

test_that("a change that nobody can vouch for says so and keeps its files", {
  on <- faulty_catalog()
  for (fault in c("lost", "page", "silent")) {
    withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = patience(fault))
    before <- data_files(on$warehouse)
    on$mode(fault)
    err <- expect_error(
      icebergr_append(on$table, data.frame(id = 4:6)),
      "not known",
      class = "icebergr_commit_unknown"
    )
    kept <- setdiff(data_files(on$warehouse), before)
    expect_length(kept, 1L)
    expect_equal(basename(err$files), basename(kept))
    expect_match(conditionMessage(err), basename(kept), fixed = TRUE)
    err <- expect_error(
      icebergr_update_properties(on$table, set = c(a = "b")),
      class = "icebergr_commit_unknown"
    )
    expect_length(err$files, 0L)
    expect_ids(on$now(), 1:3)
  }
  # A proxy's page is in the condition and not on the screen.
  withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = NA)
  on$mode("page")
  err <- expect_error(icebergr_append(on$table, data.frame(id = 4L)), class = "icebergr_http_error")
  expect_match(conditionMessage(err), "the server answered 502 Bad Gateway", fixed = TRUE)
  expect_no_match(conditionMessage(err), "<html", fixed = TRUE)
  expect_match(err$response, "nginx", fixed = TRUE)
  expect_equal(err$status, 502L)
})

test_that("rows are changed once whatever becomes of the answer, or not at all", {
  on <- faulty_catalog()
  rows <- data.frame(id = 1:4, v = letters[1:4])
  changes <- list(
    function(tbl, ...) icebergr_delete(tbl, id == 1L, ...),
    function(tbl, ...) icebergr_overwrite(tbl, data.frame(id = 9L, v = "z"), where = id >= 3, ...),
    function(tbl, ...) icebergr_upsert(tbl, data.frame(id = c(2L, 9L), v = c("y", NA)), by = "id", ...),
    function(tbl, ...) icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE, ...)
  )
  after <- list(2:4, c(1:2, 9L), c(1:4, 9L), 1:4)
  for (i in seq_along(changes)) {
    change <- function(...) suppressMessages(changes[[i]](...))
    for (fault in c("409once", "500", "drop")) {
      name <- paste0("db.t", fault, i)
      tbl <- icebergr_write(on$catalog, name, rows)
      on$mode(fault)
      expect_ids(change(tbl), after[[i]])
      on$mode("ok")
      expect_ids(on$now(name), after[[i]])
      expect_equal(nrow(icebergr_snapshots(on$now(name))), 2L)
    }

    name <- paste0("db.refused", i)
    tbl <- icebergr_write(on$catalog, name, rows, properties = c("commit.retry.total-timeout-ms" = "500"))
    files <- data_files(on$warehouse)
    on$mode("409all")
    for (conflict in c("error", "retry")) {
      expect_error(change(tbl, conflict = conflict), class = "icebergr_concurrent_commit")
      expect_equal(data_files(on$warehouse), files)
    }
    # Nothing is tried again that may have been done.
    on$mode("lost")
    err <- expect_error(change(tbl, conflict = "retry"), class = "icebergr_commit_unknown")
    expect_setequal(basename(err$files), basename(setdiff(data_files(on$warehouse), files)))
    on$mode("ok")
    expect_ids(on$now(name), 1:4)
  }
})

test_that("a commit finds the token it needs, however long ago the table was opened", {
  on <- faulty_catalog()
  on$get("life/2")
  withr::local_envvar(ICEBERGR_REST_CREDENTIAL = "id:secret")
  tbl <- icebergr_table(icebergr_catalog("rest", uri = on$uri), "db.t")
  Sys.sleep(2.1)
  tbl <- icebergr_append(tbl, data.frame(id = 4:6))
  Sys.sleep(2.1)
  tbl <- icebergr_update_properties(tbl, set = c(owner = "me"))
  expect_ids(tbl, 1:6)
  expect_gte(as.integer(on$get("tokens")), 3L)
})

test_that("a table whose creation went unanswered says that it is there", {
  on <- faulty_catalog()
  for (fault in c("500", "drop")) {
    on$mode(fault)
    name <- paste0("db.new_", fault)
    expect_error(icebergr_create_table(on$catalog, name, data.frame(id = 1L)), "The table is there now")
    on$mode("ok")
    expect_ids(icebergr_append(on$now(name), data.frame(id = 1L)), 1L)
  }
  on$mode("lost")
  expect_error(icebergr_create_table(on$catalog, "db.none", data.frame(id = 1L)), "504")
  expect_false(icebergr_table_exists(on$catalog, "db.none"))
})

# Change `on`'s table `name` in another process, which gets a Ctrl-C when the first new data
# file is there, or `after` seconds later. Returns what it printed. A change that fails writes no
# file, so what waits for one ends with the process.
interrupted <- function(on, change, name = "db.t", after = 0) {
  in_processes(1, c(
    "tbl <- icebergr_table(icebergr_catalog('rest', uri = a[[1]]), a[[3]])",
    "files <- length(list.files(a[[2]], '[.]parquet$', recursive = TRUE))",
    "wait <- sprintf('while [ $(find %s -name \"*.parquet\" | wc -l) -le %d ]; do', a[[2]], files)",
    "ctrl_c <- 'kill -0 %1$d || exit; sleep 0.02; done; sleep %2$s; kill -INT %1$d'",
    "system(paste('(', wait, sprintf(ctrl_c, Sys.getpid(), a[[4]]), ') 2>/dev/null &'))",
    "tryCatch({", change, "cat('done')}, interrupt = function(e) cat('interrupted'))"
  ), args = c(on$uri, on$warehouse, name, after))
}

test_that("Ctrl-C while an append writes ends it and leaves nothing behind", {
  on <- faulty_catalog()
  said <- interrupted(on, "icebergr_append(tbl, data.frame(id = 1:3e7))")
  expect_equal(said, "interrupted")
  expect_length(data_files(on$warehouse), 1L)
  expect_ids(on$now(), 1:3)
})

test_that("Ctrl-C while rows are written again ends that and leaves nothing behind", {
  on <- faulty_catalog()
  icebergr_write(on$catalog, "db.big", data.frame(id = 1:2e7, x = 0L))
  files <- data_files(on$warehouse)
  changes <- c(
    "icebergr_delete(tbl, id == 1)", "icebergr_upsert(tbl, data.frame(id = 1L, x = 1L), by = 'id')",
    "icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE)"
  )
  for (change in changes) {
    said <- interrupted(on, change, "db.big")
    expect_equal(said, "interrupted")
    expect_equal(data_files(on$warehouse), files)
  }
  expect_equal(icebergr_count(on$now("db.big")), 2e7)
})

test_that("Ctrl-C while the catalog keeps a commit waiting says whether it was made", {
  on <- faulty_catalog()
  on$mode("hang")
  said <- interrupted(on, "icebergr_append(tbl, data.frame(id = 4L))", after = 1)
  expect_equal(said, "Interrupted once the change was committed, so the table has it.\ninterrupted")
  expect_ids(on$now(), 1:4)
  on$mode("silent")
  said <- interrupted(on, "icebergr_append(tbl, data.frame(id = 5L))", after = 1)
  expect_match(said, "ERROR: Could not commit the append: interrupted before the catalog answered\n.*not known")
  expect_ids(on$now(), 1:4)
  expect_length(data_files(on$warehouse), 3L)
})

test_that("a hard link whose answer NFS loses is found to have been made", {
  warehouse <- withr::local_tempdir()
  armed <- withr::local_tempfile()
  said <- in_processes(1, c(
    "catalog <- icebergr_catalog('directory', warehouse = a[[1]])",
    "icebergr_create_namespace(catalog, 'db')",
    "lose <- function() invisible(file.create(a[[2]]))",
    "lose(); tbl <- icebergr_create_table(catalog, 'db.t', data.frame(id = 1:3))",
    "lose(); tbl <- icebergr_append(tbl, data.frame(id = 1:3))",
    "lose(); tbl <- icebergr_update_schema(tbl, add = data.frame(x = 1))",
    "lose(); tbl <- icebergr_update_properties(tbl, set = c(a = 'b'))",
    "stopifnot(!file.exists(a[[2]]))"
  ), args = c(warehouse, armed), env = local_shim("lost_link.c", paste0("LINK_LOST=", armed)))
  expect_equal(said, "")
  tbl <- icebergr_table(icebergr_catalog("directory", warehouse = warehouse), "db.t")
  expect_ids(tbl, 1:3)
  expect_equal(icebergr_schema(tbl)$name, c("id", "x"))
  expect_equal(nrow(icebergr_metadata_log(tbl)), 4L)
})

test_that("a disk that fills up during a commit leaves the table as it was", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3))
  files <- list.files(warehouse, recursive = TRUE)
  # In the table's metadata, or in the list of the manifests, or in a manifest.
  for (full in c("v3.", "snap-", "-m0.avro")) {
    said <- in_processes(1, c(
      "tbl <- icebergr_table(icebergr_catalog('directory', warehouse = a[[1]]), 'db.t')",
      "icebergr_append(tbl, data.frame(id = 4:6))"
    ), args = warehouse, env = local_shim("full_disk.c", paste0("DISK_FULL=", full)))
    expect_match(said, "ERROR: .*No space left on device")
    expect_ids(icebergr_reload(tbl), 1:3)
    expect_equal(list.files(warehouse, recursive = TRUE), files, info = full)
  }
  # And without a full disk, hard links are not needed.
  said <- in_processes(1, c(
    "tbl <- icebergr_table(icebergr_catalog('directory', warehouse = a[[1]]), 'db.t')",
    "tbl <- icebergr_append(tbl, data.frame(id = 4:6))"
  ), args = warehouse, env = local_shim("full_disk.c"))
  expect_equal(said, "")
  expect_ids(icebergr_reload(tbl), 1:6)
})

test_that("a disk that fills up while rows are written again leaves the table as it was", {
  warehouse <- withr::local_tempdir()
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:3, v = "a"))
  files <- list.files(warehouse, recursive = TRUE)
  changes <- c(
    "icebergr_delete(tbl, id == 1)", "icebergr_upsert(tbl, data.frame(id = 1:2, v = 'b'), by = 'id')",
    "icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE)"
  )
  for (change in changes) {
    said <- in_processes(1, c(
      "tbl <- icebergr_table(icebergr_catalog('directory', warehouse = a[[1]]), 'db.t')", change
    ), args = warehouse, env = local_shim("full_disk.c", "DISK_FULL=.parquet"))
    expect_match(said, "ERROR: .*No space left on device")
    expect_equal(list.files(warehouse, recursive = TRUE), files)
  }
  expect_ids(icebergr_reload(tbl), 1:3)
})

test_that("a change dated before the last one is refused, and the clock is named", {
  # The last one has a snapshot or has none, and each has a date of its own in the metadata.
  # 0.3.0 looked at the snapshot's only, and left a table that did not open.
  for (first in c("icebergr_append(tbl, data.frame(id = 4L))", "icebergr_update_properties(tbl, set = c(x = 'y'))")) {
    warehouse <- withr::local_tempdir()
    catalog <- icebergr_catalog("directory", warehouse = warehouse)
    icebergr_create_namespace(catalog, "db")
    icebergr_write(catalog, "db.t", data.frame(id = 1:3))
    said <- in_processes(1, c(
      "tbl <- icebergr_table(icebergr_catalog('directory', warehouse = a[[1]]), 'db.t')",
      paste0("invisible(", first, ")")
    ), args = warehouse, env = local_shim("wrong_clock.c", "CLOCK_SHIFT=7200"))
    expect_equal(said, "")

    tbl <- icebergr_table(catalog, "db.t")
    ids <- sort(icebergr_collect(tbl)$id)
    files <- list.files(warehouse, recursive = TRUE)
    changes <- list(
      function() icebergr_append(tbl, data.frame(id = 5L)),
      function() icebergr_delete(tbl, id == 1L),
      function() icebergr_compact(tbl, files = icebergr_files(tbl)$file_path, dry_run = FALSE),
      function() icebergr_update_properties(tbl, set = c(a = "b")),
      function() icebergr_update_schema(tbl, add = data.frame(x = 1)),
      function() icebergr_update_sort_order(tbl, "id"),
      function() icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1e5, retain_last = 1)
    )
    # A table with one snapshot has none to expire.
    if (nrow(icebergr_snapshots(tbl)) == 1L) changes <- changes[-length(changes)]
    for (change in changes) {
      expect_error(change(), "12[01] minutes ahead of this computer's clock", info = first)
      expect_ids(icebergr_reload(tbl), ids)
    }
    expect_equal(list.files(warehouse, recursive = TRUE), files)
  }
})

test_that("a table of which only a part may be seen still takes rows, and still shows none", {
  on <- faulty_catalog()
  restrict <- function(json) ask(on$uri, "restrict/", utils::URLencode(json, reserved = TRUE))
  restrict('{"required-row-filter":{"type":"eq","term":"id","value":1}}')
  tbl <- on$now()
  expect_error(icebergr_collect(tbl), class = "icebergr_restricted")
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  expect_error(icebergr_collect(tbl), class = "icebergr_restricted")
  tbl <- icebergr_update_properties(tbl, set = c(owner = "me"))
  expect_error(icebergr_count(tbl), class = "icebergr_restricted")
  restrict("{}")
  expect_ids(icebergr_reload(tbl), 1:4)
})
