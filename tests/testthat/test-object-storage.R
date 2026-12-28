# Tables in S3, through AWS Glue, on a local server that answers as AWS does. Runs
# where ICEBERGR_TEST_S3_ENDPOINT names one with a bucket called "icebergr", such as
# moto's, and in a build with the `glue` feature. The `engines` job in CI has both. The
# tests with a server or a connection that misbehaves need ICEBERGR_TEST_FAULTS as well.

# A Glue catalog on that server, and a database in it that is gone after the test.
glue_server <- function(env = parent.frame()) {
  endpoint <- Sys.getenv("ICEBERGR_TEST_S3_ENDPOINT")
  skip_if(!nzchar(endpoint), "ICEBERGR_TEST_S3_ENDPOINT names no server")
  skip_if(!"glue" %in% icebergr_spec_support()$cargo_features, "this build has no Glue")
  withr::local_envvar(
    ICEBERGR_S3_ENDPOINT = endpoint,
    AWS_ACCESS_KEY_ID = "test", AWS_SECRET_ACCESS_KEY = "test", AWS_REGION = "us-east-1",
    .local_envir = env
  )
  database <- basename(tempfile("t"))
  # A new handle each time, as another session would have.
  open <- function(uri = endpoint, ...) {
    icebergr_catalog("glue",
      uri = uri, warehouse = paste0("s3://icebergr/", database), `s3.path-style-access` = "true", ...
    )
  }
  icebergr_create_namespace(open(), database)
  withr::defer(
    {
      for (table in icebergr_list_tables(open(), database)) {
        icebergr_drop_table(open(), paste0(database, ".", table))
      }
      icebergr_drop_namespace(open(), database)
    },
    envir = env
  )
  keys <- function() {
    listing <- paste(ask(endpoint, "icebergr?list-type=2&prefix=", database), collapse = "")
    sub("</Key>.*$", "", strsplit(listing, "<Key>")[[1L]][-1L])
  }
  list(
    open = open, database = database, table = paste0(database, ".t"),
    port = sub("^.*:", "", endpoint),
    data_files = function() grep("[.]parquet$", keys(), value = TRUE),
    # All files of the table, as `needed_by()` has them.
    files = function() below_table(keys()),
    # What the failed commit of another program leaves.
    fail_elsewhere = function() {
      command <- c(fault("failed_commit.py"), endpoint, "icebergr", database)
      python <- Sys.getenv("ICEBERGR_TEST_PYTHON", "python3")
      below_table(system2(python, shQuote(c("-I", command)), stdout = TRUE))
    }
  )
}

below_table <- function(paths) sort(sub("^.*?/t/", "", paths, perl = TRUE))

test_that("a table in S3 is written, filtered, maintained and removed", {
  on <- glue_server()
  data <- data.frame(id = 1:1000, g = rep(c("a", "b", NA, "a"), 250), x = seq_len(1000) / 8)
  icebergr_write(on$open(), on$table, data, partition_by = "g")
  tbl <- icebergr_append(icebergr_table(on$open(), on$table), data)
  expect_match(icebergr_files(tbl)$file_path, "^s3://icebergr/")
  expect_equal(icebergr_count(tbl), 2000)
  got <- icebergr_collect(icebergr_scan(tbl, filter = g == "b" & x > 100, select = "id"))
  expect_equal(sort(unique(got$id)), data$id[data$g %in% "b" & data$x > 100])

  # Half of the rows go, some of the others change, and each partition gets one more.
  data <- data[data$id > 500, ]
  tbl <- suppressMessages(icebergr_overwrite(tbl, data, where = TRUE))
  tbl <- suppressMessages(icebergr_delete(tbl, g == "a" & x > 100))
  more <- data.frame(id = c(502L, 0L), g = "b", x = -1)
  tbl <- suppressMessages(icebergr_upsert(tbl, more, by = "id"))
  want <- rbind(data[!(data$g %in% "a" & data$x > 100 | data$id == 502), ], more)
  got <- icebergr_collect(icebergr_table(on$open(), on$table))
  expect_equal(as.data.frame(got[order(got$id), ]), want[order(want$id), ], ignore_attr = "row.names")

  # Every file again, and in order.
  tbl <- icebergr_update_sort_order(tbl, "desc(x)")
  files <- icebergr_files(tbl)$file_path
  suppressMessages(tbl <- icebergr_compact(tbl, files = files, dry_run = FALSE))
  expect_false(any(icebergr_files(tbl)$file_path %in% files))
  expect_equal(icebergr_files(tbl)$sort_order_id, rep(1L, 3L))
  again <- icebergr_collect(icebergr_table(on$open(), on$table))
  expect_equal(again[order(again$id), ], got[order(got$id), ])
  one <- icebergr_collect(icebergr_scan(tbl, filter = g == "b", select = "x"))$x
  expect_equal(one, sort(one, decreasing = TRUE))

  tbl <- icebergr_update_properties(tbl, set = c(owner = "me"))
  suppressMessages(tbl <- expire_all(tbl))
  expect_equal(nrow(icebergr_snapshots(icebergr_table(on$open(), on$table))), 1L)
  expect_equal(on$files(), needed_by(tbl))
  expect_equal(nrow(icebergr_check(tbl)), 0L)
  icebergr_drop_table(on$open(), on$table, purge = TRUE)
  expect_false(icebergr_table_exists(on$open(), on$table))
  expect_error(icebergr_collect(tbl))
  expect_equal(icebergr_check(tbl)$problem, "missing")
})

test_that("a table in S3 is registered if all of it is in the warehouse", {
  on <- glue_server()
  tbl <- icebergr_write(on$open(), on$table, data.frame(id = 1:3))
  name <- paste0(on$database, ".again")
  again <- icebergr_register_table(on$open(), name, tbl$metadata_location, confine = "strict")
  expect_equal(sort(icebergr_collect(again)$id), 1:3)
  # Another one's name begins with the same letters.
  other <- icebergr_catalog(
    "glue",
    uri = Sys.getenv("ICEBERGR_TEST_S3_ENDPOINT"), `s3.path-style-access` = "true",
    warehouse = paste0("s3://icebergr/", substr(on$database, 1L, nchar(on$database) - 1L))
  )
  expect_error(
    icebergr_register_table(other, paste0(on$database, ".third"), tbl$metadata_location, confine = "strict"),
    paste0("its metadata file: \"", tbl$metadata_location, "\""),
    fixed = TRUE
  )
})

test_that("a Glue table can hold times with a zone, which is what POSIXct becomes", {
  on <- glue_server()
  data <- data.frame(id = 1:2, at = as.POSIXct(c("2026-01-02 03:04:05", NA), tz = "UTC"))
  icebergr_write(on$open(), on$table, data, partition_by = "day(at)")
  tbl <- icebergr_append(icebergr_table(on$open(), on$table), data)
  icebergr_update_schema(tbl, add = data.frame(seen = as.POSIXct(character(), tz = "UTC")))
  got <- icebergr_collect(icebergr_table(on$open(), on$table))
  expect_named(got, c("id", "at", "seen"))
  expect_equal(got$at[order(got$id)], rep(data$at, each = 2L))
})

test_that("a Glue table changes its columns and partitions, and goes back to an earlier state", {
  on <- glue_server()
  tbl <- icebergr_write(on$open(), on$table, data.frame(id = 1:3, g = c("a", "b", NA)), partition_by = "g")
  first <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_create_tag(tbl, "first")
  tbl <- icebergr_update_schema(tbl, rename = c(group = "g"), types = c(id = "long"), move = c(group = "first"))
  tbl <- icebergr_update_partitions(tbl, add = "bucket(4, id)", drop = "group")
  tbl <- icebergr_append(tbl, data.frame(group = "b", id = 2^40, more = "x"), evolve = TRUE)
  again <- icebergr_table(on$open(), on$table)
  expect_equal(icebergr_schema(again)$name, c("group", "id", "more"))
  expect_equal(icebergr_partitions(again)$name, "id_bucket_4")
  got <- icebergr_collect(icebergr_scan(again, filter = group == "b"))
  expect_equal(sort(as.numeric(got$id)), c(2, 2^40))
  expect_equal(icebergr_count(icebergr_scan(again, ref = "first")), 3)
  icebergr_rollback(again, first)
  expect_equal(icebergr_count(icebergr_table(on$open(), on$table)), 3)
  # Its rows were refused, so it is not there.
  expect_error(icebergr_write(on$open(), paste0(on$database, ".u"), data.frame(day = as.Date(Inf))), "infinite")
  expect_false(icebergr_table_exists(on$open(), paste0(on$database, ".u")))
})

test_that("files in S3 become part of a table there, and one on this computer does not", {
  on <- glue_server()
  data <- data.frame(id = 1:100, g = rep(c("a", "b"), 50))
  # They are what is left of a table that was dropped.
  other <- paste0(on$database, ".u")
  files <- icebergr_files(icebergr_write(on$open(), other, data, partition_by = "g"))$file_path
  icebergr_drop_table(on$open(), other)

  tbl <- icebergr_create_table(on$open(), on$table, data, partition_by = "g")
  tbl <- suppressMessages(icebergr_add_files(tbl, files))
  expect_setequal(icebergr_files(tbl)$file_path, files)
  got <- icebergr_collect(icebergr_scan(icebergr_table(on$open(), on$table), filter = g == "a"))
  expect_equal(sort(got$id), data$id[data$g == "a"])
  expect_equal(nrow(icebergr_check(tbl)), 0L)

  expect_error(icebergr_add_files(tbl, sub("^s3:", "s3a:", files[1])), class = "icebergr_already_exists")
  expect_error(icebergr_add_files(tbl, sub("[.]parquet$", "x.parquet", files[1])), class = "icebergr_not_found")
  expect_error(icebergr_add_files(tbl, foreign_file("ids")), "is on this computer, and the table is in s3://icebergr/")
  expect_equal(nrow(icebergr_snapshots(icebergr_table(on$open(), on$table))), 1L)
  icebergr_drop_table(on$open(), on$table, purge = TRUE)
  expect_equal(on$data_files(), character())
})

test_that("what a Glue table no longer needs is found in S3 and deleted", {
  on <- glue_server()
  data <- data.frame(id = 1:4, g = c("a b", "c/d=\u00e9", "%2F", NA))
  tbl <- icebergr_write(on$open(), on$table, data, partition_by = "g")
  tbl <- suppressMessages(icebergr_delete(tbl, g == "a b"))
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time(), retain_last = 1)
  left <- setdiff(on$files(), needed_by(tbl))
  expect_match(left, "^(data/g=a|metadata/)")
  suppressMessages(found <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 60))
  expect_equal(below_table(found$file_path), left)
  suppressMessages(gone <- sweep_all(tbl))
  expect_true(all(gone$deleted))
  expect_equal(on$files(), needed_by(tbl))

  # A commit that the catalog refuses leaves nothing behind.
  proxy <- local_fault_server("glue_proxy.py", on$port)
  ask(proxy, "fault/busy")
  there <- icebergr_table(on$open(proxy), on$table)
  expect_error(icebergr_append(there, data), class = "icebergr_concurrent_commit")
  expect_equal(on$files(), needed_by(tbl))

  # The metadata of a next version can be what the table is about to become.
  left <- on$fail_elsewhere()
  expect_equal(setdiff(on$files(), needed_by(tbl)), left)
  suppressMessages(gone <- sweep_all(tbl))
  expect_equal(nrow(gone), 0)
  tbl <- icebergr_append(tbl, data)
  suppressMessages(gone <- sweep_all(tbl))
  expect_equal(below_table(gone$file_path), left)
  expect_equal(on$files(), needed_by(tbl))
  expect_equal(sort(icebergr_collect(icebergr_table(on$open(), on$table))$id), c(1:4, 2:4)[order(c(1:4, 2:4))])
})

test_that("a Glue table and a data frame that the same is done to stay the same", {
  skip_if_not_installed("bit64")
  on <- glue_server()
  # See helper-model.R.
  seed <- as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_FIRST", "1"))
  play_with_a_table(on$open(), on$table, seed, steps = 20)
})

test_that("a change to a Glue table whose answer was lost is not taken for a failure", {
  on <- glue_server()
  proxy <- local_fault_server("glue_proxy.py", on$port)
  mode <- function(mode) ask(proxy, "fault/", mode)
  icebergr_write(on$open(), on$table, data.frame(id = 1:3))
  tbl <- icebergr_table(on$open(proxy), on$table)
  rows <- 3L
  for (fault in c("500", "drop")) {
    mode(fault)
    tbl <- icebergr_append(tbl, data.frame(id = rows + 1:3))
    rows <- rows + 3L
    expect_equal(sort(icebergr_collect(icebergr_table(on$open(), on$table))$id), seq_len(rows))
    mode(fault)
    tbl <- icebergr_update_properties(tbl, set = c(fault = fault))
    now <- icebergr_properties(icebergr_table(on$open(), on$table))
    expect_equal(now$value[now$name == "fault"], fault)
  }

  files <- on$data_files()
  mode("busy")
  expect_error(icebergr_append(tbl, data.frame(id = 0L)), class = "icebergr_concurrent_commit")
  expect_setequal(on$data_files(), files)
  mode("lost")
  err <- expect_error(icebergr_append(tbl, data.frame(id = 0L)), class = "icebergr_commit_unknown")
  expect_equal(basename(err$files), basename(setdiff(on$data_files(), files)))
  expect_equal(icebergr_count(icebergr_table(on$open(), on$table)), rows)
})

test_that("a large append gets through a slow connection, or is given up without a trace", {
  on <- glue_server()
  # 24 MB at 2.5 MB per second: ten seconds in all, and half that for each request.
  rows <- 750000
  data <- as.data.frame(replicate(4, stats::rnorm(rows)))
  slow <- local_fault_server("slow_proxy.py", on$port, "2500000")
  withr::local_envvar(ICEBERGR_S3_ENDPOINT = slow)
  catalog <- on$open(`opendal.io-timeout-ms` = 5000)
  tbl <- icebergr_create_table(catalog, on$table, data)
  tbl <- icebergr_append(tbl, data)
  expect_equal(icebergr_count(tbl), rows)
  expect_length(files <- on$data_files(), 1L)

  withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = "3")
  expect_error(icebergr_append(tbl, data), class = "icebergr_timeout")
  expect_equal(on$data_files(), files)
  withr::local_envvar(ICEBERGR_TIMEOUT_SECONDS = NA)
  expect_equal(icebergr_count(icebergr_table(on$open(), on$table)), rows)
})

test_that("the keys that a catalog hands out are used, and renewed for as long as it takes", {
  endpoint <- Sys.getenv("ICEBERGR_TEST_S3_ENDPOINT")
  skip_if(!nzchar(endpoint), "ICEBERGR_TEST_S3_ENDPOINT names no server")
  skip_if(!"s3" %in% icebergr_spec_support()$cargo_features, "this build has no S3")
  # A request takes a while, and a key lasts two seconds.
  s3 <- local_fault_server("s3_proxy.py", sub("^.*:", "", endpoint), "0.2")
  uri <- local_fault_server("rest_catalog.py", paste0("s3://icebergr/", basename(tempfile("v"))))
  withr::local_envvar(stats::setNames(rep(NA, length(credential_vars)), names(credential_vars)))
  withr::local_envvar(
    ICEBERGR_S3_ENDPOINT = s3, ICEBERGR_S3_REGION = "us-east-1",
    # Nothing on this computer is to be of help.
    AWS_ACCESS_KEY_ID = NA, AWS_SECRET_ACCESS_KEY = NA, AWS_SESSION_TOKEN = NA, AWS_PROFILE = NA,
    AWS_EC2_METADATA_DISABLED = "true", AWS_CONFIG_FILE = "none", AWS_SHARED_CREDENTIALS_FILE = "none"
  )
  open <- function(...) icebergr_catalog("rest", uri = uri, `s3.path-style-access` = "true", ...)
  keys <- function() length(ask(s3, "keys"))
  # One file, for which it takes some twenty requests, one after the other.
  data <- withr::with_seed(1, data.frame(id = 1:60000, x = stats::runif(60000)))
  for (how in c("list", "config")) {
    ask(uri, "vend/2/", how)
    name <- paste0("db.", how)
    tbl <- icebergr_write(open(), name, data, properties = c("write.parquet.row-group-size-bytes" = "60000"))
    expect_match(icebergr_files(tbl)$file_path, "^s3://icebergr/")
    before <- keys()
    expect_equal(as.data.frame(icebergr_collect(tbl)), data)
    expect_gt(keys(), before + 1L)
    # Two handles are left alone until their keys have expired: one that has been read from,
    # and one that has not.
    unread <- icebergr_table(open(), name)
    Sys.sleep(2.1)
    expect_equal(icebergr_count(icebergr_scan(unread, filter = id < 3L)), 2)
    tbl <- icebergr_append(tbl, data.frame(id = 0L, x = 0))
    expect_equal(icebergr_count(icebergr_scan(tbl, filter = id < 3L)), 3)
  }

  # Nor does it matter if the rows of one file take longer to come than a key lasts. Here a
  # file is begun with the first 8,192 of them, and has been sent when the next ones come.
  local <- icebergr_write(local_directory_catalog(), "db.source", data)
  slowly <- function(id) {
    Sys.sleep(length(id) / 8192 * 2.5)
    rep(TRUE, length(id))
  }
  slow <- suppressMessages(icebergr_scan(local, filter = id <= 16384L & slowly(id), unsupported = "local"))
  before <- icebergr_count(tbl)
  tbl <- icebergr_update_properties(tbl, c("write.target-file-size-bytes" = "100000"))
  tbl <- icebergr_append(tbl, slow)
  expect_equal(icebergr_count(tbl), before + 16384)

  # A catalog that gives no more keys while a file is being sent is what the error names.
  tbl <- icebergr_update_properties(tbl, c("write.target-file-size-bytes" = "536870912"))
  stopping <- function(id) {
    if (max(id) > 8192L) ask(uri, "vend/0")
    slowly(id)
  }
  slow <- suppressMessages(icebergr_scan(local, filter = id <= 16384L & stopping(id), unsupported = "local"))
  err <- expect_error(icebergr_append(tbl, slow), class = "icebergr_error")
  expect_match(conditionMessage(err), "have expired, and it gave no new ones", fixed = TRUE)

  Sys.sleep(2.1)
  err <- expect_error(icebergr_collect(tbl), class = "icebergr_error")
  expect_match(conditionMessage(err), "have expired, and it gave no new ones", fixed = TRUE)
  # The second to ask is told the same, though nobody asked the catalog again for it.
  err <- expect_error(icebergr_collect(tbl), class = "icebergr_error")
  expect_match(conditionMessage(err), "have expired, and it gave no new ones", fixed = TRUE)

  # Who does not ask gets none.
  ask(uri, "vend/2/list")
  tbl <- icebergr_table(open("header.X-Iceberg-Access-Delegation" = ""), "db.config")
  expect_error(
    icebergr_collect(tbl), "gave no key for this storage, and there is none on this computer",
    fixed = TRUE, class = "icebergr_error"
  )

  # Nor does who has a key already, and only S3 knows that this one has ended.
  withr::with_envvar(
    c(
      ICEBERGR_S3_ACCESS_KEY_ID = "until-1700000000000", ICEBERGR_S3_SECRET_ACCESS_KEY = "secret",
      ICEBERGR_S3_SESSION_TOKEN = "token-1700000000000"
    ),
    expect_error(
      icebergr_collect(icebergr_table(open(), "db.config")), "A temporary key for the storage has expired",
      fixed = TRUE, class = "icebergr_error"
    )
  )

  # What AWS's tools would find on this computer goes to Amazon, or where the user says, and
  # not where the catalog says.
  ask(uri, "vend/0")
  ask(uri, "address/", utils::URLencode("https://storage.invalid", reserved = TRUE))
  withr::local_envvar(ICEBERGR_S3_ENDPOINT = NA, AWS_ACCESS_KEY_ID = "found", AWS_SECRET_ACCESS_KEY = "secret")
  expect_error(
    icebergr_collect(icebergr_table(open(), "db.config")),
    "https://storage.invalid (s3.endpoint) and gave no key for it",
    fixed = TRUE, class = "icebergr_error"
  )
})
