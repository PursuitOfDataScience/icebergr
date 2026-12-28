# Against Apache's own REST reference server, which is Java.
#
# The mock server in the other REST tests answers what we expect of a server. This
# one answers what a server does: 0.3.0 passed against the mock while no partitioned
# table could be created on a real one. Runs where ICEBERGR_TEST_REST_URI names a
# server whose warehouse is on this machine, as the `engines` job in CI does.

# A catalog on that server, and a namespace on it that is gone after the test.
rest_server <- function(env = parent.frame()) {
  uri <- Sys.getenv("ICEBERGR_TEST_REST_URI")
  skip_if(!nzchar(uri), "ICEBERGR_TEST_REST_URI names no server")
  withr::local_envvar(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = NA, .local_envir = env)
  catalog <- icebergr_catalog("rest", uri = uri)
  namespace <- basename(tempfile("t"))
  icebergr_create_namespace(catalog, namespace)
  withr::defer(
    {
      for (table in icebergr_list_tables(catalog, namespace)) {
        icebergr_drop_table(catalog, paste0(namespace, ".", table))
      }
      icebergr_drop_namespace(catalog, namespace)
    },
    envir = env
  )
  list(catalog = catalog, namespace = namespace, table = function(name) paste0(namespace, ".", name))
}

test_that("tables with every kind of partition are created, written, filtered and dropped", {
  on <- rest_server()
  data <- data.frame(
    id = 1:4, g = c("a", "b", NA, "a"),
    at = as.POSIXct("2026-01-02 03:04:05", tz = "UTC") + c(0, 86400, NA, -3e9)
  )
  for (by in list("g", "bucket(4, id)", "day(at)", c("truncate(1, g)", "year(at)"), c(odd = "month(at)"))) {
    name <- on$table(paste0("p", length(icebergr_list_tables(on$catalog, on$namespace))))
    icebergr_write(on$catalog, name, data, partition_by = by)
    tbl <- icebergr_append(icebergr_table(on$catalog, name), data)
    expect_equal(icebergr_partitions(tbl)$source_name, sub(".*?([a-z]+)[)]?$", "\\1", unname(by)))
    expect_equal(sort(icebergr_collect(tbl)$id), rep(1:4, each = 2L))
    expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = g == "a"))$id), c(1L, 1L, 4L, 4L))
    expect_equal(icebergr_count(icebergr_scan(tbl, filter = at < as.POSIXct("1970-01-01", tz = "UTC"))), 2)
  }
  expect_length(icebergr_list_tables(on$catalog, on$namespace), 5L)
})

test_that("a table's schema, properties and sort order change, and its history reads back", {
  on <- rest_server()
  tbl <- icebergr_write(on$catalog, on$table("t"), data.frame(id = 1:3, x = c(0.5, NA, 2)))
  first <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_update_schema(tbl, add = data.frame(new = character()))
  tbl <- icebergr_append(tbl, data.frame(id = 4L, x = 1, new = "n"))
  tbl <- icebergr_update_properties(tbl, set = c("write.parquet.compression-codec" = "snappy"))
  tbl <- icebergr_update_sort_order(tbl, "desc(id)")
  tbl <- icebergr_append(tbl, data.frame(id = 5:6, x = 1, new = "m"))

  again <- icebergr_table(on$catalog, on$table("t"))
  expect_equal(icebergr_schema(again)$name, c("id", "x", "new"))
  properties <- icebergr_properties(again)
  expect_equal(properties$value[properties$name == "write.parquet.compression-codec"], "snappy")
  expect_equal(icebergr_sort_order(again)$direction, "desc")
  got <- icebergr_collect(again)
  expect_equal(got$new[order(got$id)], c(NA, NA, NA, "n", "m", "m"))
  expect_equal(names(icebergr_collect(icebergr_scan(again, snapshot_id = first))), c("id", "x"))
  after <- icebergr_expire_snapshots(again, older_than = Sys.time(), retain_last = 1)
  expect_equal(nrow(icebergr_snapshots(after)), 1L)
  expect_equal(icebergr_count(after), 6)
})

test_that("a table can go back to a schema and a sort order that it had before", {
  on <- rest_server()
  tbl <- icebergr_write(on$catalog, on$table("t"), data.frame(id = 1:3, g = "a"), sort_by = "id")
  tbl <- icebergr_update_schema(tbl, add = data.frame(x = 1))
  tbl <- icebergr_update_schema(tbl, drop = "x")
  expect_equal(icebergr_schema(tbl)$name, c("id", "g"))
  for (by in list("g", "id", "id", NULL, "g", NULL)) {
    tbl <- icebergr_update_sort_order(tbl, by)
    expect_equal(icebergr_sort_order(icebergr_table(on$catalog, on$table("t")))$source_name, as.character(by))
  }
  expect_equal(icebergr_count(icebergr_append(tbl, data.frame(id = 4L, g = "b"))), 4)
})

test_that("columns and partitions change in every way, and back again", {
  on <- rest_server()
  for (version in 1:3) {
    name <- on$table(paste0("v", version))
    tbl <- icebergr_write(on$catalog, name, tibble::tibble(id = 1:3, g = c("a", "b", NA), s = tibble::tibble(a = 1:3)),
      types = c(id = "int"), partition_by = "g", format_version = version
    )
    for (i in 1:2) {
      tbl <- icebergr_update_schema(tbl, rename = c(key = "id", s.b = "s.a"), move = c(g = "first"))
      expect_equal(icebergr_schema(tbl)$name, c("g", "key", "s"))
      tbl <- icebergr_update_schema(tbl, rename = c(id = "key", s.a = "s.b"), move = c(g = "after:id"))
      tbl <- icebergr_update_partitions(tbl, drop = "g", add = "bucket(4, id)")
      tbl <- icebergr_append(tbl, tibble::tibble(id = 10L * i, g = "a", s = tibble::tibble(a = 0L)))
      tbl <- icebergr_update_partitions(tbl, drop = "bucket(4, id)", add = "g")
    }
    tbl <- icebergr_update_schema(tbl, types = c(id = "long"), optional = "id", doc = c(id = "the key"))
    tbl <- icebergr_append(tbl, tibble::tibble(id = 2^40, g = "a", s = tibble::tibble(a = 0L), more = "x"), evolve = TRUE)
    again <- icebergr_table(on$catalog, name)
    expect_equal(icebergr_schema(again)$name, c("id", "g", "s", "more"))
    expect_equal(subset(icebergr_partitions(again), transform != "void")$name, "g")
    ids <- function(...) sort(as.numeric(icebergr_collect(icebergr_scan(again, ...))$id))
    expect_equal(ids(), c(1:3, 10, 20, 2^40))
    expect_equal(ids(filter = g == "a"), c(1, 10, 20, 2^40))
    expect_equal(ids(filter = id >= 10), c(10, 20, 2^40))
  }
})

test_that("tags, branches and a rollback are the server's as well", {
  on <- rest_server()
  name <- on$table("t")
  tbl <- icebergr_write(on$catalog, name, data.frame(id = 1:2))
  first <- icebergr_snapshots(tbl)$snapshot_id
  tbl <- icebergr_create_tag(tbl, "v1", keep_for = as.difftime(10, units = "days"))
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  tbl <- icebergr_create_branch(tbl, "audit", keep_snapshots = 2, keep_snapshots_for = as.difftime(1, units = "days"))
  expect_error(icebergr_create_tag(tbl, "v1"), class = "icebergr_already_exists")
  refs <- icebergr_refs(icebergr_table(on$catalog, name))
  expect_equal(refs$name, c("audit", "main", "v1"))
  expect_equal(refs$min_snapshots_to_keep, c(2, NA, NA))
  expect_equal(refs$max_ref_age_ms, c(NA, NA, 8.64e8))
  tbl <- icebergr_create_tag(tbl, "v1", replace = TRUE)
  expect_equal(icebergr_count(icebergr_scan(tbl, ref = "v1")), 3)
  stale <- tbl
  tbl <- icebergr_rollback(icebergr_drop_ref(tbl, "audit"), first)
  expect_error(icebergr_rollback(stale, first), class = "icebergr_concurrent_commit")
  tbl <- icebergr_append(tbl, data.frame(id = 4L))
  again <- icebergr_table(on$catalog, name)
  expect_equal(sort(icebergr_collect(again)$id), c(1L, 2L, 4L))
  expect_equal(icebergr_refs(again)$name, c("main", "v1"))
})

test_that("a table that icebergr_write() makes is gone again when its rows cannot be added", {
  on <- rest_server()
  expect_error(icebergr_write(on$catalog, on$table("t"), data.frame(id = 3e9), types = c(id = "int")), "cannot hold")
  expect_false(icebergr_table_exists(on$catalog, on$table("t")))
  expect_equal(icebergr_count(icebergr_write(on$catalog, on$table("t"), data.frame(id = 1L))), 1)
})

test_that("a file is added together with the names of its columns, and keeps them", {
  on <- rest_server()
  tbl <- icebergr_create_table(on$catalog, on$table("t"), data.frame(id = 1L, name = "", x = 1))
  tbl <- suppressMessages(icebergr_add_files(tbl, foreign_file("groups")))
  expect_equal(nrow(icebergr_snapshots(tbl)), 1L)
  before <- icebergr_collect(tbl)
  icebergr_update_schema(tbl, rename = c(label = "name"))
  again <- icebergr_table(on$catalog, on$table("t"))
  expect_equal(icebergr_collect(again), stats::setNames(before, c("id", "label", "x")))
  expect_error(icebergr_add_files(again, icebergr_files(again)$file_path), class = "icebergr_already_exists")
})

test_that("files that a table no longer needs are deleted", {
  on <- rest_server()
  data <- data.frame(id = 1:6, g = rep(c("a", "b/c", NA), 2))
  tbl <- icebergr_write(on$catalog, on$table("t"), data, partition_by = "g")
  tbl <- icebergr_append(tbl, data)
  tbl <- icebergr_create_tag(tbl, "all")
  tbl <- suppressMessages(icebergr_delete(tbl, g == "a"))
  tbl <- suppressMessages(icebergr_delete(tbl, g == "b/c"))
  expect_message(tbl <- expire_all(tbl), "^Expired 2 snapshots and deleted", class = "icebergr_files_deleted")
  expect_equal(files_in(tbl), needed_by(tbl))
  expect_equal(icebergr_count(icebergr_scan(tbl, ref = "all")), 12)

  tbl <- icebergr_drop_ref(tbl, "all")
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1)
  left <- setdiff(files_in(tbl), needed_by(tbl))
  suppressMessages(gone <- sweep_all(tbl))
  expect_setequal(basename(gone$file_path), basename(left))
  expect_true(any(grepl("^data/", left)))
  expect_equal(files_in(tbl), needed_by(tbl))
  expect_equal(icebergr_collect(icebergr_table(on$catalog, on$table("t")))$id, c(3L, 6L, 3L, 6L))
  expect_equal(nrow(icebergr_check(tbl)), 0L)
})

test_that("small files are put together, and what they were needed for goes with them", {
  on <- rest_server()
  data <- data.frame(id = 1:6, g = rep(c("a", "b/c", NA), 2))
  tbl <- icebergr_write(on$catalog, on$table("t"), data[1:3, ], partition_by = "g")
  tbl <- icebergr_append(tbl, data[4:6, ])
  for (i in 1:4) tbl <- icebergr_append(tbl, data.frame(id = 10L * i, g = "a"))
  old <- icebergr_files(tbl)
  expect_message(
    done <- icebergr_compact(tbl, dry_run = FALSE),
    "^Wrote 6 files .* again, as 1 ",
    class = "icebergr_compacted"
  )
  again <- icebergr_table(on$catalog, on$table("t"))
  expect_equal(icebergr_snapshots(again)$operation[[7]], "replace")
  expect_length(setdiff(icebergr_files(again)$file_path, old$file_path), 1L)
  expect_equal(sort(icebergr_collect(again)$id), c(data$id, 10L * 1:4))
  expect_equal(icebergr_count(icebergr_scan(again, snapshot_id = icebergr_snapshots(again)$snapshot_id[[6]])), 10)
  # The handle from before is behind now.
  expect_error(icebergr_compact(tbl, files = old$file_path, dry_run = FALSE), class = "icebergr_concurrent_commit")
  suppressMessages(tbl <- expire_all(done))
  expect_equal(files_in(tbl), needed_by(tbl))
  expect_equal(nrow(icebergr_check(tbl)), 0L)
})

test_that("a table has the format version that was asked for", {
  on <- rest_server()
  for (version in 1:3) {
    name <- on$table(paste0("v", version))
    icebergr_create_table(on$catalog, name, data.frame(id = 1L), format_version = version)
    tbl <- icebergr_table(on$catalog, name)
    expect_equal(summary(tbl)$format_version, version)
    expect_false("format-version" %in% icebergr_properties(tbl)$name)
    expect_equal(icebergr_count(icebergr_append(tbl, data.frame(id = 1L))), 1)
  }
  tbl <- icebergr_table(on$catalog, on$table("v1"))
  for (version in 2:3) {
    tbl <- icebergr_upgrade_format(tbl, version)
    expect_equal(summary(tbl)$format_version, version)
    tbl <- icebergr_append(tbl, data.frame(id = version))
    expect_equal(icebergr_count(tbl), version)
  }
})

test_that("namespaces inside namespaces hold tables", {
  on <- rest_server()
  inner <- on$table("inner")
  icebergr_create_namespace(on$catalog, inner)
  withr::defer(icebergr_drop_namespace(on$catalog, inner))
  expect_true(inner %in% icebergr_list_namespaces(on$catalog, on$namespace))
  name <- paste0(inner, ".t")
  tbl <- icebergr_write(on$catalog, name, data.frame(id = 1:3), partition_by = "bucket(2, id)")
  expect_equal(icebergr_list_tables(on$catalog, inner), "t")
  expect_true(icebergr_table_exists(on$catalog, name))
  expect_equal(icebergr_count(icebergr_append(tbl, data.frame(id = 4L))), 4)
  icebergr_rename_table(on$catalog, name, paste0(inner, ".u"))
  expect_equal(icebergr_count(icebergr_table(on$catalog, paste0(inner, ".u"))), 4)
  icebergr_drop_table(on$catalog, paste0(inner, ".u"))
  expect_length(icebergr_list_tables(on$catalog, inner), 0L)
})

test_that("a handle to a table that was dropped and created again writes nothing", {
  on <- rest_server()
  name <- on$table("t")
  old <- icebergr_create_branch(icebergr_write(on$catalog, name, data.frame(a = 1L, b = 11L)), "old")
  old <- icebergr_append(old, data.frame(a = 4L, b = 14L))
  icebergr_drop_table(on$catalog, name)
  new <- icebergr_write(on$catalog, name, data.frame(b = 12L, a = 2L))
  changes <- table_changes(data.frame(a = 3L, b = 13L))
  for (change in changes[names(changes) != "upgrade"]) {
    expect_error(change(old), "dropped and created again", class = "icebergr_concurrent_commit")
  }
  expect_equal(icebergr_reload(new)$metadata_location, new$metadata_location)
  expect_equal(as.data.frame(icebergr_collect(new)), data.frame(b = 12L, a = 2L))
})

test_that("every kind of change lands when several processes make them at once", {
  on <- rest_server()
  icebergr_write(on$catalog, on$table("t"), data.frame(id = 0L))
  expect_all_changes_land(on$catalog, on$table("t"),
    "catalog <- icebergr_catalog('rest', uri = a[[1]])",
    args = Sys.getenv("ICEBERGR_TEST_REST_URI")
  )
})

test_that("appends from several processes at once all arrive", {
  on <- rest_server()
  name <- on$table("t")
  icebergr_write(on$catalog, name, data.frame(id = 0L))
  said <- in_processes(4, c(
    "tbl <- icebergr_table(icebergr_catalog('rest', uri = a[[1]]), a[[2]])",
    "for (j in 1:5) tbl <- icebergr_append(tbl, data.frame(id = 10L * w + j))"
  ), args = c(Sys.getenv("ICEBERGR_TEST_REST_URI"), name))
  expect_equal(said, rep("", 4))
  tbl <- icebergr_table(on$catalog, name)
  expect_equal(sort(icebergr_collect(tbl)$id), c(0L, sort(outer(1:5, 10L * 1:4, `+`))))
  expect_equal(nrow(icebergr_snapshots(tbl)), 21L)
})

test_that("the properties of a namespace are set, changed and removed", {
  on <- rest_server()
  of <- function(...) {
    props <- icebergr_namespace_properties(on$catalog, on$namespace)
    stats::setNames(props$value, props$name)[c(...)]
  }
  icebergr_update_namespace(on$catalog, on$namespace, set = c(owner = "me", "a.b/c \u00e9" = "x=1&y"))
  expect_equal(of("owner", "a.b/c \u00e9"), c(owner = "me", "a.b/c \u00e9" = "x=1&y"))
  before <- icebergr_namespace_properties(on$catalog, on$namespace)
  icebergr_update_namespace(on$catalog, on$namespace, set = c(tier = "gold", owner = "you"), unset = "a.b/c \u00e9")
  expect_equal(of("owner", "tier"), c(owner = "you", tier = "gold"))
  # What was not named stays.
  after <- icebergr_namespace_properties(on$catalog, on$namespace)
  expect_setequal(after$name, c(setdiff(before$name, "a.b/c \u00e9"), "tier"))
  icebergr_update_namespace(on$catalog, on$namespace, set = c(tier = "gold"), unset = "never there")
  expect_equal(icebergr_namespace_properties(on$catalog, on$namespace), after)
  expect_error(
    icebergr_update_namespace(on$catalog, "absent", set = c(a = "b")),
    "absent",
    class = "icebergr_not_found"
  )
})

test_that("a table and a data frame that the same is done to stay the same", {
  skip_if_not_installed("bit64")
  on <- rest_server()
  # See helper-model.R.
  for (seed in as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_FIRST", "1")) + 0:1) {
    play_with_a_table(on$catalog, on$table(paste0("played", seed)), seed, steps = 20)
  }
})

test_that("nested namespaces hold tables, and names may have dots", {
  on <- rest_server()
  deep <- c(on$namespace, "b", "c")
  icebergr_create_namespace(on$catalog, deep, properties = c(owner = "me"))
  expect_equal(icebergr_list_namespaces(on$catalog, on$namespace), name_label(deep[1:2]))
  expect_equal(icebergr_list_namespaces(on$catalog, deep[1:2]), name_label(deep))
  icebergr_update_namespace(on$catalog, name_label(deep), set = c(team = "data"), unset = "owner")
  props <- icebergr_namespace_properties(on$catalog, deep)
  expect_equal(props$value[props$name == "team"], "data")
  expect_false("owner" %in% props$name)

  name <- c(deep, "daily.v2")
  tbl <- icebergr_write(on$catalog, name, data.frame(id = 1:3), partition_by = "bucket(2, id)")
  expect_equal(icebergr_list_tables(on$catalog, deep), "daily.v2")
  expect_equal(sort(icebergr_collect(icebergr_table(on$catalog, name))$id), 1:3)
  expect_false(icebergr_table_exists(on$catalog, name_label(name)))
  icebergr_rename_table(on$catalog, name, c(deep[1:2], "v2"))
  expect_equal(icebergr_list_tables(on$catalog, deep), character())
  expect_equal(icebergr_count(icebergr_table(on$catalog, name_label(c(deep[1:2], "v2")))), 3)
  expect_error(icebergr_drop_namespace(on$catalog, deep[1:2]), "Tables: v2", fixed = TRUE)
  icebergr_drop_table(on$catalog, c(deep[1:2], "v2"), purge = TRUE)

  dotted <- c(on$namespace, "x.y")
  icebergr_create_namespace(on$catalog, dotted)
  icebergr_write(on$catalog, c(dotted, "t"), data.frame(id = 1L))
  expect_equal(icebergr_list_tables(on$catalog, dotted), "t")
  icebergr_drop_table(on$catalog, c(dotted, "t"))
  for (gone in list(dotted, deep, deep[1:2])) icebergr_drop_namespace(on$catalog, gone)
  expect_equal(icebergr_list_namespaces(on$catalog, on$namespace), character())
})
