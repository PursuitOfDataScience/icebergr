# Tags, branches and going back to an earlier state.

# A table whose first state is ids 1 to 2, and its second one 1 to 3.
local_states <- function(env = parent.frame(), ...) {
  catalog <- local_directory_catalog(env = env)
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1:2), ...)
  tbl <- icebergr_append(tbl, data.frame(id = 3L))
  list(tbl = tbl, catalog = catalog, first = icebergr_snapshots(tbl)$snapshot_id[[1L]], second = icebergr_snapshots(tbl)$snapshot_id[[2L]])
}

ids <- function(tbl, ...) sort(icebergr_collect(icebergr_scan(tbl, ...))$id)

test_that("a tag names a state for good", {
  for (version in 1:3) {
    on <- local_states(format_version = version)
    tbl <- icebergr_create_tag(on$tbl, "now")
    tbl <- icebergr_create_tag(tbl, "then", snapshot_id = on$first)
    tbl <- icebergr_create_tag(tbl, "same", ref = "then")
    tbl <- icebergr_append(tbl, data.frame(id = 4L))
    refs <- icebergr_refs(tbl)
    expect_equal(refs$name, c("main", "now", "same", "then"))
    expect_equal(refs$type, c("branch", "tag", "tag", "tag"))
    expect_equal(refs$snapshot_id[-1], c(on$second, on$first, on$first))
    expect_equal(ids(tbl, ref = "now"), 1:3)
    expect_equal(ids(tbl, ref = "then"), 1:2)
    expect_equal(ids(tbl), 1:4)
    # The handle that was passed in stays as it is, and a new one sees the tags.
    expect_equal(icebergr_refs(on$tbl)$name, "main")
    expect_equal(icebergr_refs(icebergr_table(on$catalog, "db.t")), refs)
  }
})

test_that("a tag can be at the state of a time", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  at <- icebergr_snapshots(tbl)$timestamp
  Sys.sleep(0.01)
  tbl <- icebergr_append(tbl, data.frame(id = 2L))
  tbl <- icebergr_create_tag(tbl, "then", as_of = at)
  expect_equal(ids(tbl, ref = "then"), 1L)
})

test_that("a tag keeps its snapshot from expiry, until its own time is over", {
  on <- local_states()
  tbl <- icebergr_create_tag(on$tbl, "kept", snapshot_id = on$first)
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1, retain_last = 1)
  expect_equal(icebergr_snapshots(tbl)$snapshot_id, c(on$first, on$second))
  # The age of a tag is that of its snapshot.
  tbl <- icebergr_create_tag(tbl, "kept",
    snapshot_id = on$first, replace = TRUE, keep_for = as.difftime(0.001, units = "secs")
  )
  Sys.sleep(0.01)
  tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1, retain_last = 1)
  expect_equal(icebergr_refs(tbl)$name, "main")
  expect_equal(icebergr_snapshots(tbl)$snapshot_id, on$second)
  expect_equal(ids(tbl), 1:3)
})

test_that("how long a tag or branch is kept is recorded, and stays when it is moved", {
  on <- local_states()
  tbl <- icebergr_create_tag(on$tbl, "tag", keep_for = as.difftime(10, units = "days"))
  tbl <- icebergr_create_branch(tbl, "branch",
    ref = "tag", keep_for = as.difftime(Inf, units = "days"), keep_snapshots = 3,
    keep_snapshots_for = as.difftime(2, units = "hours")
  )
  kept <- function(tbl) as.list(icebergr_refs(tbl)[c(1, 3), 4:6])
  want <- list(min_snapshots_to_keep = c(3, NA), max_snapshot_age_ms = c(7.2e6, NA), max_ref_age_ms = c(2^53, 8.64e8))
  expect_equal(kept(tbl), want)
  tbl <- icebergr_create_tag(tbl, "tag", snapshot_id = on$first, replace = TRUE)
  tbl <- icebergr_create_branch(tbl, "branch", snapshot_id = on$first, replace = TRUE)
  expect_equal(kept(tbl), want)
  expect_equal(ids(tbl, ref = "tag"), 1:2)
  expect_equal(ids(tbl, ref = "branch"), 1:2)
  tbl <- icebergr_create_branch(tbl, "branch", replace = TRUE, keep_snapshots = 5)
  want$min_snapshots_to_keep[[1]] <- 5
  expect_equal(kept(tbl), want)
  # What is there already is no change.
  again <- icebergr_create_branch(tbl, "branch", replace = TRUE, keep_snapshots = 5)
  expect_equal(again$metadata_location, tbl$metadata_location)
})

test_that("a name that is taken, or that is main, is refused with what to do", {
  on <- local_states()
  tbl <- icebergr_create_tag(on$tbl, "v1")
  expect_error(icebergr_create_tag(tbl, "v1"), "already has a tag \"v1\"", class = "icebergr_already_exists")
  expect_error(icebergr_create_branch(tbl, "v1"), "already has a tag", class = "icebergr_already_exists")
  expect_error(icebergr_create_branch(tbl, "v1", replace = TRUE), "is a tag and cannot become a branch")
  for (create in list(icebergr_create_tag, icebergr_create_branch)) {
    expect_error(create(tbl, "main"), "read from and written to")
    expect_error(create(tbl, "main", replace = TRUE), "icebergr_rollback")
    expect_error(create(tbl, " "), "must not be empty")
    expect_error(create(tbl, NULL), "must not be NULL")
    expect_error(create(tbl, "x", keep_for = 10), "must be a length of time")
    expect_error(create(tbl, "x", keep_for = as.difftime(0, units = "days")), "must be a length of time")
    expect_error(create(tbl, "x", snapshot_id = "1"), "not in this table's history")
    expect_error(create(tbl, "x", snapshot_id = on$first, ref = "v1"), "cannot both be given")
    expect_error(create(tbl, "x", ref = "v2"), "no branch or tag named \"v2\"")
  }
  expect_error(icebergr_create_branch(tbl, "x", keep_snapshots = 0), "at least 1")
  # The function that was called is the one that the error names.
  error <- tryCatch(icebergr_create_branch(tbl, "x", keep_snapshots = 0), error = identity)
  expect_equal(as.character(error$call[[1]]), "icebergr_create_branch")
  error <- tryCatch(icebergr_create_tag(tbl, "v1"), error = identity)
  expect_equal(as.character(error$call[[1]]), "icebergr_create_tag")

  empty <- icebergr_create_table(on$catalog, "db.empty", data.frame(id = 1L))
  expect_error(icebergr_create_tag(empty, "x"), "no snapshot that a tag could name")
})

test_that("a tag or branch is dropped, and its snapshot stays", {
  on <- local_states()
  tbl <- icebergr_create_tag(on$tbl, "v1", snapshot_id = on$first)
  tbl <- icebergr_drop_ref(tbl, "v1")
  expect_equal(icebergr_refs(tbl)$name, "main")
  expect_equal(ids(tbl, snapshot_id = on$first), 1:2)
  expect_error(icebergr_drop_ref(tbl, "v1"), "no branch or tag \"v1\"", class = "icebergr_not_found")
  expect_error(icebergr_drop_ref(tbl, "main"), "cannot be dropped")
})

test_that("a table goes back to an earlier state, and forth again", {
  for (version in 1:3) {
    on <- local_states(format_version = version)
    tbl <- icebergr_rollback(on$tbl, on$first)
    expect_equal(ids(tbl), 1:2)
    expect_equal(ids(icebergr_table(on$catalog, "db.t")), 1:2)
    expect_equal(nrow(icebergr_snapshots(tbl)), 2L)
    expect_equal(summary(tbl)$total_records, 2)

    expect_error(icebergr_rollback(tbl, on$second), "did not lead to the table's current state")
    expect_equal(ids(icebergr_rollback(tbl, on$second, any = TRUE)), 1:3)

    # What is appended next builds on the state gone back to.
    tbl <- icebergr_rollback(icebergr_reload(tbl), on$first)
    tbl <- icebergr_append(tbl, data.frame(id = 10L))
    expect_equal(ids(tbl), c(1:2, 10L))
    history <- icebergr_snapshots(tbl)
    expect_equal(history$parent_snapshot_id[[3]], on$first)
    expect_equal(nrow(icebergr_check(tbl)), 0L)
    # To where it is already is no change.
    expect_equal(icebergr_rollback(tbl, history$snapshot_id[[3]])$metadata_location, tbl$metadata_location)
  }
})

test_that("a rollback goes to the state of a time, whatever came in between", {
  catalog <- local_directory_catalog()
  tbl <- icebergr_write(catalog, "db.t", data.frame(id = 1L))
  first <- icebergr_snapshots(tbl)
  Sys.sleep(0.01)
  tbl <- icebergr_append(tbl, data.frame(id = 2L))
  second <- icebergr_snapshots(tbl)$timestamp[[2]]
  Sys.sleep(0.01)
  tbl <- icebergr_rollback(tbl, as_of = first$timestamp)
  expect_equal(ids(tbl), 1L)
  # The table's state at a time is what it was, also after it went back.
  expect_equal(ids(tbl, as_of = second), 1:2)
  expect_equal(ids(tbl, as_of = Sys.time()), 1L)
  expect_error(icebergr_rollback(tbl, as_of = second), "did not lead")
  expect_error(icebergr_rollback(tbl), "Say where to go back to")
  expect_error(icebergr_rollback(tbl, first$snapshot_id, as_of = second), "cannot both be given")
})

test_that("a rollback does not undo what it has not seen", {
  on <- local_states()
  mine <- icebergr_table(on$catalog, "db.t")
  icebergr_append(on$tbl, data.frame(id = 4L))
  expect_error(icebergr_rollback(mine, on$first), "has changed since it was opened", class = "icebergr_concurrent_commit")
  expect_equal(ids(icebergr_reload(mine)), 1:4)
  # A change of something else is no state of the data.
  mine <- icebergr_reload(mine)
  icebergr_update_properties(mine, set = c(owner = "them"))
  tbl <- icebergr_rollback(mine, on$first)
  expect_equal(ids(tbl), 1:2)
  expect_equal(icebergr_properties(tbl)$value, "them")
})

test_that("a rollback keeps the columns that the table has now", {
  on <- local_states()
  tbl <- icebergr_append(on$tbl, data.frame(id = 4L, more = "x"), evolve = TRUE)
  tbl <- icebergr_rollback(tbl, on$first)
  expect_equal(as.data.frame(icebergr_collect(tbl)), data.frame(id = 1:2, more = NA_character_))
})
