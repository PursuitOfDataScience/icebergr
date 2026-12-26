# Time travel: an earlier snapshot must not see later writes.

test_that("reading snapshot 1 does not see the second batch", {
  catalog <- local_namespace()
  first <- data.frame(id = 1:3L, amount = c(1, 2, 3))
  second <- data.frame(id = 4:6L, amount = c(4, 5, 6))

  tbl <- seed_table(catalog, "db.events", first)
  tbl <- icebergr_append(tbl, second)

  history <- icebergr_snapshots(tbl)
  expect_equal(nrow(history), 2L)

  old <- icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1L]]))
  expect_equal(nrow(old), 3L)
  expect_setequal(old$id, 1:3L)
  # The whole point: the later batch must be invisible from the earlier snapshot.
  expect_false(any(4:6L %in% old$id))

  current <- icebergr_collect(tbl)
  expect_equal(nrow(current), 6L)
})

test_that("snapshot history is ordered oldest first and linked by parent", {
  catalog <- local_namespace()
  events <- data.frame(id = 1L, amount = 1)
  tbl <- seed_table(catalog, "db.events", events)
  tbl <- icebergr_append(tbl, events)
  tbl <- icebergr_append(tbl, events)

  history <- icebergr_snapshots(tbl)
  expect_equal(nrow(history), 3L)
  expect_true(all(diff(as.numeric(history$timestamp)) >= 0))

  # The first snapshot has no parent; each later one points at its predecessor.
  expect_true(is.na(history$parent_snapshot_id[[1L]]))
  expect_equal(history$parent_snapshot_id[[2L]], history$snapshot_id[[1L]])
  expect_equal(history$parent_snapshot_id[[3L]], history$snapshot_id[[2L]])
})

test_that("snapshot ids are character, to survive R's 53-bit numerics", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))
  history <- icebergr_snapshots(tbl)

  expect_type(history$snapshot_id, "character")
  expect_type(history$parent_snapshot_id, "character")
  # A real Iceberg id needs more precision than a double provides.
  expect_match(history$snapshot_id[[1L]], "^-?[0-9]+$")
})

test_that("as_of picks the snapshot current at that moment", {
  catalog <- local_namespace()
  first <- data.frame(id = 1:3L, amount = c(1, 2, 3))
  second <- data.frame(id = 4:6L, amount = c(4, 5, 6))

  tbl <- seed_table(catalog, "db.events", first)
  history_1 <- icebergr_snapshots(tbl)
  # Iceberg timestamps have millisecond resolution, so make sure the two
  # snapshots cannot land in the same millisecond.
  Sys.sleep(0.05)
  tbl <- icebergr_append(tbl, second)

  # A moment strictly between the two commits sees only the first.
  between <- icebergr_snapshots(tbl)$timestamp[[2L]] - 0.001
  got <- icebergr_collect(icebergr_scan(tbl, as_of = between))
  expect_equal(nrow(got), 3L)

  # "now" sees everything.
  got_now <- icebergr_collect(icebergr_scan(tbl, as_of = Sys.time()))
  expect_equal(nrow(got_now), 6L)

  expect_equal(nrow(history_1), 1L)
})

test_that("the snapshot summary counts are read out of free-form JSON", {
  # A targeted match rather than a JSON parser, so the cases that could go wrong
  # are worth naming: a summary without the key, an unquoted number, and a key
  # whose name merely ends with the one being looked for.
  expect_equal(summary_number('{"added-records":"50"}', "added-records"), 50)
  expect_equal(summary_number('{"added-records":50}', "added-records"), 50)
  expect_equal(summary_number("{}", "added-records"), NA_real_)
  expect_equal(summary_number('{"other":"1"}', "added-records"), NA_real_)
  # "total-records-deleted" must not answer for "total-records".
  expect_equal(summary_number('{"total-records-deleted":"9"}', "total-records"), NA_real_)
  # Nor may a longer key shadow the real one by matching later in the string.
  expect_equal(
    summary_number('{"x-added-records":"9","added-records":"3"}', "added-records"),
    3
  )
  # Vectorised, and length-preserving even when nothing matches.
  expect_equal(
    summary_number(c('{"added-records":"1"}', "{}", '{"added-records":"2"}'), "added-records"),
    c(1, NA, 2)
  )
  expect_equal(summary_number(character(), "added-records"), numeric())
})

test_that("as_of accepts a Date, which means that day's midnight in UTC", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))

  # Documented as accepting a Date, and never once given one. A Date is an
  # instant, not a day: midnight UTC, which is what Iceberg's AS OF TIMESTAMP
  # means too. So the commit's own UTC date is *before* it, and the next day is
  # after it. Pinned because the alternative reading -- end of that day -- would
  # look like a kindness and would disagree with every other engine.
  #
  # The date comes from the snapshot's own timestamp, not from Sys.Date(), so
  # that both sides of the comparison are in UTC. Sys.Date() is the *local*
  # date, and `as_of` resolves a Date to midnight UTC, so `Sys.Date() + 1` was
  # already in the past for the last few hours of every day in any zone behind
  # UTC -- 4 of them in New York, 7 in Los Angeles, 10 in Honolulu. This machine
  # sets no timezone, which is the only reason it ever passed here.
  committed <- icebergr_snapshots(tbl)$timestamp[[1L]]
  utc_day <- as.Date(committed, tz = "UTC")
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, as_of = utc_day + 1))), 3L)
  expect_error(icebergr_scan(tbl, as_of = utc_day - 1), "no snapshot at or before")
  expect_error(
    icebergr_scan(tbl, as_of = as.Date("2000-01-01")),
    "no snapshot at or before"
  )
  # The resolved instant is named, so it is clear why.
  expect_error(icebergr_scan(tbl, as_of = as.Date("2000-01-01")), "2000-01-01 00:00:00")
})

test_that("as_of is inclusive of a snapshot's own commit time", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  Sys.sleep(0.05)
  tbl <- icebergr_append(tbl, data.frame(id = 4:6L))
  history <- icebergr_snapshots(tbl)

  # "at or before", so a snapshot's own timestamp selects that snapshot and not
  # the one before it.
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[1L]]))), 3L)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[2L]]))), 6L)
})

test_that("every scan option can be combined", {
  tbl <- local_fixture_table(rows = 20L)
  history <- icebergr_snapshots(tbl)

  got <- icebergr_collect(icebergr_scan(
    tbl,
    filter = id > 1000L & amount > 600,
    select = c("ID", "Amount"),
    limit = 5,
    snapshot_id = history$snapshot_id[[2L]],
    batch_size = 2,
    case_sensitive = FALSE
  ))

  expect_equal(nrow(got), 5L)
  # Resolved to the table's own spelling, not the caller's.
  expect_named(got, c("id", "amount"))
  expect_true(all(got$id > 1000L))
  expect_true(all(got$amount > 600))
})

test_that("as_of before the first snapshot is an informative error", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))

  expect_error(
    icebergr_scan(tbl, as_of = as.POSIXct("1999-01-01", tz = "UTC")),
    "no snapshot at or before"
  )
})

test_that("snapshot_id and as_of cannot both be given", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))
  history <- icebergr_snapshots(tbl)

  expect_error(
    icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1L]], as_of = Sys.time()),
    "cannot both be given"
  )
})

test_that("an unknown snapshot id is refused with the valid ones listed", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))

  expect_error(icebergr_scan(tbl, snapshot_id = "1234567890"), "not in this table's history")
})

test_that("a snapshot id too large for a double must be passed as a string", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1L))

  # Silently reading the wrong snapshot would be far worse than this error.
  expect_error(icebergr_scan(tbl, snapshot_id = 2^60), "too large")
})

test_that("filters bind against the snapshot's own schema", {
  catalog <- local_namespace()
  events <- data.frame(id = 1:6L, amount = as.double(1:6))
  tbl <- seed_table(catalog, "db.events", events)
  first_snapshot <- icebergr_snapshots(tbl)$snapshot_id[[1L]]
  tbl <- icebergr_append(tbl, data.frame(id = 7:9L, amount = c(7, 8, 9)))

  got <- icebergr_collect(
    icebergr_scan(tbl, filter = id > 3L, snapshot_id = first_snapshot)
  )
  expect_setequal(got$id, 4:6L)
})

test_that("as_of follows the snapshot log, not every snapshot in the metadata", {
  warehouse <- withr::local_tempdir("rollback")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")

  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  first <- icebergr_snapshots(tbl)$snapshot_id[[1L]]
  Sys.sleep(0.05)
  tbl <- icebergr_append(tbl, data.frame(id = 4:6L))
  second <- icebergr_snapshots(tbl)$snapshot_id[[2L]]

  # Roll back to the first snapshot. The second one stays in the snapshot list
  # with its own, later, timestamp; only the log records that it was abandoned.
  rolled <- rolled_back_table(warehouse, "db.events", first)
  back <- rolled$table

  # The list still holds both, and still reports the abandoned one as the newest.
  history <- icebergr_snapshots(back)
  expect_setequal(history$snapshot_id, c(first, second))
  expect_equal(history$snapshot_id[[2L]], second)

  # Resolved against the list, "now" picked the abandoned snapshot -- the one
  # state the table demonstrably was not in. The log says the first.
  now <- icebergr_collect(icebergr_scan(back, as_of = rolled$rolled_at + 1))
  expect_setequal(now$id, 1:3L)
  expect_equal(nrow(now), 3L)

  # A moment before the rollback still sees what was current then.
  during <- icebergr_collect(icebergr_scan(back, as_of = rolled$rolled_at - 0.5))
  expect_setequal(during$id, 1:6L)

  # And the abandoned snapshot is still readable by id, which is the point of
  # keeping it in the list.
  expect_equal(nrow(icebergr_collect(icebergr_scan(back, snapshot_id = second))), 6L)
})

test_that("icebergr_schema() reports the schema as of a snapshot", {
  catalog <- local_namespace()
  events <- data.frame(id = 1:3L, amount = as.double(1:3))
  tbl <- seed_table(catalog, "db.events", events)
  first <- icebergr_snapshots(tbl)$snapshot_id[[1L]]
  tbl <- icebergr_append(tbl, events)

  # icebergr writes append-only, so this table's schema never changes and the
  # two must agree. What is under test is that the snapshot's *own* schema is
  # what gets read: this is the lookup icebergr_scan() resolves `filter` and
  # `select` through, and it used to be the current schema unconditionally.
  expect_equal(icebergr_schema(tbl, snapshot_id = first), icebergr_schema(tbl))
  expect_error(icebergr_schema(tbl, snapshot_id = "1234567890"), "not in this table")
  expect_error(icebergr_schema(tbl, snapshot_id = "not-an-id"), "not a valid snapshot id")
})

test_that("select and filter resolve against the snapshot being read", {
  catalog <- local_namespace()
  events <- data.frame(id = 1:6L, amount = as.double(1:6), label = letters[1:6])
  tbl <- seed_table(catalog, "db.events", events)
  first <- icebergr_snapshots(tbl)$snapshot_id[[1L]]
  tbl <- icebergr_append(tbl, events)

  # Both name resolutions now go through the snapshot's schema. An unknown
  # column is still refused, and a known one still reads, whichever snapshot is
  # named.
  got <- icebergr_collect(
    icebergr_scan(tbl, select = c("id", "LABEL"), snapshot_id = first, case_sensitive = FALSE)
  )
  expect_named(got, c("id", "label"))
  expect_equal(nrow(got), 6L)

  expect_error(
    icebergr_scan(tbl, select = "no_such_column", snapshot_id = first),
    "Cannot select column"
  )
  # An invalid snapshot id is reported before the columns are looked up, since
  # which columns exist is a question about the snapshot.
  expect_error(
    icebergr_scan(tbl, select = "no_such_column", snapshot_id = "1234567890"),
    "not in this table's history"
  )
})

test_that("as_of reads a POSIXlt in its own zone", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  committed <- icebergr_snapshots(tbl)$timestamp[[1L]]

  # The instant just after the commit, as New York wall-clock time. Read as UTC,
  # which is what as.POSIXct(x, tz = "UTC") does to a POSIXlt, it lands four or
  # five hours before the commit, and the scan found no snapshot.
  after <- as.POSIXlt(committed + 1, tz = "America/New_York")
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, as_of = after))), 3L)

  before <- as.POSIXlt(committed - 3600, tz = "America/New_York")
  expect_error(icebergr_scan(tbl, as_of = before), "no snapshot at or before")

  # A POSIXct in another zone resolves to the same snapshot, and quietly: the
  # zones differing is a label, not something to warn about.
  expect_no_warning(
    elsewhere <- icebergr_scan(tbl, as_of = as.POSIXct(after))
  )
  expect_equal(nrow(icebergr_collect(elsewhere)), 3L)
})

test_that("a read of the current state has the table's current schema", {
  # ALTER TABLE in another engine makes a new schema current without writing
  # anything, so the current snapshot still names the old one. A read follows
  # the table, and only a read of the past follows its snapshot.
  warehouse <- withr::local_tempdir("renamed")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", data.frame(a = 1:3))
  tbl <- with_schema(warehouse, "db.t", paste0("[", schema_field(1L, "a2", "int"), "]"), 1L)

  before <- icebergr_snapshots(tbl)$snapshot_id[[1L]]

  expect_equal(icebergr_schema(tbl)$name, "a2")
  expect_equal(sort(icebergr_collect(tbl)$a2), 1:3)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, select = "a2"))$a2), 1:3)
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, filter = a2 > 1L))$a2), 2:3)
  # An empty result reports the columns a non-empty one would.
  expect_named(icebergr_collect(icebergr_scan(tbl, filter = a2 > 100L)), "a2")
  expect_error(icebergr_scan(tbl, select = "a"), "Available columns: a2")
  # A branch is a state that moves, so it reads as the table does.
  expect_named(icebergr_collect(icebergr_scan(tbl, ref = "main")), "a2")
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, ref = "main", filter = a2 > 1L))$a2), 2:3)

  # The snapshot keeps its own names, by id and by time.
  expect_named(icebergr_collect(icebergr_scan(tbl, snapshot_id = before)), "a")
  expect_named(icebergr_collect(icebergr_scan(tbl, as_of = Sys.time() + 60)), "a")
  expect_named(icebergr_collect(icebergr_scan(tbl, ref = "main", as_of = Sys.time() + 60)), "a")
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, snapshot_id = before, filter = a > 1L))$a), 2:3)
  # The new name is refused there by R, saying why, rather than by the planner.
  expect_error(
    icebergr_scan(tbl, select = "a2", snapshot_id = before),
    "snapshot was written with"
  )

  tbl <- icebergr_append(tbl, data.frame(a2 = 4L))
  expect_equal(sort(icebergr_collect(icebergr_scan(tbl, select = "a2"))$a2), 1:4)
})

test_that("a column added since the last write is there at once", {
  warehouse <- withr::local_tempdir("added")
  catalog <- icebergr_catalog("memory", warehouse = warehouse)
  icebergr_create_namespace(catalog, "db")
  seed_table(catalog, "db.t", data.frame(a = 1:3))
  tbl <- with_schema(
    warehouse, "db.t",
    paste0("[", schema_field(1L, "a", "int"), ",", schema_field(2L, "b", "int"), "]"),
    2L
  )

  before <- icebergr_snapshots(tbl)$snapshot_id[[1L]]

  expect_equal(icebergr_schema(tbl)$name, c("a", "b"))
  got <- icebergr_collect(tbl)
  expect_named(got, c("a", "b"))
  expect_true(all(is.na(got$b)))
  # An empty result has the columns a non-empty one does.
  expect_named(icebergr_collect(icebergr_scan(tbl, filter = a > 100L)), c("a", "b"))
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = b > 1L))), 0L)
  expect_equal(nrow(icebergr_collect(icebergr_scan(tbl, filter = is.na(b)))), 3L)
  expect_equal(icebergr_count(icebergr_scan(tbl, filter = is.na(b))), 3)

  expect_named(icebergr_collect(icebergr_scan(tbl, snapshot_id = before)), "a")
  expect_error(icebergr_scan(tbl, select = "b", snapshot_id = before), "snapshot was written with")
  expect_error(
    icebergr_scan(tbl, filter = b > 1L, snapshot_id = before),
    class = "icebergr_unsupported_filter"
  )

  # An append that evolves the table starts from the columns it has now.
  tbl <- icebergr_append(tbl, data.frame(a = 4L, b = 5L, c = 6L), evolve = TRUE)
  expect_equal(icebergr_schema(tbl)$name, c("a", "b", "c"))
  expect_equal(icebergr_collect(icebergr_scan(tbl, filter = b == 5L))$a, 4L)
})
