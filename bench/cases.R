# What compare.R and memory.R measure. `make(catalog)` makes the tables that a case reads, once.
# `own(catalog)` makes those that it writes to, once for each of two versions that are compared.
# `open(catalog)` returns what `run(state)` needs, in each process, and only `run()` is timed.
# `after(state, result)` undoes what was written and returns the next state.

rows <- as.integer(as.numeric(Sys.getenv("ROWS", "2e6")))

# Two integers, three doubles, a string with four values and one with as many as there are
# rows, a time, a date and a logical.
mixed <- function(n = rows) {
  set.seed(1L)
  data.frame(
    id = seq_len(n),
    k = sample.int(1000L, n, TRUE),
    x = stats::rnorm(n),
    y = stats::runif(n),
    z = round(stats::rexp(n), 2),
    few = sample(c("north", "south", "east", "west"), n, TRUE),
    many = sprintf("user-%09d", sample.int(n)),
    at = as.POSIXct("2026-01-01", tz = "UTC") + sort(stats::runif(n, 0, 3e7)),
    day = as.Date("2026-01-01") + sample.int(365L, n, TRUE),
    ok = stats::runif(n) > 0.5
  )
}

wide <- function() as.data.frame(matrix(stats::rnorm(500 * 5000), ncol = 500L))

case <- function(run, open, make = function(catalog) NULL, own = function(catalog) NULL,
                 after = function(state, result) state) {
  list(make = make, own = own, open = open, run = run, after = after)
}
# A case that reads one table, which another case may have made already.
reads <- function(name, data, run) {
  case(
    run = run,
    open = function(catalog) icebergr::icebergr_table(catalog, name),
    make = function(catalog) {
      if (!icebergr::icebergr_table_exists(catalog, name)) icebergr::icebergr_write(catalog, name, data())
    }
  )
}

# What a case writes is in a table of its version's own.
side <- "a"
mine <- function(name) paste0(side, ".", name)
# A case that writes `data()` into a table that is not there yet.
writes <- function(name, data) {
  case(
    open = function(catalog) list(catalog = catalog, data = data()),
    run = function(state) icebergr::icebergr_write(state$catalog, mine(name), state$data),
    after = function(state, tbl) {
      icebergr::icebergr_drop_table(state$catalog, mine(name), purge = TRUE)
      state
    }
  )
}
undo <- function(tbl, was) {
  suppressMessages({
    tbl <- icebergr::icebergr_rollback(tbl, summary(was)$snapshot_id)
    icebergr::icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1, retain_last = 1L, delete_files = TRUE)
  })
}

cases <- list(
  "collect" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_collect(tbl)
  }),
  "collect, then use the text" = reads("db.mixed", mixed, function(tbl) {
    d <- icebergr::icebergr_collect(tbl)
    list(sum(nchar(d$many)), table(d$few))
  }),
  "collect numbers" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, select = c("id", "k", "x", "y", "z", "at", "day", "ok")))
  }),
  "collect one row in two" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, filter = y < 0.5))
  }),
  "find 5,000 integers" = reads("db.mixed", mixed, function(tbl) {
    wanted <- as.integer(seq(1, rows, length.out = 5000))
    icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, filter = id %in% wanted))
  }),
  "find 1,000 texts" = reads("db.mixed", mixed, function(tbl) {
    wanted <- sprintf("user-%09d", as.integer(seq(1, rows, length.out = 1000)))
    icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, filter = many %in% wanted))
  }),
  "collect text" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, select = c("few", "many")))
  }),
  "collect eight files" = case(
    make = function(catalog) {
      if (icebergr::icebergr_table_exists(catalog, "db.files")) return()
      tbl <- icebergr::icebergr_write(catalog, "db.files", mixed(rows %/% 8L))
      for (i in 2:8) tbl <- icebergr::icebergr_append(tbl, mixed(rows %/% 8L))
    },
    open = function(catalog) icebergr::icebergr_table(catalog, "db.files"),
    run = function(tbl) icebergr::icebergr_collect(tbl)
  ),
  "head, 20 times" = reads("db.mixed", mixed, function(tbl) {
    for (i in 1:20) icebergr::icebergr_collect(icebergr::icebergr_scan(tbl, limit = 6))
  }),
  "collect 10 rows, 50 times" = reads("db.small", function() mixed(10L), function(tbl) {
    for (i in 1:50) icebergr::icebergr_collect(tbl)
  }),
  "collect 500 columns" = reads("db.wide", wide, function(tbl) icebergr::icebergr_collect(tbl)),
  "collect lists and structs" = reads("db.nested", function() {
    n <- rows %/% 10L
    d <- tibble::tibble(id = seq_len(n))
    d$l <- split(stats::rnorm(3L * n), rep(seq_len(n), 3L))
    names(d$l) <- NULL
    d$s <- tibble::tibble(a = stats::rnorm(n), b = sprintf("b%d", seq_len(n)))
    d
  }, function(tbl) icebergr::icebergr_collect(tbl)),
  "in batches" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_scan_batches(tbl, function(batch) sum(batch$x))
  }),
  "in batches, one row in two" = reads("db.mixed", mixed, function(tbl) {
    icebergr::icebergr_scan_batches(icebergr::icebergr_scan(tbl, filter = y < 0.5), function(batch) sum(batch$x))
  }),
  "as an Arrow stream" = reads("db.mixed", mixed, function(tbl) {
    stream <- nanoarrow::as_nanoarrow_array_stream(tbl)
    while (!is.null(stream$get_next())) NULL
  }),
  "write a table" = writes("written", mixed),
  "write 500 columns" = writes("written_wide", wide),
  "append 10 rows after 500 times" = case(
    own = function(catalog) {
      data <- mixed(10L)
      tbl <- icebergr::icebergr_write(catalog, mine("many"), data)
      for (i in 2:500) tbl <- icebergr::icebergr_append(tbl, data)
    },
    open = function(catalog) list(tbl = icebergr::icebergr_table(catalog, mine("many")), data = mixed(10L)),
    run = function(state) icebergr::icebergr_append(state$tbl, state$data),
    after = function(state, tbl) list(tbl = tbl, data = state$data)
  ),
  "delete one row in ten" = case(
    own = function(catalog) icebergr::icebergr_write(catalog, mine("deleted"), mixed()),
    open = function(catalog) icebergr::icebergr_table(catalog, mine("deleted")),
    run = function(tbl) suppressMessages(icebergr::icebergr_delete(tbl, k <= 100L)),
    after = function(was, tbl) undo(tbl, was)
  ),
  "upsert one row in ten" = case(
    own = function(catalog) icebergr::icebergr_write(catalog, mine("upserted"), mixed()),
    open = function(catalog) {
      new <- mixed()
      new <- new[new$k <= 100L, ]
      new$x <- new$x + 1
      list(tbl = icebergr::icebergr_table(catalog, mine("upserted")), new = new)
    },
    run = function(state) suppressMessages(icebergr::icebergr_upsert(state$tbl, state$new, by = "id")),
    after = function(state, tbl) list(tbl = undo(tbl, state$tbl), new = state$new)
  )
)
