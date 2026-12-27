# What compare.R and memory.R measure. A case makes its tables with `make(catalog)`, once;
# `open(catalog)` returns what `run(state)` needs, in each process; and only `run()` is timed.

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

# Made unless another case has made it.
table_of <- function(catalog, name, data, ...) {
  if (!icebergr::icebergr_table_exists(catalog, name)) {
    icebergr::icebergr_write(catalog, name, data(), ...)
  }
}
reads <- function(name, data, run) {
  list(
    make = function(catalog) table_of(catalog, name, data),
    open = function(catalog) icebergr::icebergr_table(catalog, name),
    run = run
  )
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
  "collect eight files" = list(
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
  "collect 500 columns" = reads("db.wide", function() {
    as.data.frame(matrix(stats::rnorm(500 * 5000), ncol = 500L))
  }, function(tbl) icebergr::icebergr_collect(tbl)),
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
  "as an Arrow stream" = reads("db.mixed", mixed, function(tbl) {
    stream <- nanoarrow::as_nanoarrow_array_stream(tbl)
    while (!is.null(stream$get_next())) NULL
  })
)
