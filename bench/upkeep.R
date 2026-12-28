# What many small appends cost a table, and what looking after it gives back.
#
#   Rscript bench/upkeep.R LIBRARY [APPENDS] [ROWS]
#
# The same rows are appended to two tables, 500 times 1,000 of them unless told otherwise. One
# stays as it is, the other is compacted and loses the snapshots from before. The numbers in
# vignettes/upkeep.Rmd are from here.
#
# One process times both tables, 25 times each (PAIRS) after 3 that do not count, and the one
# that goes first changes with each pair. The interval is a bootstrap of the median ratio, and p
# is that of a paired Wilcoxon test.

args <- commandArgs(TRUE)
if (!length(args)) stop("usage: Rscript bench/upkeep.R LIBRARY [APPENDS] [ROWS]")
.libPaths(c(normalizePath(args[[1L]], mustWork = TRUE), .libPaths()))
library(icebergr)
appends <- if (length(args) > 1L) as.integer(args[[2L]]) else 500L
rows <- if (length(args) > 2L) as.integer(args[[3L]]) else 1000L
pairs <- as.integer(Sys.getenv("PAIRS", "25"))
warm <- 3L

warehouse <- tempfile("upkeep")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
set.seed(1L)
batch <- function(i) {
  data.frame(
    id = (i - 1L) * rows + seq_len(rows), day = as.Date("2026-01-01") + i %/% 10L,
    kind = sample(c("view", "click", "buy"), rows, TRUE), amount = round(runif(rows, 0, 100), 2)
  )
}
# What is on disk below a table.
on_disk <- function(name, what) {
  files <- list.files(file.path(warehouse, "db", name), recursive = TRUE, full.names = TRUE)
  below <- basename(dirname(files))
  size <- function(x) sprintf("%.1f MB in %s files", sum(file.size(x)) / 1e6, format(length(x), big.mark = ","))
  cat(sprintf("%-46s data %-24s metadata %s\n", what, size(files[below == "data"]), size(files[below == "metadata"])))
}

short <- c("write.metadata.compression-codec" = "gzip", "write.metadata.previous-versions-max" = "20")
for (name in c("left", "kept", "short")) {
  tbl <- icebergr_write(catalog, paste0("db.", name), batch(1L), properties = if (name == "short") short)
  for (i in seq_len(appends)[-1L]) tbl <- icebergr_append(tbl, batch(i))
}
on_disk("left", sprintf("after %d appends of %d rows", appends, rows))
on_disk("short", "the same, with gzipped metadata")
sweep <- function(tbl) {
  suppressMessages(icebergr_remove_orphans(tbl, older_than = Sys.time() + 1, dry_run = FALSE, force = TRUE))
}
invisible(sweep(icebergr_table(catalog, "db.short")))
on_disk("short", "and only the last 20 versions of it")
kept <- icebergr_table(catalog, "db.kept")
took <- system.time(kept <- icebergr_compact(kept, dry_run = FALSE))[["elapsed"]]
cat(sprintf("the compaction took %.2f s\n", took))
on_disk("kept", "compacted")
kept <- icebergr_expire_snapshots(kept, older_than = Sys.time() + 1, retain_last = 1L, delete_files = TRUE)
on_disk("kept", "expired")
invisible(sweep(kept))
on_disk("kept", "and without the old metadata files")

one <- appends %/% 2L * rows + 1L
cases <- list(
  "open the table" = function(name) icebergr_table(catalog, name),
  "collect every row" = function(name) icebergr_collect(icebergr_table(catalog, name)),
  "collect one append's rows" = function(name) {
    icebergr_collect(icebergr_scan(icebergr_table(catalog, name), filter = id >= !!one & id < !!(one + rows)))
  },
  "count, from the metadata" = function(name) icebergr_count(icebergr_table(catalog, name)),
  "append as many rows again" = function(name) icebergr_append(icebergr_table(catalog, name), batch(1L))
)
cat(sprintf(
  "\n%-28s %9s %9s %7s %15s %7s %9s\n", "", "left, s", "kept, s", "ratio", "95% interval", "worst", "p"
))
for (case in names(cases)) {
  seconds <- function(name) {
    gc(FALSE)
    start <- Sys.time()
    cases[[case]](name)
    as.numeric(Sys.time() - start, units = "secs")
  }
  a <- b <- numeric()
  for (i in seq_len(pairs + warm)) {
    if (i %% 2L) {
      x <- seconds("db.left")
      y <- seconds("db.kept")
    } else {
      y <- seconds("db.kept")
      x <- seconds("db.left")
    }
    if (i > warm) {
      a <- c(a, x)
      b <- c(b, y)
    }
  }
  ratio <- a / b
  boot <- replicate(10000L, stats::median(sample(ratio, replace = TRUE)))
  ci <- stats::quantile(boot, c(0.025, 0.975))
  p <- stats::wilcox.test(a, b, paired = TRUE, exact = FALSE)$p.value
  cat(sprintf(
    "%-28s %9.4f %9.4f %7.2f %7.2f-%-7.2f %7.2f %9.1e\n",
    case, stats::median(a), stats::median(b), stats::median(ratio), ci[[1L]], ci[[2L]], min(ratio), p
  ))
}
unlink(warehouse, recursive = TRUE)
