# Two installed versions of icebergr against each other.
#
#   Rscript bench/compare.R LIBRARY_A LIBRARY_B [case ...]
#
# Each version runs in a process of its own, with its library in front, on the same tables.
# Settings can follow a library, to compare those: LIBRARY,ICEBERGR_WORKER_THREADS=8
# The ratio is A's time over B's, so above 1 means that B is faster. The cases are in
# cases.R; PAIRS (25) and ROWS (2e6) are environment variables.
#
# One run, or the best of a few, says little: what else the computer does changes a time by
# more than most changes to the code. So the two take turns, each goes first in every other
# pair, and the first pairs are thrown away. Reported are the median ratio with a 95%
# bootstrap interval, the worst pair, and the p value of a Wilcoxon signed-rank test, since
# times are far from normally distributed.

here <- dirname(sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[[1L]]))
args <- commandArgs(TRUE)
if (length(args) < 2L) stop("usage: Rscript bench/compare.R LIBRARY_A LIBRARY_B [case ...]")
versions <- strsplit(args[1:2], ",", fixed = TRUE)
pairs <- as.integer(Sys.getenv("PAIRS", "25"))
warm <- 3L

source(file.path(here, "cases.R"))
wanted <- if (length(args) > 2L) args[-(1:2)] else names(cases)
stopifnot(all(wanted %in% names(cases)))

warehouse <- tempfile("bench")
dir.create(warehouse)
sides <- parallel::makePSOCKcluster(2L)
invisible(parallel::clusterMap(sides, function(version, cases, warehouse) {
  setting <- strsplit(version[-1L], "=", fixed = TRUE)
  do.call(Sys.setenv, stats::setNames(lapply(setting, `[[`, 2L), lapply(setting, `[[`, 1L)))
  .libPaths(c(normalizePath(version[[1L]], mustWork = TRUE), .libPaths()))
  loadNamespace("icebergr")
  source(cases, local = globalenv())
  assign("warehouse", warehouse, envir = globalenv())
  NULL
}, versions, MoreArgs = list(cases = normalizePath(file.path(here, "cases.R")), warehouse = warehouse)))

seconds <- function(side, name) {
  parallel::clusterCall(sides[side], function(name) {
    gc(FALSE)
    system.time(cases[[name]]$run(state))[["elapsed"]]
  }, name)[[1L]]
}

cat(sprintf(
  "%-34s %9s %9s %7s %15s %7s %9s\n", "case", "A, s", "B, s", "ratio", "95% interval", "worst", "p"
))
for (name in wanted) {
  # The tables are made once, by B, and opened by both.
  made <- parallel::clusterCall(sides[2L], function(name) {
    cases[[name]]$make(icebergr::icebergr_catalog("directory", warehouse = warehouse))
    NULL
  }, name)
  invisible(parallel::clusterCall(sides, function(name) {
    state <<- cases[[name]]$open(icebergr::icebergr_catalog("directory", warehouse = warehouse))
    NULL
  }, name))
  a <- b <- numeric()
  for (i in seq_len(pairs + warm)) {
    if (i %% 2L) {
      x <- seconds(1L, name)
      y <- seconds(2L, name)
    } else {
      y <- seconds(2L, name)
      x <- seconds(1L, name)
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
    "%-34s %9.4f %9.4f %7.2f %7.2f-%-7.2f %7.2f %9.1e\n",
    name, stats::median(a), stats::median(b), stats::median(ratio), ci[[1L]], ci[[2L]], min(ratio), p
  ))
}
parallel::stopCluster(sides)
unlink(warehouse, recursive = TRUE)
