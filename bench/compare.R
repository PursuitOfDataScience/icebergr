# Two installed versions of icebergr against each other.
#
#   Rscript bench/compare.R LIBRARY_A LIBRARY_B [case ...]
#
# Settings can follow a library, to compare those: LIBRARY,ICEBERGR_WORKER_THREADS=8
# The ratio is A's time over B's, so above 1 means that B is faster. The cases are in cases.R.
# ROUNDS (8), PAIRS (4, in each round) and ROWS (2e6) are environment variables.
#
# One run, or the best of a few, says little: what else the computer does changes a time by
# more than most changes to the code. So the two take turns, and each goes first in every
# other pair. A process also has a speed of its own, by where its memory lies and by what it
# did before: when one of the two had made the tables, the same version on both sides came
# out 1.3 times as fast. So each round has two new processes, and other ones make the tables.
#
# Reported are the median time of each, the median ratio with a 95% bootstrap interval, which
# draws rounds and then pairs in them, the worst pair, and the p value of a Wilcoxon
# signed-rank test on the rounds' median times, since times are far from normally distributed.
# The same library twice shows what the comparison itself is worth: its interval has 1 in it.

here <- dirname(sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[[1L]]))
args <- commandArgs(TRUE)
if (length(args) < 2L) stop("usage: Rscript bench/compare.R LIBRARY_A LIBRARY_B [case ...]")
versions <- stats::setNames(strsplit(args[1:2], ",", fixed = TRUE), c("a", "b"))
rounds <- as.integer(Sys.getenv("ROUNDS", "8"))
pairs <- as.integer(Sys.getenv("PAIRS", "4"))
warm <- 2L

cases_file <- normalizePath(file.path(here, "cases.R"))
source(cases_file)
wanted <- if (length(args) > 2L) args[-(1:2)] else names(cases)
stopifnot(all(wanted %in% names(cases)))

warehouse <- tempfile("bench")
dir.create(warehouse)

# New processes, one for each of `sides`, with what they need to run a case.
start <- function(sides) {
  cluster <- parallel::makePSOCKcluster(length(sides))
  parallel::clusterMap(cluster, function(side, version, cases_file, warehouse) {
    setting <- strsplit(version[-1L], "=", fixed = TRUE)
    for (one in setting) do.call(Sys.setenv, stats::setNames(list(one[[2L]]), one[[1L]]))
    .libPaths(c(normalizePath(version[[1L]], mustWork = TRUE), .libPaths()))
    loadNamespace("icebergr")
    source(cases_file, local = globalenv())
    side <<- side
    catalog <<- icebergr::icebergr_catalog("directory", warehouse = warehouse)
    NULL
  }, sides, versions[sides], MoreArgs = list(cases_file = cases_file, warehouse = warehouse))
  stats::setNames(cluster, sides)
}

make <- function(name) {
  makers <- start(c("a", "b"))
  on.exit(parallel::stopCluster(makers))
  # Tables that are only read are made once, by B, and read by both.
  parallel::clusterCall(makers["b"], function(name) {
    cases[[name]]$make(catalog)
    NULL
  }, name)
  parallel::clusterCall(makers, function(name) {
    cases[[name]]$own(catalog)
    NULL
  }, name)
}

seconds <- function(process, name) {
  parallel::clusterCall(process, function(name) {
    gc(FALSE)
    took <- system.time(result <- cases[[name]]$run(state))[["elapsed"]]
    state <<- cases[[name]]$after(state, result)
    took
  }, name)[[1L]]
}

one_round <- function(name, round) {
  order <- if (round %% 2L) c("a", "b") else c("b", "a")
  both <- start(order)
  on.exit(parallel::stopCluster(both))
  parallel::clusterCall(both, function(name) {
    state <<- cases[[name]]$open(catalog)
    NULL
  }, name)
  took <- matrix(NA_real_, pairs + warm, 2L, dimnames = list(NULL, c("a", "b")))
  for (i in seq_len(nrow(took))) {
    for (side in if (i %% 2L) order else rev(order)) took[i, side] <- seconds(both[side], name)
  }
  data.frame(round = round, took[-seq_len(warm), , drop = FALSE])
}

cat(sprintf(
  "%-34s %9s %9s %7s %15s %7s %9s\n", "case", "A, s", "B, s", "ratio", "95% interval", "worst", "p"
))
for (name in wanted) {
  make(name)
  took <- do.call(rbind, lapply(seq_len(rounds), one_round, name = name))
  ratios <- split(took$a / took$b, took$round)
  boot <- replicate(10000L, {
    drawn <- ratios[sample.int(rounds, replace = TRUE)]
    stats::median(unlist(lapply(drawn, function(x) x[sample.int(length(x), replace = TRUE)])))
  })
  ci <- stats::quantile(boot, c(0.025, 0.975))
  by_round <- stats::aggregate(cbind(a, b) ~ round, took, stats::median)
  p <- stats::wilcox.test(by_round$a, by_round$b, paired = TRUE, exact = FALSE)$p.value
  cat(sprintf(
    "%-34s %9.4f %9.4f %7.2f %7.2f-%-7.2f %7.2f %9.1e\n",
    name, stats::median(took$a), stats::median(took$b), stats::median(unlist(ratios)),
    ci[[1L]], ci[[2L]], min(unlist(ratios)), p
  ))
}
unlink(warehouse, recursive = TRUE)
