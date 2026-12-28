# How much memory each case of cases.R takes, over what its process had before.
#
#   Rscript bench/memory.R LIBRARY [case ...]
#
# Linux only: the peak is the kernel's own (VmHWM), which this process may reset. One run
# each, in a new process, since memory does not vary as time does.

here <- dirname(sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[[1L]]))
args <- commandArgs(TRUE)
source(file.path(here, "cases.R"))
wanted <- if (length(args) > 1L) args[-1L] else names(cases)
warehouse <- tempfile("bench")
dir.create(warehouse)

one <- function(library, cases_file, warehouse, name, make) {
  .libPaths(c(library, .libPaths()))
  source(cases_file, local = globalenv())
  catalog <- icebergr::icebergr_catalog("directory", warehouse = warehouse)
  if (make) {
    cases[[name]]$make(catalog)
    cases[[name]]$own(catalog)
    return(NULL)
  }
  state <- cases[[name]]$open(catalog)
  megabytes <- function(what) {
    line <- grep(paste0("^", what), readLines("/proc/self/status"), value = TRUE)
    as.numeric(gsub("[^0-9]", "", line)) / 1024
  }
  invisible(gc())
  # Resets the peak to what is in use now.
  cat("5", file = "/proc/self/clear_refs")
  before <- megabytes("VmRSS")
  result <- cases[[name]]$run(state)
  peak <- megabytes("VmHWM") - before
  invisible(gc())
  c(peak = peak, after = megabytes("VmRSS") - before)
}

in_new_process <- function(...) {
  cluster <- parallel::makePSOCKcluster(1L)
  on.exit(parallel::stopCluster(cluster))
  parallel::clusterCall(cluster, one, ...)[[1L]]
}

cat(sprintf("%-34s %10s %10s\n", "case", "peak, MB", "after, MB"))
for (name in wanted) {
  file <- normalizePath(file.path(here, "cases.R"))
  library <- normalizePath(args[[1L]])
  in_new_process(library, file, warehouse, name, make = TRUE)
  got <- in_new_process(library, file, warehouse, name, make = FALSE)
  cat(sprintf("%-34s %10.0f %10.0f\n", name, got[["peak"]], got[["after"]]))
}
unlink(warehouse, recursive = TRUE)
