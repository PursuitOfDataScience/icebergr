# A table in S3 behind a REST catalog, with whatever build of icebergr is installed.
#
# usage: Rscript s3_table.R REST_URI
#
# ICEBERGR_S3_ENDPOINT and the AWS_* variables say where S3 is. The catalog is
# tests/faults/rest_catalog.py, which keeps its tables in the bucket it is given.

library(icebergr)

uri <- commandArgs(trailingOnly = TRUE)[[1L]]
open <- function() icebergr_catalog("rest", uri = uri, `s3.path-style-access` = "true")
data <- data.frame(id = 1:1000, g = rep(c("a", "b", NA, "a"), 250), x = seq_len(1000) / 8)

icebergr_write(open(), "db.t", data, partition_by = "g")
tbl <- icebergr_append(icebergr_table(open(), "db.t"), data)
print(icebergr_files(tbl))

wanted <- data$id[data$g %in% "b" & data$x > 100]
got <- icebergr_collect(icebergr_scan(icebergr_table(open(), "db.t"), filter = g == "b" & x > 100))
stopifnot(
  startsWith(icebergr_files(tbl)$file_path, "s3://"),
  icebergr_count(tbl) == 2000,
  identical(sort(got$id), sort(rep(wanted, 2L)))
)

tbl <- icebergr_delete(tbl, g == "a")
tbl <- icebergr_overwrite(tbl, data[1:10, ], where = g == "b")
tbl <- icebergr_upsert(tbl, data.frame(id = 1:3, g = "c", x = 0), by = "id")
got <- icebergr_collect(icebergr_table(open(), "db.t"))
# Of the three rows with id 3 there is one now.
stopifnot(identical(sort(got$id), sort(c(1:10, rep(setdiff(data$id[is.na(data$g)], 3L), 2L)))))
cat("written, read, filtered and changed in S3\n")

old <- icebergr_files(tbl)$file_path
tbl <- icebergr_compact(tbl, files = old, dry_run = FALSE)
stopifnot(
  !icebergr_files(tbl)$file_path %in% old,
  identical(sort(icebergr_collect(icebergr_table(open(), "db.t"))$id), sort(got$id))
)
got <- icebergr_collect(icebergr_table(open(), "db.t"))
cat("compacted in S3\n")

# What only earlier states of the table needed.
files <- icebergr_files(tbl)$file_path
tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = icebergr_snapshots(tbl)$snapshot_id[1:2], delete_files = TRUE)
tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time() + 60)
gone <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 60, dry_run = FALSE, force = TRUE)
again <- icebergr_collect(icebergr_table(open(), "db.t"))
stopifnot(
  nrow(icebergr_snapshots(tbl)) == 1L,
  nrow(gone) > 0L, all(gone$deleted), !gone$file_path %in% files,
  setequal(icebergr_files(tbl)$file_path, files),
  nrow(icebergr_check(tbl)) == 0L,
  identical(again, got),
  nrow(icebergr_remove_orphans(tbl, older_than = Sys.time() + 60)) == 0L
)
cat("cleaned up in S3\n")
