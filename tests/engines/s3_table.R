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
