# Tables and scans in a targets pipeline

A format for
[`targets::tar_target()`](https://docs.ropensci.org/targets/reference/tar_target.html)
that stores which table it is and which snapshot of it, a few hundred
bytes, and never the rows. What depends on the table is then out of date
exactly when the table has a new snapshot or other columns.

## Usage

``` r
icebergr_tar_format()
```

## Value

A string for the `format` argument of
[`targets::tar_target()`](https://docs.ropensci.org/targets/reference/tar_target.html).

## Details

A target whose command is
[`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md)
or
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
costs next to nothing to run, so let it run each time, with
`cue = tar_cue(mode = "always")`. That is how the pipeline notices that
the table has changed. If it has not, the targets after it are skipped.

They get the table or the scan as it was at the stored snapshot, also if
somebody writes to the table while the pipeline runs.
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
can remove that snapshot, and then only running the pipeline again
helps.

The catalog is stored by its type, its address and its properties,
without any credential; those are read from the environment again. A
`memory` catalog is gone with the R process that it is in, so use
another. A scan cannot be stored if R evaluates a part of its filter.

## See also

[`icebergr_cite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
for saying in a paper which rows a pipeline has read.

## Examples

``` r
format <- icebergr_tar_format()

if (FALSE) { # \dontrun{
# _targets.R
library(targets)
library(icebergr)
list(
  tar_target(
    events,
    icebergr_table(icebergr_catalog("rest", uri = "https://catalog.example.com"), "db.events"),
    format = icebergr_tar_format(), cue = tar_cue(mode = "always")
  ),
  tar_target(large, icebergr_collect(icebergr_scan(events, filter = amount > 900)))
)
} # }
```
