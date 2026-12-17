# The metadata file history of an Iceberg table

Every commit writes a new metadata file, and each one records the files
before it. This lists them, which is how to find the file a table was at
a given moment, and how to see where two writers forked a table.

## Usage

``` r
icebergr_metadata_log(tbl)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

## Value

A tibble of `metadata_file` and `timestamp`, oldest first, ending with
the file the handle is reading. Older entries may have been pruned by
the table's `write.metadata.previous-versions-max`.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_metadata_log(tbl)
#> # A tibble: 3 × 2
#>   metadata_file                                              timestamp          
#>   <chr>                                                      <dttm>             
#> 1 /tmp/RtmpJXM8q6/icebergr-warehouse275b5198d0ec/db/events/… 2026-12-17 01:30:23
#> 2 /tmp/RtmpJXM8q6/icebergr-warehouse275b5198d0ec/db/events/… 2026-12-17 01:30:23
#> 3 /tmp/RtmpJXM8q6/icebergr-warehouse275b5198d0ec/db/events/… 2026-12-17 01:30:23
```
