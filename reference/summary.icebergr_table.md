# Summarise an Iceberg table from its metadata

Everything here comes from the table's metadata and its current
snapshot's summary, so it costs no scan, however large the table.

## Usage

``` r
# S3 method for class 'icebergr_table'
summary(object, ...)
```

## Arguments

- object:

  An `icebergr_table`.

- ...:

  Unused.

## Value

An `icebergr_table_summary`, a list printed as a short report: `table`,
`location`, `format_version`, `snapshot_id`, `snapshots`,
`total_records`, `data_files`, `delete_files`, `total_size_bytes`,
`partitioned_by`, `sorted_by`, `properties` and `last_updated`.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
summary(tbl)
#> <icebergr_table_summary> db.events
#>   location:       /tmp/RtmpXQ0kwb/icebergr-warehouse28f65e62c9b7/db/events
#>   format:         v2
#>   snapshot:       7039993023470014406 (2 in history)
#>   records:        20
#>   data files:     2
#>   delete files:   0
#>   size:           4,771 bytes
#>   partitioned by: <unpartitioned>
#>   sorted by:      <unsorted>
#>   properties:     0
#>   last commit:    2026-12-26 12:21:09 UTC
```
