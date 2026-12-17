# The manifests of an Iceberg table

The manifests of an Iceberg table

## Usage

``` r
icebergr_manifests(tbl, snapshot_id = NULL)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- snapshot_id:

  The snapshot whose manifest list to read, as a character id from
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md).
  `NULL` for the current one.

## Value

A tibble with one row per manifest: `manifest_path`, `manifest_length`,
`spec_id`, `content` (`"data"` or `"deletes"`), `sequence_number`,
`added_snapshot_id`, and the added, existing and deleted file and row
counts.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_manifests(tbl)
#> # A tibble: 2 × 12
#>   manifest_path                  manifest_length spec_id content sequence_number
#>   <chr>                                    <dbl>   <int> <chr>             <dbl>
#> 1 /tmp/RtmpJXM8q6/icebergr-ware…            3802       0 data                  1
#> 2 /tmp/RtmpJXM8q6/icebergr-ware…            3808       0 data                  2
#> # ℹ 7 more variables: added_snapshot_id <chr>, added_files_count <dbl>,
#> #   existing_files_count <dbl>, deleted_files_count <dbl>,
#> #   added_rows_count <dbl>, existing_rows_count <dbl>, deleted_rows_count <dbl>
```
