# The data and delete files of an Iceberg table

Lists every live file of a snapshot from its manifests, without opening
any of them. This is what explains a table's layout: how many files
there are, how big, how they are partitioned, and the per-column
statistics a filter prunes on.

## Usage

``` r
icebergr_files(tbl, snapshot_id = NULL)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- snapshot_id:

  The snapshot to list, as a character id from
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md).
  `NULL` for the current one.

## Value

A tibble with one row per file: `content` (`"data"`,
`"position_deletes"` or `"equality_deletes"`), `file_path`,
`file_format`, `spec_id`, `partition` (the partition values as a path,
`NA` when unpartitioned), `record_count`, `file_size_in_bytes`,
`sequence_number`, `added_snapshot_id`, `sort_order_id`, and
`column_stats`, a list of tibbles with one row per column: `column`,
`column_size`, `value_count`, `null_count`, `nan_count`, `lower_bound`
and `upper_bound` (bounds as text).

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
files <- icebergr_files(tbl)
files[, c("content", "record_count", "file_size_in_bytes")]
#> # A tibble: 2 × 3
#>   content record_count file_size_in_bytes
#>   <chr>          <dbl>              <dbl>
#> 1 data              10               2397
#> 2 data              10               2404

# Why `id > 1000` can skip the first file: its upper bound is below 1000.
files$column_stats[[1]]
#> # A tibble: 5 × 7
#>   column    column_size value_count null_count nan_count lower_bound upper_bound
#>   <chr>           <dbl>       <dbl>      <dbl>     <dbl> <chr>       <chr>      
#> 1 id                105          10          0        NA "1"         "10"       
#> 2 event             100          10          0        NA "\"click\"" "\"view\"" 
#> 3 amount            143          10          0         0 "0.5"       "250"      
#> 4 day               105          10          0        NA "2024-01-0… "2024-01-1…
#> 5 recorded…         132          10          0        NA "2024-01-0… "2024-01-0…
```
