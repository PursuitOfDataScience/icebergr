# The partition specification of an Iceberg table

The partition specification of an Iceberg table

## Usage

``` r
icebergr_partitions(tbl, all = FALSE)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- all:

  Report every partitioning the table has had, not only the current one,
  with the number of data files that each still has. Files keep the
  partitioning they were written with when it changes.

## Value

A tibble with one row per partition field: `spec_id`, `field_id`,
`name`, `transform`, `source_id`, `source_name` and `is_default`. With
`all = TRUE` also `data_files`, which counts those of the whole spec. A
partitioning without fields has no row, so an unpartitioned table
returns zero rows.

## See also

[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)'s
`partition_by` to create a partitioned table, and
[`icebergr_update_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_partitions.md)
to change what it is partitioned by.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(
  catalog, "db.events",
  data.frame(id = integer(), day = as.Date(character())),
  partition_by = c("day(day)", "bucket(4, id)")
)
icebergr_partitions(tbl)
#> # A tibble: 2 × 7
#>   spec_id field_id name      transform source_id source_name is_default
#>     <int>    <int> <chr>     <chr>         <int> <chr>       <lgl>     
#> 1       0     1000 day_day   day               2 day         TRUE      
#> 2       0     1001 id_bucket bucket[4]         1 id          TRUE      
```
