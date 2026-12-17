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

  Report every partition spec the table has had, not only the current
  one. A table whose partitioning was changed by another engine keeps
  its old specs, and the files written under them.

## Value

A tibble with one row per partition field: `spec_id`, `field_id`,
`name`, `transform`, `source_id`, `source_name` and `is_default`. An
unpartitioned table returns zero rows.

## See also

[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)'s
`partition_by` to create a partitioned table.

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
