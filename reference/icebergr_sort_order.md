# The sort order of an Iceberg table

The sort order of an Iceberg table

## Usage

``` r
icebergr_sort_order(tbl)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

## Value

A tibble with one row per sort field, in sort order: `order_id`,
`source_name`, `transform`, `direction` (`"asc"` or `"desc"`) and
`null_order` (`"first"` or `"last"`). An unsorted table returns zero
rows.

## Details

A sort order describes how the table's data is meant to be ordered
within each file; engines use it to plan merges and to write sorted
files. icebergr records one with `sort_by` in
[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
or
[`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md),
and sorts each file it writes by it.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(
  catalog, "db.events", data.frame(id = integer(), at = Sys.time()[0]),
  sort_by = c("at", "desc(id)")
)
icebergr_sort_order(tbl)
#> # A tibble: 2 × 5
#>   order_id source_name transform direction null_order
#>      <dbl> <chr>       <chr>     <chr>     <chr>     
#> 1        1 at          identity  asc       first     
#> 2        1 id          identity  desc      last      
```
