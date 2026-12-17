# Replace a table's sort order

Replace a table's sort order

## Usage

``` r
icebergr_update_sort_order(tbl, by)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- by:

  The new sort order, as a character vector of columns, each optionally
  `"desc(col)"` or `"asc(col)"` with `nulls = "first"` or `"last"`, as
  for `sort_by` in
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md).
  `NULL` or an empty vector makes the table unsorted.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Files already written keep whatever order they have; the new order
applies to files written from now on, which icebergr sorts by it.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = integer(), at = Sys.time()[0]))
tbl <- icebergr_update_sort_order(tbl, c("at", "desc(id)"))
icebergr_sort_order(tbl)
#> # A tibble: 2 × 5
#>   order_id source_name transform direction null_order
#>      <dbl> <chr>       <chr>     <chr>     <chr>     
#> 1        1 at          identity  asc       first     
#> 2        1 id          identity  desc      last      
```
