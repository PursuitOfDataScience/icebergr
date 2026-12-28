# Count the rows of a table or scan

A count without a filter comes straight from the summary of the
snapshot, without reading any data, whenever that is exact: when the
snapshot carries no delete files. Anything else, a filtered scan or a
table with deletes, is counted by scanning, reading only as many columns
as the count needs. `nrow(x)` is the same number where nothing has to be
read, and `NA` otherwise.

## Usage

``` r
icebergr_count(x)
```

## Arguments

- x:

  An `icebergr_table` or an `icebergr_scan`.

## Value

A single number.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_count(tbl)
#> [1] 20
icebergr_count(icebergr_scan(tbl, filter = id > 1000))
#> [1] 10
```
