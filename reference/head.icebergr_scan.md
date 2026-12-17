# The first rows of a table or scan

Sets the scan's row limit, lazily; nothing is read until it is
collected.

## Usage

``` r
# S3 method for class 'icebergr_scan'
head(x, n = 6L, ...)

# S3 method for class 'icebergr_table'
head(x, n = 6L, ...)
```

## Arguments

- x:

  An `icebergr_table` or an `icebergr_scan`.

- n:

  The number of rows.

- ...:

  Unused.

## Value

An `icebergr_scan`.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_collect(head(tbl, 3))
#> # A tibble: 3 × 5
#>      id event    amount day        recorded_at        
#>   <int> <chr>     <dbl> <date>     <dttm>             
#> 1  1001 purchase   500  2024-06-01 2024-06-01 00:00:00
#> 2  1002 refund     556. 2024-06-02 2024-06-01 01:00:00
#> 3  1003 purchase   611. 2024-06-03 2024-06-01 02:00:00
```
