# Process a scan one batch at a time

Reads a scan batch by batch and calls `fun` on each, so that only a
small part of it is in memory at a time. This is how to aggregate,
filter further or write out a table larger than memory.

## Usage

``` r
icebergr_scan_batches(
  x,
  fun,
  ...,
  as = c("tibble", "arrow"),
  decimal = getOption("icebergr.decimal", "double")
)
```

## Arguments

- x:

  An `icebergr_scan` from
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md),
  or an `icebergr_table`.

- fun:

  A function called once per batch with the batch as its first argument,
  followed by `...`.

- ...:

  Further arguments to `fun`.

- as:

  What each batch is: `"tibble"` (the default), converted exactly as
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  converts, or `"arrow"`, a `nanoarrow_array` with Iceberg's own Arrow
  types.

- decimal:

  As for
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md);
  only used with `as = "tibble"`.

## Value

A list of what `fun` returned, one element per batch, invisibly when
every element is `NULL`.

## Details

Batch boundaries follow the data files and `batch_size`, so do not rely
on them for anything but memory: aggregate per batch and combine at the
end.

The next batches are read while `fun` is busy, up to 128 MB of them. In
all a scan takes a few hundred megabytes, however large the table is.

## Examples

``` r
tbl <- icebergr_example_table(rows = 100)

# Total amount per event, without materialising the table
parts <- icebergr_scan_batches(
  icebergr_scan(tbl, select = c("event", "amount"), batch_size = 50),
  function(batch) tapply(batch$amount, batch$event, sum)
)
length(parts)
#> [1] 4
```
