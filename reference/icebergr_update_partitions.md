# Change what a table is partitioned by

Adds and drops partition fields. Files that are there stay as they are,
under the partitioning they were written with, and files written from
now on have the new one. A filter skips what it can in both.

## Usage

``` r
icebergr_update_partitions(tbl, add = NULL, drop = NULL)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- add:

  Partition fields to add, as in `partition_by` of
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md):
  `"month(day)"`, or `c(by_month = "month(day)")` to give the field a
  name.

- drop:

  Partition fields to drop, by their names in
  [`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md)
  or as they are written in `add`.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Repartitioning is one commit that changes metadata only, whatever the
size of the table.
[`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md)
with `all = TRUE` shows how many data files each partitioning still has.

A field is named as Java names it: `day_month` for `"month(day)"`,
`id_bucket_16` for `"bucket(16, id)"`, with the number in it, since the
same column can be put in other buckets later. A field that an earlier
partitioning of the table had is that field again.

In a table of format version 1, a field that is dropped stays in the
partitioning with the transform `void`, which is `NA` for every file:
that version tells fields apart by their position.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
days <- as.Date("2026-12-01") + 0:59
tbl <- icebergr_write(
  catalog, "db.visits", data.frame(day = days, n = 1:60),
  partition_by = "day(day)"
)

# A file per day is too many. A file per month will do from now on.
tbl <- icebergr_update_partitions(tbl, add = "month(day)", drop = "day(day)")
tbl <- icebergr_append(tbl, data.frame(day = days + 60, n = 1:60))
icebergr_partitions(tbl, all = TRUE)
#> # A tibble: 2 × 8
#>   spec_id field_id name    transform source_id source_name is_default data_files
#>     <int>    <int> <chr>   <chr>         <int> <chr>       <lgl>           <dbl>
#> 1       0     1000 day_day day               1 day         FALSE              60
#> 2       1     1001 day_mo… month             1 day         TRUE                3
```
