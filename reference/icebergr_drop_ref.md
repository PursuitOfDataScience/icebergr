# Drop a tag or a branch

Only the name goes. The snapshots it kept stay until
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
finds that nothing else keeps them.

## Usage

``` r
icebergr_drop_ref(tbl, name)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- name:

  The name of the tag or branch. `main` stays, since it is what the
  table is read from and written to.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
tbl <- icebergr_create_tag(tbl, "draft")
tbl <- icebergr_drop_ref(tbl, "draft")
icebergr_refs(tbl)
#> # A tibble: 1 × 6
#>   name  type   snapshot_id         min_snapshots_to_keep max_snapshot_age_ms
#>   <chr> <chr>  <chr>                               <dbl>               <dbl>
#> 1 main  branch 5365478536052436755                    NA                  NA
#> # ℹ 1 more variable: max_ref_age_ms <dbl>
```
