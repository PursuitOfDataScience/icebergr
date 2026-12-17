# Branches and tags of an Iceberg table

Iceberg tables carry named references to snapshots: branches, which move
as commits land on them, and tags, which name one snapshot for good.
Every table has a `main` branch once it has a snapshot.

## Usage

``` r
icebergr_refs(tbl)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

## Value

A tibble with one row per reference: `name`, `type` (`"branch"` or
`"tag"`), `snapshot_id`, and the retention settings
`min_snapshots_to_keep`, `max_snapshot_age_ms` and `max_ref_age_ms`
(`NA` where the table's defaults apply).

## Details

Read any reference with `icebergr_scan(tbl, ref = "name")`. Creating and
moving references needs transaction actions `iceberg-rust` does not have
yet; tables whose branches and tags another engine manages read
normally.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_refs(tbl)
#> # A tibble: 1 × 6
#>   name  type   snapshot_id         min_snapshots_to_keep max_snapshot_age_ms
#>   <chr> <chr>  <chr>                               <dbl>               <dbl>
#> 1 main  branch 6478744178349562099                    NA                  NA
#> # ℹ 1 more variable: max_ref_age_ms <dbl>
```
