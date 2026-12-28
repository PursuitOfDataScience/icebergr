# Name a snapshot with a tag or a branch

A tag names one snapshot for good, so an analysis can say which data it
used and read it again years later. A branch is a line of changes of its
own beside `main`. Both keep their snapshot from being expired.

## Usage

``` r
icebergr_create_tag(
  tbl,
  name,
  snapshot_id = NULL,
  as_of = NULL,
  ref = NULL,
  keep_for = NULL,
  replace = FALSE
)

icebergr_create_branch(
  tbl,
  name,
  snapshot_id = NULL,
  as_of = NULL,
  ref = NULL,
  keep_for = NULL,
  keep_snapshots = NULL,
  keep_snapshots_for = NULL,
  replace = FALSE
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- name:

  The name of the tag or branch, such as `"paper-v1"`.

- snapshot_id, as_of, ref:

  The snapshot to name: by its id, by a time at which it was the table's
  current one, or by a branch or tag that is at it, as in
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).
  The one that `tbl` reads unless one of them is given.

- keep_for:

  How long to keep the tag or branch, as a `difftime` such as
  `as.difftime(3650, units = "days")`, counted from the time of the
  snapshot it names. After that,
  [`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
  removes it. `NULL` leaves that to the table's
  `history.expire.max-ref-age-ms`, which is for ever unless it is set.

- replace:

  Whether to move a tag or branch of that name if there is one. How long
  it is kept stays as it is unless it is given.

- keep_snapshots, keep_snapshots_for:

  How many of the branch's snapshots expiry keeps at least, and up to
  which age it keeps all of them, as a `difftime`. `NULL` leaves it to
  the table's settings.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## See also

[`icebergr_refs()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_refs.md)
for the tags and branches a table has, and `ref` in
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
to read one.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)

# The data as the paper has them, whatever happens to the table.
tbl <- icebergr_create_tag(tbl, "paper-v1", keep_for = as.difftime(3650, units = "days"))
tbl <- icebergr_append(tbl, icebergr_collect(tbl))
icebergr_count(tbl)
#> [1] 40
icebergr_count(icebergr_scan(tbl, ref = "paper-v1"))
#> [1] 20

tbl <- icebergr_create_branch(tbl, "audit")
icebergr_refs(tbl)
#> # A tibble: 3 × 6
#>   name     type   snapshot_id         min_snapshots_to_keep max_snapshot_age_ms
#>   <chr>    <chr>  <chr>                               <dbl>               <dbl>
#> 1 audit    branch 7583127955558233092                    NA                  NA
#> 2 main     branch 7583127955558233092                    NA                  NA
#> 3 paper-v1 tag    5524477123112121619                    NA                  NA
#> # ℹ 1 more variable: max_ref_age_ms <dbl>
tbl <- icebergr_drop_ref(tbl, "audit")
```
