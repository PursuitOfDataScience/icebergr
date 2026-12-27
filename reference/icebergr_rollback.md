# Go back to an earlier state of a table

Makes an earlier snapshot the table's current one. Everything that reads
the table then sees that state, and the next change builds on it. No
snapshot and no file is deleted, so this can be undone.

## Usage

``` r
icebergr_rollback(tbl, snapshot_id = NULL, as_of = NULL, any = FALSE)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- snapshot_id:

  The snapshot to go back to, as an id from
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md).

- as_of:

  Or a time, as a `POSIXct` or `Date`: the snapshot that was the current
  one then.

- any:

  Whether to go to any snapshot of the table, also one that did not lead
  to its current state. That is the way back from a rollback, since the
  snapshot before it is not on that line any more.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

The columns, the partitioning and the properties stay as they are now. A
column that was added since is `NA` in every row.

The table has to be in the state that `tbl` has. If another writer has
changed it since, that change would be undone as well, unseen, so it is
an error of class `icebergr_concurrent_commit`.
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
shows what the table is now.

The snapshots after the one gone back to can be expired like any other.
A tag keeps one that is still of use; see
[`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md).

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
before <- icebergr_snapshots(tbl)$snapshot_id[[1]]
now <- icebergr_snapshots(tbl)$snapshot_id[[2]]

tbl <- icebergr_rollback(tbl, before)
icebergr_count(tbl)
#> [1] 10

# And back again.
tbl <- icebergr_rollback(tbl, now, any = TRUE)
icebergr_count(tbl)
#> [1] 20
```
