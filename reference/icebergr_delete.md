# Delete rows from an Iceberg table

Deletes the rows for which `where` is `TRUE`, as `DELETE` does in SQL.
Rows for which it is `NA` stay. Keeping the others with
`dplyr::filter(data, !(amount < 0))` is not the same: that drops the
rows without an amount as well.

## Usage

``` r
icebergr_delete(
  tbl,
  where,
  compression = NULL,
  properties = NULL,
  conflict = c("error", "retry"),
  branch = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- where:

  Which rows to delete: a condition on the table's columns, which can
  say what `filter` can in
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).
  `TRUE` deletes every row. There is no default.

- compression, properties:

  The Parquet compression of the files that are written again, and what
  to record in the new snapshot's summary, both as in
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md).

- conflict:

  What to do if another writer has changed such rows, or added some,
  since `tbl` was opened. `"error"` (the default) changes nothing, and
  is an error of class `icebergr_concurrent_commit`. `"retry"` makes the
  change to the table as it is by then, as often as it takes, for half
  an hour at most or what the table's `commit.retry.total-timeout-ms`
  says.

- branch:

  The branch to change, by name, instead of the table's current state,
  which is the branch `main`. See
  [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md).

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it: `tbl <- icebergr_delete(tbl, amount < 0)`.

What was done is said in a message of class `icebergr_rows_changed`. A
program finds the numbers in the condition's fields: `deleted`,
`files_rewritten` and `files_removed`. If no row matches, nothing is
committed and `tbl` comes back as it was.

## Details

A data file is never changed. One with rows that go is written again
without them, and one in which all rows go is taken out of the table,
unread if its partition says so. One commit puts the new files in the
place of the old, so a reader sees all of the change or none of it.
Files that cannot have such rows, by their partition or by the smallest
and largest values recorded for them, are left alone. Deleting what the
table is partitioned by is therefore quick, and deleting a few rows of
every file writes the whole table again.

Nothing is gone from the storage yet. The earlier snapshots still have
the rows, and
[`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
brings them back. They are deleted for good when
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
has removed those snapshots together with their files.

Other writers can go on while this runs. What they change elsewhere in
the table, such as rows that they add to another partition, is kept. See
`conflict` for the rest.

## See also

[`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
to put others in their place,
[`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
to update rows by their key.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_count(tbl)
#> [1] 20
tbl <- icebergr_delete(tbl, id <= 3)
#> Deleted 3 rows.
#> ℹ 1 file written again.
icebergr_count(tbl)
#> [1] 17

# The snapshot before still has them.
before <- icebergr_snapshots(tbl)$snapshot_id[[2]]
icebergr_count(icebergr_scan(tbl, snapshot_id = before))
#> [1] 20
```
