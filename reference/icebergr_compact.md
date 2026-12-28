# Put small files of an Iceberg table together

Each append adds at least one file, and a table of many small files is
slow to read. This writes the rows of such files again, in files of the
size that the table asks for. The rows themselves do not change.

## Usage

``` r
icebergr_compact(
  tbl,
  where = NULL,
  files = NULL,
  target_file_size = NULL,
  dry_run = TRUE,
  compression = NULL,
  properties = NULL,
  max_partitions = 1000L,
  conflict = c("error", "retry"),
  branch = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- where:

  Only files that may have rows for which this condition is `TRUE`, by
  their partition and by the smallest and largest values recorded for
  them. It is a condition on the table's columns, as in
  [`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md).
  So `where = day >= "2026-12-01"` leaves the days before alone.

- files:

  The files to write again, whatever their size, by their `file_path` in
  [`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md).
  A delete file stands for the data files that it deletes rows of.

- target_file_size:

  How many bytes each file should have, such as `128 * 1024^2`. `NULL`
  (the default) goes by the table's `write.target-file-size-bytes`,
  which is 512 MB unless the table says otherwise.

- dry_run:

  With `TRUE`, the default, nothing is changed, and you see what would
  be done.

- compression:

  The Parquet compression of the new files, as in
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md).

- properties:

  What to record in the new snapshot's summary, as in
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md).

- max_partitions:

  The most partitions to write to at the same time, for files from
  before the table was partitioned as it is now. See
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md).

- conflict:

  What to do if another writer has removed one of these files, or
  deleted rows of it, since `tbl` was opened. `"error"` (the default)
  changes nothing, and is an error of class
  `icebergr_concurrent_commit`. `"retry"` begins again with the table as
  it is by then, as often as it takes, for half an hour at most or what
  the table's `commit.retry.total-timeout-ms` says. Rows that others
  append are never in the way.

- branch:

  The branch to compact, by name, instead of the table's current state,
  which is the branch `main`.

## Value

With `dry_run = TRUE`, a tibble with one row for each partition that has
files to write again: `partition`, `data_files`, `delete_files`,
`record_count` and `file_size_in_bytes`, and in `new_files` how many
files they would become. `partition` is `NA` if the table has no
partitions, and for files from before it was partitioned as it is now.
These go to the partitions of today, and into how many files is not
known before.

With `dry_run = FALSE`, an updated `icebergr_table` handle. The handle
passed in is unchanged, so reassign it:
`tbl <- icebergr_compact(tbl, dry_run = FALSE)`. If there was nothing to
do, `tbl` comes back as it was.

What was found or done is said in a message as well, of class
`icebergr_dry_run` or `icebergr_compacted`. A program finds the numbers
in the condition's fields: `files` and `bytes`, `new_files` and
`new_bytes`, and `delete_files`.

## Details

Files count as too small below three quarters of the size they should
have, and as too large above nine fifths. A partition is worth the work
if it has five such files, or two that together have more than one file
should, or one that is too large. Spark's `rewrite_data_files` goes by
the same sizes. A file with rows that a delete file has deleted is
always written again, without them, and delete files that then apply to
nothing are taken out of the table. Other engines write those, and not
every reader knows them.

If the table has a sort order, each new file is sorted by it, for which
the rows of a whole file have to fit in memory. Otherwise the rows stay
in the order of the files they come from.

The new snapshot has the operation `replace`, which tells whoever
follows the changes of the table that no row is new and none is gone.
Everything that was there is still in the snapshots before, so the table
takes more space at first.
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
with `delete_files = TRUE` gives it back.

To write every file again, for a new sort order, partitioning or
compression, name them all: `files = icebergr_files(tbl)$file_path`.

## See also

[`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md)
for the files that a table has,
[`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
for what else keeps a table quick.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
for (i in 2:6) tbl <- icebergr_append(tbl, data.frame(id = i * 10L + 1:3))

icebergr_compact(tbl)
#> Compacting would write 6 files (3.5 kB) again, as 1.
#> ℹ Nothing was changed. `dry_run = FALSE` does it.
#> # A tibble: 1 × 6
#>   partition data_files delete_files record_count file_size_in_bytes new_files
#>   <chr>          <dbl>        <dbl>        <dbl>              <dbl>     <dbl>
#> 1 NA                 6            0           18               3474         1
tbl <- icebergr_compact(tbl, dry_run = FALSE)
#> Wrote 6 files (3.5 kB) again, as 1 (622 bytes).
#> ℹ What was there before stays until its snapshots expire; see icebergr_expire_snapshots().
icebergr_files(tbl)$record_count
#> [1] 18

# The six files from before go with their snapshots.
tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time(), delete_files = TRUE)
#> Expired 6 snapshots and deleted 18 files (33.0 kB) that only they needed.
```
