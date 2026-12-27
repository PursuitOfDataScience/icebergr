# Replace rows of an Iceberg table

Takes rows out of a table and puts others in, in one commit. Which ones
go is up to you: every row, those that a condition is `TRUE` for, or the
partitions that the new rows are in.

## Usage

``` r
icebergr_overwrite(
  tbl,
  data,
  where = NULL,
  partitions = NULL,
  compression = NULL,
  properties = NULL,
  max_partitions = 1000L,
  evolve = FALSE,
  cast = c("exact", "lossy"),
  conflict = c("error", "retry"),
  branch = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- data:

  A data frame, or anything
  [`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html)
  accepts, such as an Arrow Table, a DuckDB result or another table's
  scan. A stream is written batch by batch, so it need not fit in
  memory. The rows of a data frame are put in the table's sort order,
  and those of a stream stay in their own.

- where:

  Which rows to replace: a condition on the table's columns, as in
  [`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md).
  Every row, unless this or `partitions` is given. The rows of `data`
  need not fit the condition.

- partitions:

  `"dynamic"` replaces each partition that `data` has rows for, whole,
  and leaves the others alone. That is what a job wants which computes a
  day again.

- compression:

  Parquet compression: `NULL` (the default) uses the table's
  `write.parquet.compression-codec` property, which is `"zstd"` unless
  the table says otherwise; or one of `"zstd"`, `"snappy"`, `"gzip"`,
  `"lz4"` and `"uncompressed"` for this append only.

- properties:

  Optional named character vector recorded in the new snapshot's
  summary, for provenance. Do not put credentials here: snapshot
  summaries are stored in table metadata and are readable by anyone who
  can read the table. The keys Iceberg writes into a summary itself,
  such as `"operation"` and `"added-records"`, are refused, since a
  value for one would corrupt the record of what the commit did.
  `engine-name` and `engine-version` are recorded as `"icebergr"` and
  the package version unless given here.

- max_partitions:

  The most partitions one append may write to, each of which holds an
  open file while the append runs. An append that would exceed it is
  refused before it commits, and its files are removed.

- evolve:

  Whether `data` may bring columns the table does not have. With `TRUE`,
  they join the table as optional columns, in the same commit as the
  rows. With `FALSE` (the default), an unknown column is an error.

- cast:

  What becomes of a value that the table's type cannot hold as it is:
  `"exact"` (the default) refuses the append, `"lossy"` cuts off what
  does not fit. See *Details*.

- conflict:

  What to do if another writer has changed the rows to replace, or added
  some, since `tbl` was opened. `"error"` (the default) changes nothing,
  and is an error of class `icebergr_concurrent_commit`. `"retry"` makes
  the change to the table as it is by then, as often as it takes, for
  half an hour at most or what the table's
  `commit.retry.total-timeout-ms` says. An Arrow stream can be read only
  once, so it needs `"error"`.

- branch:

  The branch to write to, by name, instead of the table's current state,
  which is the branch `main`. Rows there can be checked before anybody
  else sees them; see
  [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md).

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it: `tbl <- icebergr_overwrite(tbl, x)`.

What was done is said in a message of class `icebergr_rows_changed`. A
program finds the numbers in the condition's fields: `deleted`, `added`,
`files_rewritten` and `files_removed`.

## Details

The new rows are written as
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
writes them, with the same rules for columns and types. The old ones go
as with
[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md):
files that have rows to keep are written again, the snapshots before
still have the old rows, and what other writers do elsewhere in the
table is kept.

If `data` has no rows, the rows to replace are deleted and none are
added. With `partitions = "dynamic"` nothing changes then, since no
partition is named.

`partitions = "dynamic"` needs a table that is partitioned, and all
files of it to have the partitioning that it has now; see
[`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md).

## See also

[`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
with `mode = "overwrite"`, which creates the table if there is none.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
sales <- data.frame(day = as.Date("2026-12-01") + c(0, 0, 1), amount = c(10, 20, 30))
tbl <- icebergr_write(catalog, "shop.sales", sales, partition_by = "day")

# One day, computed again.
again <- data.frame(day = as.Date("2026-12-01"), amount = 31)
tbl <- icebergr_overwrite(tbl, again, partitions = "dynamic")
#> Replaced 2 rows with 1.
#> ℹ 1 file removed.
icebergr_collect(tbl)
#> # A tibble: 2 × 2
#>   day        amount
#>   <date>      <dbl>
#> 1 2026-12-02     30
#> 2 2026-12-01     31

# The rows that a condition is TRUE for.
tbl <- icebergr_overwrite(tbl, data.frame(day = as.Date("2026-12-02"), amount = 29),
  where = amount == 30
)
#> Replaced 1 row with 1.
#> ℹ 1 file removed.

# Everything.
tbl <- icebergr_overwrite(tbl, sales)
#> Replaced 2 rows with 3.
#> ℹ 2 files removed.
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>   day        amount
#>   <date>      <dbl>
#> 1 2026-12-02     30
#> 2 2026-12-01     10
#> 3 2026-12-01     20
```
