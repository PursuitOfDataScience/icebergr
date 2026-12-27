# Update rows by their key, and add new ones

For each row of `data`, the row of the table that has the same key makes
way for it. If there is none, the row is added. All of that is one
commit.

## Usage

``` r
icebergr_upsert(
  tbl,
  data,
  by = NULL,
  update = TRUE,
  insert = TRUE,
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

- by:

  The columns of the key, which tells rows apart: `"id"`, or
  `c("site", "day")`. The table's identifier columns unless given;
  [`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
  shows whether it has any, and
  [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
  sets them.

- update, insert:

  Whether to replace the rows whose key the table has, and to add those
  whose key it does not have. With one of them `FALSE`, such rows of
  `data` are left out.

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
so reassign it: `tbl <- icebergr_upsert(tbl, x, by = "id")`.

What was done is said in a message of class `icebergr_rows_changed`. A
program finds the numbers in the condition's fields: `added`, `updated`,
`unchanged`, `left_out`, `deleted`, `files_rewritten` and
`files_removed`.

## Details

A row that the table has exactly as it is in `data` is left alone. So
the same call made again changes nothing, and a job that failed can
simply be run once more.

`data` needs the columns of the key, and may lack others. Those keep
their value in the rows that are updated, and are `NA` in the ones that
are added. So a data frame with the key and one more column, and
`insert = FALSE`, changes that column alone.

Every row of `data` needs a value in the key's columns, and no two rows
may have the same key. If several rows of the table have it, the one
from `data` takes the place of them all, for which it needs every
column.

`data` is kept in memory while the table is searched. Only files that
may have one of the keys, by the smallest and largest values recorded
for them, are read, and only those with rows that change are written
again. So this is quickest if the table is partitioned or sorted by a
column of the key.

The snapshots before still have the old rows; see
[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md).

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
tbl <- icebergr_write(catalog, "shop.stock", data.frame(item = c("pen", "ink"), n = c(5L, 2L)))

delivery <- data.frame(item = c("ink", "nib"), n = c(9L, 40L))
tbl <- icebergr_upsert(tbl, delivery, by = "item")
#> Added 1 row and updated 1.
#> ℹ 1 file written again.
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>   item      n
#>   <chr> <int>
#> 1 ink       9
#> 2 nib      40
#> 3 pen       5
tbl <- icebergr_upsert(tbl, delivery, by = "item")
#> Nothing to change.
#> ℹ The table already has 2 rows of `data`.

# A new column, for the rows that it is known for.
places <- data.frame(item = c("pen", "ink"), shelf = c("A1", "B7"))
tbl <- icebergr_upsert(tbl, places, by = "item", evolve = TRUE)
#> Updated 2 rows.
#> ℹ 1 file written again, 1 file removed.
icebergr_collect(tbl)
#> # A tibble: 3 × 3
#>   item      n shelf
#>   <chr> <int> <chr>
#> 1 pen       5 A1   
#> 2 ink       9 B7   
#> 3 nib      40 NA   
```
