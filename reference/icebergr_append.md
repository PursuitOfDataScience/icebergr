# Append rows to an Iceberg table

Writes `data` as one or more new Parquet data files and commits a new
snapshot. Nothing already in the table is rewritten or removed.

## Usage

``` r
icebergr_append(
  tbl,
  data,
  compression = NULL,
  properties = NULL,
  max_partitions = 1000L,
  evolve = FALSE,
  cast = c("exact", "lossy"),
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

- branch:

  The branch to write to, by name, instead of the table's current state,
  which is the branch `main`. Rows there can be checked before anybody
  else sees them; see
  [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md).

## Value

An updated `icebergr_table` handle that sees the new snapshot. The
handle passed in is unchanged, so reassign it:
`tbl <- icebergr_append(tbl, x)`.

## Details

Columns are matched to the table by *name*, not position, so column
order in `data` does not matter. Types are cast where they differ from
the table's, and a value that the table's type cannot hold as it is, is
an error that names its column and row: 1.5 in an `int` column, 1.239 in
a `decimal(9, 2)` one, a time of day in a `date` one, 2 in a `boolean`
one. Two roundings are not a loss: a double in a `float` column, which
is what that type means, and what arithmetic leaves behind, so that
`0.1 + 0.2` is 0.3 in a `decimal` column. A column the table does not
have is an error rather than being dropped silently.

`cast = "lossy"` cuts off what does not fit instead. A number loses its
fraction, or is rounded to the places of its `decimal` column; a time
loses its time of day; any number but zero is `TRUE`. A value outside
the range of its type is still an error, and so is text that does not
say what the column holds.

A partitioned table gets each row's partition values computed with the
table's transforms, and one set of files per partition.

The table's own `write.*` properties govern the files: the Parquet
codec, row-group and page sizes, the target file size, and
`write.data.path` and `write.object-storage.enabled` for where they go.
They are the settings every other engine writing the table uses.

Appending zero rows is a no-op: it warns, and returns the table
unchanged rather than committing an empty snapshot that records that
nothing happened.

A failed append leaves nothing behind. Every check that can be made
before writing is made then; a failure part way, such as a value in a
later batch that does not fit its column or a commit another writer won,
removes the data files the append had written. Ctrl-C does the same. The
one exception is a commit whose outcome the catalog cannot tell; see
[icebergr_errors](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md).

## Several writers at once

A REST catalog's server and a `directory` catalog both commit
atomically: of two appends racing for the same version, one wins and the
other is retried on top of it, so every row lands. A `memory` catalog
lives inside one R process, so two processes appending through their own
`memory` catalogs cannot see each other's commits. icebergr checks the
table's metadata directory before and after committing and stops with an
error when another writer got there first, but cannot close that window
completely: give parallel jobs on a shared filesystem a `directory`
catalog.

A table registered with
[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
on a `memory` or `glue` catalog must also have been registered from a
metadata file named the way Iceberg names them,
`<version>-<uuid>.metadata.json`, inside the table's own `metadata`
directory, because those catalogs write the next one beside it and
derive its name from that one. A renamed, moved or hand-made one reads
fine and is refused here, before anything is written.

## See also

[`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
to update rows by their key,
[`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
to replace rows and
[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md)
to delete them.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")

events <- data.frame(id = 1:3, amount = c(1.5, 2.5, 3.5))
tbl <- icebergr_create_table(catalog, "db.events", events)
tbl <- icebergr_append(tbl, events)
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>      id amount
#>   <int>  <dbl>
#> 1     1    1.5
#> 2     2    2.5
#> 3     3    3.5

# New columns join the table as optional ones.
tbl <- icebergr_append(tbl, data.frame(id = 4L, amount = 4.5, note = "late"), evolve = TRUE)
icebergr_schema(tbl)
#> # A tibble: 3 × 8
#>   field_id name   type   required identifier doc   initial_default write_default
#>      <int> <chr>  <chr>  <lgl>    <lgl>      <chr> <chr>           <chr>        
#> 1        1 id     int    FALSE    FALSE      NA    NA              NA           
#> 2        2 amount double FALSE    FALSE      NA    NA              NA           
#> 3        3 note   string FALSE    FALSE      NA    NA              NA           
```
