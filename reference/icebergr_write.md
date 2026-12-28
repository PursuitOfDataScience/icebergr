# Write rows to a table, creating it if there is none

One call for the common case of "put this data frame in that table": the
table is created from `data` when it does not exist, and `data` is
appended.

## Usage

``` r
icebergr_write(
  catalog,
  table,
  data,
  mode = c("auto", "create", "append", "overwrite"),
  ...,
  compression = NULL,
  snapshot_properties = NULL,
  max_partitions = 1000L,
  evolve = FALSE,
  cast = c("exact", "lossy")
)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  The table's name, `"namespace.table"` or `c("namespace", "table")`. A
  missing namespace is created.

- data:

  The rows to write: a data frame, or anything
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  accepts.

- mode:

  `"auto"` (the default) creates the table when it does not exist and
  appends either way; `"create"` requires that it does not exist yet;
  `"append"` requires that it does; `"overwrite"` creates it as well,
  and replaces every row of a table that exists, as
  [`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
  does.

- ...:

  Passed to
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
  when the table is created: `partition_by`, `sort_by`, `properties`,
  `types`, `required`, `doc`, `format_version` and `location`. Ignored,
  with a warning, when it already exists.

- compression, snapshot_properties, max_partitions, evolve, cast:

  Passed to
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  or
  [`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
  as `compression`, `properties`, `max_partitions`, `evolve` and `cast`.

## Value

An `icebergr_table` handle that sees the new rows.

## Details

Creating the table and adding the rows are two commits. If the rows
cannot be added, the table is dropped again, so that a failed call
leaves no empty table. It stays only if nobody can say whether they were
added; see
[icebergr_errors](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md).

`mode = "overwrite"` leaves the table with the rows of `data` and no
others, also if another writer adds some while it runs. The snapshots
before still have the old ones.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)

tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3, day = Sys.Date()),
  partition_by = "day"
)
tbl <- icebergr_write(catalog, "db.events", data.frame(id = 4:5, day = Sys.Date()))
icebergr_count(tbl)
#> [1] 5

tbl <- icebergr_write(catalog, "db.events", data.frame(id = 6L, day = Sys.Date()),
  mode = "overwrite"
)
#> Replaced 5 rows with 1.
#> ℹ 2 files removed.
icebergr_count(tbl)
#> [1] 1
```
