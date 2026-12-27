# Create a table, append to one, or both

One call for the common case of "put this data frame in that table": the
table is created from `data` when it does not exist, and `data` is
appended.

## Usage

``` r
icebergr_write(
  catalog,
  table,
  data,
  mode = c("auto", "create", "append"),
  ...,
  compression = NULL,
  snapshot_properties = NULL,
  evolve = FALSE,
  cast = c("exact", "lossy")
)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  A table identifier, `"namespace.table"`. A missing namespace is
  created.

- data:

  The rows to write: a data frame, or anything
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  accepts.

- mode:

  `"auto"` (the default) creates the table when it does not exist and
  appends either way; `"create"` requires that it does not exist yet;
  `"append"` requires that it does.

- ...:

  Passed to
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
  when the table is created: `partition_by`, `sort_by`, `properties`,
  `types`, `required`, `doc`, `format_version` and `location`. Ignored,
  with a warning, when it already exists.

- compression, snapshot_properties, evolve, cast:

  Passed to
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  as `compression`, `properties`, `evolve` and `cast`.

## Value

An `icebergr_table` handle that sees the new rows.

## Details

Creating the table and adding the rows are two commits. If the rows
cannot be added, the table is dropped again, so that a failed call
leaves no empty table. It stays only if nobody can say whether they were
added; see
[icebergr_errors](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md).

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
```
