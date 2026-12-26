# Add and drop columns

Evolves the table's schema in one commit. Iceberg tracks columns by id,
not by name or position, so existing data files need no rewriting: rows
written before a column was added read it as `NA`, and a dropped column
simply stops being read.

## Usage

``` r
icebergr_update_schema(
  tbl,
  add = NULL,
  drop = NULL,
  types = NULL,
  doc = NULL,
  parent = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- add:

  A data frame whose columns are the columns to add; only their names
  and types are used, exactly as
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
  uses them. A zero-row data frame is the usual way to say it:
  `data.frame(score = double())`.

- drop:

  A character vector of column names to drop.

- types, doc:

  Iceberg types and documentation for the added columns, as in
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md).

- parent:

  The name of a struct column to add the new columns inside, rather than
  at the top level.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Added columns are optional. A required column would need a value for
every row already in the table, which Iceberg allows only through
initial defaults in format version 3.

Renaming a column, widening its type and reordering columns are also
schema changes Iceberg supports, but `iceberg-rust`'s schema action adds
and drops only; tables another engine changed that way read normally.

A read of the table as it is now uses its current columns, so an added
column is there at once, `NA` in every row written before it. A read of
an older snapshot shows the columns the table had then; see
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:2, legacy = c("a", "b")))

tbl <- icebergr_update_schema(tbl, add = data.frame(score = double()), drop = "legacy")
icebergr_schema(tbl)
#> # A tibble: 2 × 5
#>   field_id name  type   required doc  
#>      <int> <chr> <chr>  <lgl>    <chr>
#> 1        1 id    int    FALSE    NA   
#> 2        3 score double FALSE    NA   
tbl <- icebergr_append(tbl, data.frame(id = 3L, score = 9.5))
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>      id score
#>   <int> <dbl>
#> 1     1  NA  
#> 2     2  NA  
#> 3     3   9.5
```
