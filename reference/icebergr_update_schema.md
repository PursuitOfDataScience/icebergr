# Change a table's columns

Adds, drops, renames, widens, moves and documents columns, in one
commit. Iceberg tells columns apart by an id and not by name or
position, so no data file is written again: rows from before a column
was added have `NA` in it, and a renamed column keeps its values.

## Usage

``` r
icebergr_update_schema(
  tbl,
  add = NULL,
  drop = NULL,
  types = NULL,
  doc = NULL,
  parent = NULL,
  rename = NULL,
  move = NULL,
  optional = NULL,
  identifier = NULL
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

- types:

  A named character vector of Iceberg types. For a new column, any type,
  as in
  [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md).
  For a column that the table has, a wider one: an `int` can become a
  `long`, a `float` a `double`, and a `decimal` one with more digits and
  as many decimal places.

- doc:

  A named character vector of documentation. `NA` removes it.

- parent:

  The name of a struct column to add the new columns inside, rather than
  at the top level. A list or a map that holds structs works too.

- rename:

  A named character vector of columns to rename, as `c(new = "old")`,
  the way
  [`dplyr::rename()`](https://dplyr.tidyverse.org/reference/rename.html)
  takes them.

- move:

  A named character vector that says where to put columns: `"first"`,
  `"last"`, `"before:x"` or `"after:x"`, as in
  `c(id = "first", note = "after:id")`. They are moved in this order.

- optional:

  Names of `required` columns that may have `NA` from now on.

- identifier:

  Names of the columns that together identify a row, instead of the ones
  that do now, or [`character()`](https://rdrr.io/r/base/character.html)
  for none. They have to be `required`, and floating-point numbers
  cannot be among them. Iceberg records them and leaves it to writers to
  keep them unique.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Dropping and renaming come first and go by the names that the columns
have now, so two columns can swap their names. New columns come next.
Everything else goes by the names that the columns have after that.

A field inside a column has the name of the column in front of its own:
`"place.lat"` in a struct, `"tags.element"` in a list, `"scores.value"`
in a map. In `rename`, the new name can be given with it or without:
`c("place.latitude" = "place.lat")`.

Added columns are optional. A required column would need a value for
every row already in the table, which Iceberg allows only through
initial defaults in format version 3.

A column that the table is partitioned or sorted by, or that identifies
its rows, can be dropped once it is not: see
[`icebergr_update_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_partitions.md),
[`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md)
and `identifier`.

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
tbl <- icebergr_write(catalog, "db.events", data.frame(cust = 1:2, legacy = c("a", "b")))

tbl <- icebergr_update_schema(
  tbl,
  add = data.frame(score = double()),
  drop = "legacy",
  rename = c(customer = "cust"),
  types = c(customer = "long"),
  doc = c(customer = "Number in the shop's register")
)
icebergr_schema(tbl)
#> # A tibble: 2 × 6
#>   field_id name     type   required identifier doc                          
#>      <int> <chr>    <chr>  <lgl>    <lgl>      <chr>                        
#> 1        1 customer long   FALSE    FALSE      Number in the shop's register
#> 2        3 score    double FALSE    FALSE      NA                           
tbl <- icebergr_append(tbl, data.frame(customer = 3, score = 9.5))
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>   customer score
#>    <int64> <dbl>
#> 1        1  NA  
#> 2        2  NA  
#> 3        3   9.5
```
