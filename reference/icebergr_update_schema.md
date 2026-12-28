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
  identifier = NULL,
  default = NULL,
  required = NULL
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

- default:

  What columns hold where nobody says, as a named list with a single
  value for each: `list(status = "new", score = 0)`. It takes a table of
  format version 3; see
  [`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md).
  For a column of `add` it is what every row has that is in the table.
  For any column it is what rows get that are added from now on by data
  without that column. `NA` takes a default away.

- required:

  Names of columns of `add` that are never `NA`. The rows that are in
  the table need a value too, so each of them needs a `default`.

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

Added columns are optional unless they are `required`. A `default` is a
note in the table's metadata, so it costs nothing, however many rows
there are. What rows from before the column have stays what it was when
the default changes later, and an `NA` in the data stays `NA`.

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
#> # A tibble: 2 × 8
#>   field_id name    type  required identifier doc   initial_default write_default
#>      <int> <chr>   <chr> <lgl>    <lgl>      <chr> <chr>           <chr>        
#> 1        1 custom… long  FALSE    FALSE      Numb… NA              NA           
#> 2        3 score   doub… FALSE    FALSE      NA    NA              NA           
tbl <- icebergr_append(tbl, data.frame(customer = 3, score = 9.5))
icebergr_collect(tbl)
#> # A tibble: 3 × 2
#>   customer score
#>    <int64> <dbl>
#> 1        1  NA  
#> 2        2  NA  
#> 3        3   9.5

# A column that every row has a value in, those from before too.
tbl <- icebergr_upgrade_format(tbl, version = 3)
tbl <- icebergr_update_schema(
  tbl,
  add = data.frame(status = character()),
  required = "status",
  default = list(status = "new")
)
icebergr_collect(tbl)
#> # A tibble: 3 × 3
#>   customer score status
#>    <int64> <dbl> <chr> 
#> 1        1  NA   new   
#> 2        2  NA   new   
#> 3        3   9.5 new   
```
