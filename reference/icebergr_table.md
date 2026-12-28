# Open an Iceberg table

Open an Iceberg table

## Usage

``` r
icebergr_table(catalog, table)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  The table's name with its namespace, `"namespace.table"`, or
  `"a.b.table"` in a nested namespace. A name that has a dot in it is
  given with each level by itself: `c("db", "daily.v2")`.

## Value

An `icebergr_table` handle.

## Details

The handle is a snapshot of the table's metadata at the moment it was
opened. Appending with
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
returns an updated handle rather than mutating this one, so a handle
always reads a consistent view.

## A table as a data frame that has not been read

`names(tbl)`, `dim(tbl)` and `str(tbl)` say what a table has, without
reading it. `nrow(tbl)` is `NA` for a table with delete files, whose
rows have to be read to be counted, as
[`icebergr_count()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_count.md)
does.

`tbl$amount` and `tbl[["amount"]]` read one column, and `head(tbl)` is a
scan of the first rows. Whatever else R does with a data frame needs the
rows: read those that you need with
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
and
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md).
Functions that take anything
[`as.data.frame()`](https://rdrr.io/r/base/as.data.frame.html) can
convert, such as `lm(amount ~ day, data = tbl)`, read the whole table.
For dplyr's verbs see
[icebergr_dplyr](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_dplyr.md).

## Examples

``` r
# A local warehouse, so this runs offline.
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
icebergr_create_table(catalog, "db.events", data.frame(id = integer()))
#> <icebergr_table>
#>   table:    db.events
#>   location: /tmp/RtmpIz4YYf/warehouse2ac778e80661/db/events
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  1
#>     id <int>

tbl <- icebergr_table(catalog, "db.events")
icebergr_schema(tbl)
#> # A tibble: 1 × 8
#>   field_id name  type  required identifier doc   initial_default write_default
#>      <int> <chr> <chr> <lgl>    <lgl>      <chr> <chr>           <chr>        
#> 1        1 id    int   FALSE    FALSE      NA    NA              NA           

if (FALSE) { # \dontrun{
# The same call against a REST catalog, which needs a server.
catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
tbl <- icebergr_table(catalog, "db.events")
} # }
```
