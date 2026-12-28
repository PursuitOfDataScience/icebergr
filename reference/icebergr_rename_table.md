# Rename a table

Rename a table

## Usage

``` r
icebergr_rename_table(catalog, from, to)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- from, to:

  The table's name now and then, each `"namespace.table"` or
  `c("namespace", "table")`. `to` may name a different namespace if the
  catalog allows moving tables between them.

## Value

`catalog`, invisibly.

## Details

A rename changes the catalog entry, not the files, so it is supported by
REST, Glue and `memory` catalogs. A `directory` catalog refuses: its
tables record their files by absolute path, so moving the directory
would break every one of those references.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
icebergr_create_table(catalog, "db.draft", data.frame(id = 1:3))
#> <icebergr_table>
#>   table:    db.draft
#>   location: /tmp/RtmpD820Ln/warehouse2ab03c889806/db/draft
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  1
#>     id <int>
icebergr_rename_table(catalog, "db.draft", "db.final")
icebergr_list_tables(catalog, "db")
#> [1] "final"
```
