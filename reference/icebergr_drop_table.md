# Drop a table from its catalog

Drop a table from its catalog

## Usage

``` r
icebergr_drop_table(catalog, table, purge = FALSE)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  The table's name, `"namespace.table"` or `c("namespace", "table")`.

- purge:

  Also delete the table's data and metadata files. Irreversible.

## Value

`catalog`, invisibly.

## Details

Without `purge`, the table is removed from the catalog and its files
stay where they are; a REST or Glue catalog decides for itself what else
to do. With `purge = TRUE`, every data, delete, manifest and metadata
file the table references is deleted. Data files are kept when the
table's `gc.enabled` property is `false`, which is how a table that
shares files with another says so.

A `memory` catalog only forgets the registration. A `directory` catalog
has no registration to forget, since the table is its directory, so it
needs `purge = TRUE`. It then also deletes the files that expired
snapshots and failed writes have left in the directory, and names
whatever is not Iceberg's and stays.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
icebergr_create_table(catalog, "db.scratch", data.frame(id = 1:3))
#> <icebergr_table>
#>   table:    db.scratch
#>   location: /tmp/Rtmp6PLn7Z/warehouse2b6e59dfc731/db/scratch
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  1
#>     id <int>
icebergr_drop_table(catalog, "db.scratch", purge = TRUE)
icebergr_table_exists(catalog, "db.scratch")
#> [1] FALSE
```
