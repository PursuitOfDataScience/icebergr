# Upgrade a table's format version

Moves a format version 1 table to version 2, which every current engine
reads and which row-level deletes and sequence numbers need.

## Usage

``` r
icebergr_upgrade_format(tbl, version = 2L)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- version:

  The format version to upgrade to. Only `2` is supported:
  `iceberg-rust` cannot write version 3 tables yet, and a downgrade is
  not an Iceberg operation.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(catalog, "db.old", data.frame(id = 1L), format_version = 1)
tbl <- icebergr_upgrade_format(tbl, 2)
tbl
#> <icebergr_table>
#>   table:    db.old
#>   location: /tmp/RtmpD820Ln/warehouse2ab05f446bad/db/old
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  1
#>     id <int>
```
