# Upgrade a table's format version

Iceberg has three versions of its table format. A later one can hold
more, and is read by fewer engines. This is a change of the table's
metadata only, and there is no way back.

## Usage

``` r
icebergr_upgrade_format(tbl, version = 2L)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- version:

  The format version to upgrade to, `2` (the default) or `3`.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

**Version 2** is what every current engine reads, and what new tables
have. Rows can be deleted from it with delete files, as other engines
do.

**Version 3** gives each row a number that it keeps for as long as it is
in the table, also when an update or a compaction moves it to another
file. `select = c("id", "_row_id", "_last_updated_sequence_number")` in
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
reads it, and with it the number of the commit that last changed the
row. Rows that were there before the upgrade get theirs with the next
commit that adds or removes rows.

In version 3 columns can have a default; see
[`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md).
It also has types for values of any shape (`variant`), for places
(`geometry` and `geography`), for times to the nanosecond
(`timestamp_ns` and `timestamptz_ns`), and for a column that has no
values yet (`unknown`); see
[`vignette("types", package = "icebergr")`](https://pursuitofdatascience.github.io/icebergr/articles/types.md).

Make sure first that whatever else reads the table knows version 3.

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
#>   location: /tmp/RtmpccYSTJ/warehouse2a743e9ac68e/db/old
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  1
#>     id <int>
```
