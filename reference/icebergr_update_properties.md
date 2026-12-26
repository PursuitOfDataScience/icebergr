# Set and remove table properties

Table properties configure how engines write and maintain a table: the
Parquet codec, target file sizes, snapshot retention, commit retries,
and engine-specific settings.

## Usage

``` r
icebergr_update_properties(tbl, set = NULL, unset = NULL)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- set:

  A named character vector of properties to set. `TRUE`/`FALSE` and
  numbers are accepted and written the way Iceberg spells them.

- unset:

  A character vector of property names to remove.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

The keys Iceberg reserves for its own metadata, such as `format-version`
and `current-snapshot-id`, are refused; use
[`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md)
for the format version.

A property that icebergr does not act on is stored all the same, for the
engines that do, and a message says so once in a session.

`write.metadata.compression-codec = "gzip"` makes the metadata files of
a table with many snapshots or columns several times smaller. DuckDB has
to be told of them:
`iceberg_scan(path, metadata_compression_codec = 'gzip')`.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = integer()))

tbl <- icebergr_update_properties(tbl, set = c(
  "write.parquet.compression-codec" = "snappy",
  "history.expire.min-snapshots-to-keep" = "5"
))
icebergr_properties(tbl)
#> # A tibble: 2 × 2
#>   name                                 value 
#>   <chr>                                <chr> 
#> 1 history.expire.min-snapshots-to-keep 5     
#> 2 write.parquet.compression-codec      snappy
```
