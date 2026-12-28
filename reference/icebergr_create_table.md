# Create an Iceberg table

The table's schema is taken from `data`, so an existing data frame is
enough to define one. Iceberg field ids are assigned automatically,
since a data frame has no concept of them.

## Usage

``` r
icebergr_create_table(
  catalog,
  table,
  data,
  location = NULL,
  partition_by = NULL,
  sort_by = NULL,
  properties = NULL,
  types = NULL,
  required = NULL,
  doc = NULL,
  format_version = 2L
)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  The table's name, `"namespace.table"` or `c("namespace", "table")`.
  The namespace must already exist; see
  [`icebergr_create_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_namespace.md).

- data:

  A data frame whose columns define the schema. No rows are written;
  only the column names and types are used (see
  [`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
  to create and fill a table in one call). An Arrow schema is also
  accepted.

- location:

  Where to store the table. `NULL` lets the catalog decide, which is
  almost always what you want. A local path is expanded and made
  absolute first, since it is recorded in the table's metadata as
  written.

- partition_by:

  Partition fields, as a character vector of Iceberg transforms in the
  spelling Spark SQL uses: a bare column for identity, `"year(col)"`,
  `"month(col)"`, `"day(col)"`, `"hour(col)"`, `"bucket(n, col)"`,
  `"truncate(width, col)"` or `"void(col)"`. Each partition field is
  named as Java names it (`col_day`, `col_bucket`, ...) unless the
  element is named: `c(signup = "day(created_at)")`. Inside a transform,
  a column name that is not valid R goes in backticks:
  `` "day(`event-time`)" ``.

- sort_by:

  The table's sort order, as a character vector of columns, each
  optionally wrapped as `"desc(col)"` or `"asc(col)"`, with
  `nulls = "first"` or `"last"` inside to override the default (first
  for ascending, last for descending):
  `c("day", "desc(amount, nulls = 'first')")`.

- properties:

  A named character vector of table properties, such as
  `c("write.parquet.compression-codec" = "snappy")`.

- types:

  A named character vector of Iceberg types for columns whose type R
  cannot express, overriding what is inferred from `data`:
  `c(id = "uuid", amount = "decimal(38, 2)", hash = "fixed[16]")`.
  `variant`, `geometry`, `geography`, `unknown`, `timestamp_ns` and
  `timestamptz_ns` take `format_version = 3`. A field inside a column is
  named with the column: `"place.lat"` in a struct, `"tags.element"` in
  a list, `"scores.key"` and `"scores.value"` in a map.

- required:

  Names of columns, or of fields inside them, that may never be `NA`. An
  append with an `NA` there is refused before anything is written.

- doc:

  A named character vector of documentation for columns, or for fields
  inside them.

- format_version:

  The Iceberg table format version: `2` (the default), `1` for older
  readers, or `3` for defaults of columns, more types and rows that keep
  a number of their own.
  [`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md)
  says more, and upgrades a table later.

## Value

An `icebergr_table` handle for the new, empty table.

## Partitioning

A partitioned table stores rows with the same partition values together,
so a filter on the partition source column skips every other partition
without opening its files.
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
computes each row's partition values with the table's transforms; they
agree with the values Java, Spark and PyIceberg compute, including for
dates before 1970 and negative numbers, which the package's own tests
check against the Iceberg specification.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")

tbl <- icebergr_create_table(
  catalog, "db.events",
  data.frame(id = integer(), amount = double(), at = Sys.time()[0]),
  partition_by = c("day(at)", "bucket(8, id)"),
  sort_by = "at",
  types = c(amount = "decimal(12, 2)"),
  required = "id",
  properties = c("write.parquet.compression-codec" = "zstd")
)
icebergr_schema(tbl)
#> # A tibble: 3 × 8
#>   field_id name   type   required identifier doc   initial_default write_default
#>      <int> <chr>  <chr>  <lgl>    <lgl>      <chr> <chr>           <chr>        
#> 1        1 id     int    TRUE     FALSE      NA    NA              NA           
#> 2        2 amount decim… FALSE    FALSE      NA    NA              NA           
#> 3        3 at     times… FALSE    FALSE      NA    NA              NA           
icebergr_partitions(tbl)
#> # A tibble: 2 × 7
#>   spec_id field_id name      transform source_id source_name is_default
#>     <int>    <int> <chr>     <chr>         <int> <chr>       <lgl>     
#> 1       0     1000 at_day    day               3 at          TRUE      
#> 2       0     1001 id_bucket bucket[8]         1 id          TRUE      
```
