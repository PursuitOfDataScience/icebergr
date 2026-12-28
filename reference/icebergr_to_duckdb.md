# Hand a table to DuckDB

Copies what a scan returns into a table of a DuckDB connection, where
SQL and all of dplyr's verbs work on it. The rows do not pass through R,
so there may be more of them than fit into its memory, and every column
keeps its exact type.

## Usage

``` r
icebergr_to_duckdb(x, con, name, ..., temporary = TRUE, overwrite = FALSE)
```

## Arguments

- x:

  An `icebergr_scan` from
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  or dplyr's verbs, or an `icebergr_table`.

- con:

  A connection to DuckDB, from `DBI::dbConnect(duckdb::duckdb())`.

- name:

  The name of the table in DuckDB. For one in another schema, a
  [`DBI::Id()`](https://dbi.r-dbi.org/reference/Id.html) and
  `temporary = FALSE`.

- ...:

  Nothing else, so that a mistyped argument is an error.

- temporary:

  Whether the table is gone once the connection is closed. `FALSE` keeps
  it in the database.

- overwrite:

  Whether to replace a table of this name. The old one is there until
  every row of the new one has arrived. A temporary table replaces only
  a temporary one.

## Value

`name`, invisibly.

## What this is for

DuckDB sorts, joins and aggregates more than fits into memory. icebergr
brings the table to it: from any of its catalogs, with that catalog's
credentials, as of any snapshot, and only the rows and columns that the
scan is about. So filter and select first, and let DuckDB do the rest.

What DuckDB has is a copy of the snapshot that was read. A later change
of the Iceberg table does not reach it; `overwrite = TRUE` reads again.

While they are copied, the rows pass through files in
[`tempdir()`](https://rdrr.io/r/base/tempfile.html), which take 256 MB
of disk space at most.

## And back

[`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md),
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
and the other functions that change a table take the result of a query
as it comes from DuckDB, without a data frame in between:

    icebergr_append(tbl, DBI::dbGetQueryArrow(con, "SELECT * FROM events WHERE amount > 0"))

For a dplyr pipeline on a table of DuckDB, the query is
`dbplyr::sql_render(pipeline)`.

Use duckdb 2.0.0 or later for this: with it, lists, maps, variants and
geometries come as they are.

## DuckDB's own extension for Iceberg

DuckDB can read an Iceberg table where it is, with
`SELECT * FROM iceberg_scan('<metadata file>')`, and
`tbl$metadata_location` names the file. That suits a query over a whole
table, which then need not be copied. The extension is downloaded from
the internet when it is first used, and it needs credentials of its own.

## See also

[icebergr_dplyr](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_dplyr.md)
for the verbs that need no DuckDB, and
[nanoarrow::as_nanoarrow_array_stream()](https://pursuitofdatascience.github.io/icebergr/reference/as_nanoarrow_array_stream.icebergr_scan.md)
for everything else that reads Arrow.

## Examples

``` r
tbl <- icebergr_example_table(rows = 100)
con <- DBI::dbConnect(duckdb::duckdb())
#> duckdb keeps downloaded extensions and secrets in a temporary directory:
#> ℹ /tmp/Rtmp6PLn7Z/duckdb
#> This is removed when the R session ends.
#> • Extensions are re-downloaded each session.
#> • Secrets are lost.
#> ℹ Run duckdb(shared_home = TRUE) (or create ~/.duckdb) to keep them (suitable for most users).
#> ℹ Run duckdb(shared_home = FALSE) to accept the temporary directory (and silence this message).
#> ℹ See ?duckdb_storage for details and alternatives.

icebergr_to_duckdb(icebergr_scan(tbl, filter = id > 1000), con, "events")
DBI::dbGetQuery(con, "
  SELECT event, count(*) AS n, median(amount) AS typical
  FROM events GROUP BY event ORDER BY n DESC
")
#>      event  n typical
#> 1 purchase 50 747.475
#> 2   refund 50 752.525

DBI::dbDisconnect(con)
```
