# A scan as an Arrow array stream

Hands a scan, or a whole table, to anything that reads an Arrow C
stream: the arrow package, polars, or nanoarrow itself. Batches flow
straight from Iceberg to the consumer without becoming an R data frame,
so a table larger than memory can be processed by a consumer that
streams. For DuckDB,
[`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md)
needs no other package.

## Usage

``` r
# S3 method for class 'icebergr_scan'
as_nanoarrow_array_stream(x, ..., schema = NULL)

# S3 method for class 'icebergr_table'
as_nanoarrow_array_stream(x, ..., schema = NULL)
```

## Arguments

- x:

  An `icebergr_scan` from
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md),
  or an `icebergr_table`.

- ...:

  Unused.

- schema:

  Unused; the stream's schema is the table's.

## Value

A `nanoarrow_array_stream`.

## Details

The stream carries Iceberg's own Arrow types: a `uuid` column stays
`fixed_size_binary(16)`, which Arrow reads natively and nanoarrow's R
conversion does not.
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
converts it for R.

If R evaluates a part of the scan's filter (see `unsupported` in
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)),
all of the rows are read before this returns, and are held in memory.

To look at one batch after the other in R itself, use
[`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
with `as = "arrow"`. R does not know how large a batch is, and a loop
over `stream$get_next()` would keep many that it has no more use for.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
stream <- nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl, filter = id > 1000))
stream$get_schema()
#> <nanoarrow_schema struct>
#>  $ format    : chr "+s"
#>  $ name      : NULL
#>  $ metadata  : list()
#>  $ flags     : int 0
#>  $ children  :List of 5
#>   ..$ id         :<nanoarrow_schema int32>
#>   .. ..$ format    : chr "i"
#>   .. ..$ name      : chr "id"
#>   .. ..$ metadata  :List of 1
#>   .. .. ..$ PARQUET:field_id: chr "1"
#>   .. ..$ flags     : int 2
#>   .. ..$ children  : list()
#>   .. ..$ dictionary: NULL
#>   ..$ event      :<nanoarrow_schema string>
#>   .. ..$ format    : chr "u"
#>   .. ..$ name      : chr "event"
#>   .. ..$ metadata  :List of 1
#>   .. .. ..$ PARQUET:field_id: chr "2"
#>   .. ..$ flags     : int 2
#>   .. ..$ children  : list()
#>   .. ..$ dictionary: NULL
#>   ..$ amount     :<nanoarrow_schema double>
#>   .. ..$ format    : chr "g"
#>   .. ..$ name      : chr "amount"
#>   .. ..$ metadata  :List of 1
#>   .. .. ..$ PARQUET:field_id: chr "3"
#>   .. ..$ flags     : int 2
#>   .. ..$ children  : list()
#>   .. ..$ dictionary: NULL
#>   ..$ day        :<nanoarrow_schema date32>
#>   .. ..$ format    : chr "tdD"
#>   .. ..$ name      : chr "day"
#>   .. ..$ metadata  :List of 1
#>   .. .. ..$ PARQUET:field_id: chr "4"
#>   .. ..$ flags     : int 2
#>   .. ..$ children  : list()
#>   .. ..$ dictionary: NULL
#>   ..$ recorded_at:<nanoarrow_schema timestamp('us', '+00:00')>
#>   .. ..$ format    : chr "tsu:+00:00"
#>   .. ..$ name      : chr "recorded_at"
#>   .. ..$ metadata  :List of 1
#>   .. .. ..$ PARQUET:field_id: chr "5"
#>   .. ..$ flags     : int 2
#>   .. ..$ children  : list()
#>   .. ..$ dictionary: NULL
#>  $ dictionary: NULL

if (FALSE) { # \dontrun{
# Into arrow, without a detour through a data frame
arrow::as_arrow_table(stream)
} # }
```
