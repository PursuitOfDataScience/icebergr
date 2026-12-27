# Scan an Iceberg table

Describes a read without performing it. Pass the result to
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
or [`as.data.frame()`](https://rdrr.io/r/base/as.data.frame.html) to
materialise it.

## Usage

``` r
icebergr_scan(
  tbl,
  filter = NULL,
  select = NULL,
  limit = NULL,
  snapshot_id = NULL,
  as_of = NULL,
  ref = NULL,
  batch_size = NULL,
  case_sensitive = TRUE,
  concurrency = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- filter:

  An unquoted R expression, pushed down to Iceberg. See *Pushdown* below
  for what can be expressed.

- select:

  Character vector of columns to read. `NULL` reads all of them.

- limit:

  Maximum number of rows to return, or `NULL` for no limit. See
  *Pushdown* for an important caveat.

- snapshot_id:

  Read this snapshot instead of the current one. A character id from
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md).

- as_of:

  Read the table as it was at this time, a `POSIXct` or `Date`. Resolved
  against the table's snapshot log to the snapshot that was current at
  that moment, so a snapshot a rollback abandoned, or one that only ever
  existed on another branch, is not selected even though it carries a
  matching timestamp. Cannot be combined with `snapshot_id`. With `ref`,
  resolved along that branch's own history instead.

- ref:

  Read a branch or tag rather than the table's current state, by name;
  see
  [`icebergr_refs()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_refs.md).
  Cannot be combined with `snapshot_id`.

- batch_size:

  The most rows that an Arrow batch has, at least 1. `NULL` chooses:
  8,192, or 1,024 for a table whose rows are large. Affects speed and
  memory use, not results.

- case_sensitive:

  Whether column names in `filter` and `select` are matched
  case-sensitively. When `FALSE`, each name is resolved to the table's
  own spelling before the scan is planned, so `select = "ID"` reads the
  column the table calls `id`.

  An exact match always wins. Iceberg column names are case-sensitive,
  so a table may hold both `id` and `ID`; asking for `ID` reads `ID`,
  not whichever the two happen to be ordered. A name that matches no
  column exactly and more than one case-insensitively is ambiguous, and
  is an error rather than a silent choice between them.

- concurrency:

  How many manifests and data files to read at the same time, or `NULL`
  for the default: a manifest for each CPU core, and eight files. More
  of them help where a request takes long and there are many small
  files. It affects speed, not results. How many threads decode what has
  been read is for `ICEBERGR_WORKER_THREADS` to say; see
  [`vignette("catalog-configuration", package = "icebergr")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md).

## Value

An `icebergr_scan` object. Materialise it with
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md),
process it batch by batch with
[`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md),
or hand it to Arrow, DuckDB or anything else that reads an Arrow stream
with
[`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html).
If dplyr is installed, its
[`filter()`](https://rdrr.io/r/stats/filter.html), `select()`,
`slice_head()`, `pull()`, `count()` and `collect()` work on a scan, and
on a table, lazily.

## Pushdown

`filter` and `select` are pushed down into scan planning, which is the
whole performance argument for Iceberg over reading raw Parquet:
manifests carry per-file statistics, so entire files and row groups are
skipped before any bytes are read. Inspect the effect with
[`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md).

`limit` is pushed down as well: no more files are opened than it takes
to have so many rows, and of each only the pages with its first rows are
read. With a `filter`, files are read until enough rows have matched.
Whatever reads the scan gets that many rows, another table's
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
and an Arrow stream included.

Filters may use `==`, `!=`, `<`, `<=`, `>`, `>=`, `&`, `|`, `!`, `%in%`,
[`is.na()`](https://rdrr.io/r/base/NA.html),
[`is.nan()`](https://rdrr.io/r/base/is.finite.html) and
[`startsWith()`](https://rdrr.io/r/base/startsWith.html), and a boolean
column on its own (`filter = active` or `!active`). A bare name is read
as a column when the table has a column of that name, and otherwise
evaluated in the calling environment, so `filter = year == target` works
with a local `target`. That holds wherever the name appears: an Iceberg
predicate compares a column with a value, so a filter naming a column on
both sides, such as `a > b`, is refused rather than reading `b` from the
calling environment. Anything more elaborate should be applied in R
after collecting.

The rlang pronouns make the choice explicit: `.data$year` is always the
column and `.env$year` always the local variable, so a variable may
share a column's name. `!!` injects a value or a whole expression built
elsewhere, and `.data[[name]]` takes a column name held in a string,
which is how a function wrapping `icebergr_scan()` passes one through.
As in dplyr, `!!x` is always injection; write a double negation as
`!(!x)`.

A filter keeps the rows R's own evaluation of it would keep, `NA` and
`NaN` included, although Iceberg's rules for them differ: no comparison
matches a `NaN`, [`is.na()`](https://rdrr.io/r/base/NA.html) is `TRUE`
for one, `x == 0` matches `-0` as well as `0`, and `!(x %in% c(1, 2))`
keeps the rows where `x` is `NA`, since `%in%` is never `NA` in R. A
value that the column's type cannot hold is compared as R does it:
`id < 2.5` and `id < Inf` work on an `int` column, and `id == 2.5`
matches nothing. The exception is an ordering comparison between
strings, which follows Iceberg's byte order; that agrees with R only in
the C locale.

[`startsWith()`](https://rdrr.io/r/base/startsWith.html) is pushed down
only against a `string` column, since Iceberg defines a prefix
comparison for no other type.

## Metadata columns

`select` may also name Iceberg's metadata columns, which are not part of
the table's schema: `_file` (the data file each row came from), `_pos`
(its position in that file), `_spec_id` (the partition spec it was
written under) and `_partition` (its partition values, as a struct).
They are matched exactly, whatever `case_sensitive` says, and a table
column of the same name wins.

## Column names and time travel

Iceberg records a schema per snapshot, and a read of the past has the
schema of the snapshot it reads: the one named by `snapshot_id`, or the
one `as_of` or a tag resolves to. `filter` and `select` are resolved
against that schema. A column that has since been renamed or dropped is
therefore still nameable as of a snapshot that had it, and one added
afterwards is refused for a snapshot that did not.
[`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
takes the same `snapshot_id` and reports what those columns are.

A read of the current state, or of a branch, has the table's current
schema. So a column added by `ALTER TABLE ... ADD COLUMN` in another
engine is there at once, `NA` in every row written before it.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)

# Projection and predicate pushdown
scan <- icebergr_scan(tbl, filter = id > 1000 & amount > 900, select = c("id", "amount"))
scan
#> <icebergr_scan>
#>   table:    db.events
#>   select:   id, amount
#>   filter:   id > 1000 & amount > 900 (pushed down)
#>   Use icebergr_collect() to read it.
icebergr_collect(scan)
#> # A tibble: 2 × 2
#>      id amount
#>   <int>  <dbl>
#> 1  1009   944.
#> 2  1010  1000 

# A local variable is usable in a filter: a bare name is read as a column
# only when the table has one of that name.
cutoff <- 1005
icebergr_collect(icebergr_scan(tbl, filter = id > cutoff, select = "id"))
#> # A tibble: 5 × 1
#>      id
#>   <int>
#> 1  1006
#> 2  1007
#> 3  1008
#> 4  1009
#> 5  1010

# The pronouns say which is meant when a local variable shares a column's
# name, and !! injects a value.
id <- 1005
icebergr_collect(icebergr_scan(tbl, filter = .data$id > .env$id, select = "id"))
#> # A tibble: 5 × 1
#>      id
#>   <int>
#> 1  1006
#> 2  1007
#> 3  1008
#> 4  1009
#> 5  1010
icebergr_collect(icebergr_scan(tbl, filter = id > !!id, select = "id"))
#> # A tibble: 5 × 1
#>      id
#>   <int>
#> 1  1006
#> 2  1007
#> 3  1008
#> 4  1009
#> 5  1010

# Which file each row came from
icebergr_collect(icebergr_scan(tbl, select = c("id", "_file"), limit = 3))
#> # A tibble: 3 × 2
#>      id `_file`                                                                 
#>   <int> <chr>                                                                   
#> 1     1 /tmp/RtmpAKEe7l/icebergr-warehouse28f0678a7e38/db/events/data/icebergr-…
#> 2     2 /tmp/RtmpAKEe7l/icebergr-warehouse28f0678a7e38/db/events/data/icebergr-…
#> 3     3 /tmp/RtmpAKEe7l/icebergr-warehouse28f0678a7e38/db/events/data/icebergr-…

# Time travel, to the state before the second append
history <- icebergr_snapshots(tbl)
nrow(icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]])))
#> [1] 10
nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[1]])))
#> [1] 10
```
