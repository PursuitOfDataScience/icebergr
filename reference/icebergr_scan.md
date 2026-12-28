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
  concurrency = NULL,
  after = NULL,
  unsupported = getOption("icebergr.unsupported", "error")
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

  Character vector of columns to read. `NULL` reads all of them. An
  element with a name gives its column that name in the result:
  `c("id", when = "recorded_at")`.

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

- after:

  Read only the rows that were appended after this snapshot, a character
  id as for `snapshot_id`. `NULL` reads all of them. See *Reading only
  what is new*.

- unsupported:

  What to do with a condition of `filter` that Iceberg cannot evaluate,
  such as `nchar(name) > 3`: `"error"`, or `"local"` to have R evaluate
  it on the rows that are read. See *Conditions that R evaluates*.
  `options(icebergr.unsupported = "local")` changes the default for a
  session.

## Value

An `icebergr_scan` object. Materialise it with
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md),
process it batch by batch with
[`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md),
hand it to DuckDB with
[`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md),
or to anything else that reads an Arrow stream with
[`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html).
dplyr's verbs work on a scan, and on a table; see
[icebergr_dplyr](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_dplyr.md).

A scan looks like a data frame that has not been read:
[`names()`](https://rdrr.io/r/base/names.html),
[`ncol()`](https://rdrr.io/r/base/nrow.html) and
[`str()`](https://rdrr.io/r/utils/str.html) say what columns it has,
[`nrow()`](https://rdrr.io/r/base/nrow.html) is `NA` where only reading
can tell, and `scan$amount` reads one column.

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

Filters may use `==`, `!=`, `<`, `<=`, `>`, `>=`, `&`, `|`, `!`,
[`xor()`](https://rdrr.io/r/base/Logic.html), `%in%`,
[`between()`](https://dplyr.tidyverse.org/reference/between.html),
[`is.na()`](https://rdrr.io/r/base/NA.html),
[`is.nan()`](https://rdrr.io/r/base/is.finite.html),
[`is.finite()`](https://rdrr.io/r/base/is.finite.html),
[`is.infinite()`](https://rdrr.io/r/base/is.finite.html),
[`startsWith()`](https://rdrr.io/r/base/startsWith.html),
`grepl("^text", x)`, dplyr's
[`if_any()`](https://dplyr.tidyverse.org/reference/across.html) and
[`if_all()`](https://dplyr.tidyverse.org/reference/across.html), and a
boolean column on its own (`filter = active` or `!active`). A field of a
struct is a column to a filter, written as in R: `place$lat > 45`. A set
may have any number of values.

A bare name is read as a column when the table has a column of that
name, and otherwise evaluated in the calling environment, so
`filter = year == target` works with a local `target`. That holds
wherever the name appears: Iceberg compares a column with a value, so a
filter with a column on both sides, such as `a > b`, is an error and
does not read `b` from the calling environment. So is anything else that
has no translation, unless `unsupported` leaves it to R.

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
keeps the rows where `x` is `NA`, since `%in%` is never `NA` in R;
`x %in% c(1, NA)` finds them. A value that the column's type cannot hold
is compared as R does it: `id < 2.5` and `id < Inf` work on an `int`
column, and `id == 2.5` matches nothing. The exception is an ordering
comparison between strings, which follows Iceberg's byte order; that
agrees with R only in the C locale.

## Conditions that R evaluates

With `unsupported = "local"`, R evaluates what Iceberg cannot. The sides
of a `&` are looked at one by one, so `day == today & nchar(name) > 3`
still skips the files of all other days, and R sees only the rows of
today. A message of class `icebergr_filter_in_r` says which conditions
are left to R, and the plan of
[`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
has them in its attribute `filter`.

R is given one batch of rows after another, so a condition may not
depend on other rows: `x > mean(x)` and `!duplicated(id)` are errors. It
sees the columns as
[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
returns them, with decimals as doubles, and keeps the rows for which it
is `TRUE`. `limit` counts the rows that are left. A mistake is an error
either way, such as a column that the table does not have, or a
comparison with `NA`.

An Arrow stream of such a scan is held in memory, since whoever reads it
may do so where R cannot run.

## Reading only what is new

`after` is for a program that follows a table as it grows. It keeps the
id of the snapshot that it has read, `summary(tbl)$snapshot_id`, and
gives it as `after` the next time. Only the files that were added since
are read.

Everything that adds rows and takes none away counts as an append,
[`icebergr_add_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_add_files.md)
and an upsert of new keys included. A compaction in between changes no
rows and is passed over. If rows were deleted or replaced in between,
the new rows are not all that has changed. That is an error of class
`icebergr_not_incremental`, which names the snapshot that did it, and so
is an `after` that did not lead to the state that is read, because of a
rollback for example. Then read the whole table once, and go on from
there.

`snapshot_id`, `as_of` and `ref` say up to which state to read. The
columns are those of that state. `after` itself may have been expired,
but not the snapshot that came after it, so let
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
keep more than the time between two reads.

## Metadata columns

`select` may also name Iceberg's metadata columns, which are not part of
the table's schema: `_file` (the data file each row came from), `_pos`
(its position in that file), `_spec_id` (the partition spec it was
written under) and `_partition` (its partition values, as a struct). In
a table of format version 3 there are also `_row_id`, a number that a
row keeps for as long as it is in the table, and
`_last_updated_sequence_number`, the `sequence_number` in
[`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md)
of the commit that last changed it. Before version 3 these two are `NA`.
Metadata columns are matched exactly, whatever `case_sensitive` says,
and a table column of the same name wins. dplyr's
[`select()`](https://dplyr.tidyverse.org/reference/select.html),
[`pull()`](https://dplyr.tidyverse.org/reference/pull.html),
[`count()`](https://dplyr.tidyverse.org/reference/count.html) and
[`distinct()`](https://dplyr.tidyverse.org/reference/distinct.html) take
them by their names as well.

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
#> 1     1 /tmp/RtmpY7ssiZ/icebergr-warehouse2cd77f74f40f/db/events/data/icebergr-…
#> 2     2 /tmp/RtmpY7ssiZ/icebergr-warehouse2cd77f74f40f/db/events/data/icebergr-…
#> 3     3 /tmp/RtmpY7ssiZ/icebergr-warehouse2cd77f74f40f/db/events/data/icebergr-…

# What Iceberg cannot evaluate, left to R
icebergr_collect(icebergr_scan(tbl,
  filter = id > 1000 & nchar(event) > 6, select = c("id", "event"), unsupported = "local"
))
#> A part of the filter is evaluated in R, on the rows that Iceberg's part leaves:
#> • `nchar(event) > 6`
#> # A tibble: 5 × 2
#>      id event   
#>   <int> <chr>   
#> 1  1001 purchase
#> 2  1003 purchase
#> 3  1005 purchase
#> 4  1007 purchase
#> 5  1009 purchase

# Time travel, to the state before the second append
history <- icebergr_snapshots(tbl)
nrow(icebergr_collect(icebergr_scan(tbl, snapshot_id = history$snapshot_id[[1]])))
#> [1] 10
nrow(icebergr_collect(icebergr_scan(tbl, as_of = history$timestamp[[1]])))
#> [1] 10

# Only what has come since, or everything if more than that has changed
seen <- history$snapshot_id[[1]]
new <- tryCatch(
  icebergr_scan(tbl, after = seen),
  icebergr_not_incremental = function(e) icebergr_scan(tbl)
)
nrow(icebergr_collect(new))
#> [1] 10
```
