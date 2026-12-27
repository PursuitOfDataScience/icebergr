# Delete files that no snapshot needs

A write that failed half way, a process that died, and snapshots that
were expired without their files each leave files in a table's directory
that nothing refers to. This finds them, and deletes them if you say so.

## Usage

``` r
icebergr_remove_orphans(tbl, older_than = NULL, dry_run = TRUE, force = FALSE)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- older_than:

  Only files that are there since before this time, a `POSIXct` or
  `Date`. `NULL` (the default) stands for three days ago. A file that
  another writer is about to commit looks like one that nobody needs, so
  leave more time than any write takes.

- dry_run:

  With `TRUE`, the default, the files are listed and none is deleted.

- force:

  `TRUE` allows an `older_than` of less than a day ago when files are
  deleted. Use it only when nobody else writes to the table.

## Value

A tibble with one row per file: `file_path`, `file_size_in_bytes`,
`last_modified` and `deleted`. What was found or deleted is said in a
message as well, of class `icebergr_dry_run` or
`icebergr_files_deleted`, whose condition has the numbers as `files` and
`bytes`.

## Details

What is deleted cannot be brought back, so everything stays that is not
known for certain to be left over:

- Every file that any snapshot, branch or tag needs stays, and so do the
  table's statistics and the metadata files that its log names
  ([`icebergr_metadata_log()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_metadata_log.md)).

- Only the table's own location is looked at. Files that a property such
  as `write.data.path` keeps elsewhere are not.

- Only files that are named as Iceberg's writers name them are looked
  at, and none in a directory whose name starts with `_` or `.`.

- It is an error, and nothing is deleted, if a file of the table cannot
  be read, if another table has files in the same directory, if the
  table names files elsewhere that are called like the ones here, or if
  the table has the property `gc.enabled = false`.

Most of what it finds in a table with many commits are old metadata
files. A table keeps the last 100 in its log, or as many as
`write.metadata.previous-versions-max` says, and nothing reads the ones
before. With the property
`write.metadata.delete-after-commit.enabled = true` each commit deletes
those that have left the log. In a `directory` catalog they stay ten
minutes longer, for whoever has just looked up which version is the
newest.

Do not use it for a table that is registered in two catalogs. Each of
them has its own snapshots, and the files of one look left over to the
other.

## See also

[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md),
whose `delete_files = TRUE` leaves nothing behind for this to find, and
[`icebergr_check()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_check.md)
for files that are missing.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
tbl <- icebergr_append(tbl, data.frame(id = 4:6))

# The first snapshot goes, and its files stay.
tbl <- icebergr_expire_snapshots(tbl, older_than = Sys.time())
icebergr_remove_orphans(tbl, older_than = Sys.time())
#> No snapshot needs 1 file (1.6 kB) from before 2026-12-27 19:10 UTC.
#> ℹ Nothing was deleted. `dry_run = FALSE` deletes them.
#> # A tibble: 1 × 4
#>   file_path                       file_size_in_bytes last_modified       deleted
#>   <chr>                                        <dbl> <dttm>              <lgl>  
#> 1 /tmp/RtmprHNTM6/warehouse2c1d5…               1612 2026-12-27 19:10:53 FALSE  

# Nobody else writes to this table.
icebergr_remove_orphans(tbl, older_than = Sys.time(), dry_run = FALSE, force = TRUE)
#> Deleted 1 file (1.6 kB) that no snapshot needs.
#> # A tibble: 1 × 4
#>   file_path                       file_size_in_bytes last_modified       deleted
#>   <chr>                                        <dbl> <dttm>              <lgl>  
#> 1 /tmp/RtmprHNTM6/warehouse2c1d5…               1612 2026-12-27 19:10:53 TRUE   
```
