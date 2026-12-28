# Looking After a Table

A commit to an Iceberg table adds files and takes none away (The Apache
Software Foundation 2026). That is what makes time travel work, and what
keeps readers and writers out of each other’s way. It also means that a
table to which a job appends every hour has thousands of small files
after a year, and that the rows which were deleted from it are still on
the disk. Four functions keep such a table quick and small:

| What piles up | What it costs | What helps |
|:---|:---|:---|
| Small data files | Every read opens each of them | [`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md) |
| Old snapshots | The space of rows that were deleted or replaced | [`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md) |
| Files of writes that did not finish | Space | [`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md) |
| Old metadata files | Space, and the more commits the more | Two table properties |

A table that is written to a few times a month needs none of it for
years.

### What piles up

Two sensors send a reading each minute, and a job appends them every
hour, for two days:

``` r

warehouse <- file.path(tempdir(), "icebergr-upkeep")
dir.create(warehouse, showWarnings = FALSE)
catalog <- icebergr_catalog("directory", warehouse = warehouse)

one_hour <- function(hour) {
  minute <- hour * 60 + 0:59
  data.frame(
    at = as.POSIXct("2026-11-02", tz = "UTC") + 60 * rep(minute, 2),
    sensor = rep(c("a", "b"), each = 60),
    value = round(sin(c(minute, minute + 30) / 100), 3)
  )
}

readings <- icebergr_write(catalog, "lab.readings", one_hour(0), partition_by = "day(at)")
for (hour in 1:47) readings <- icebergr_append(readings, one_hour(hour))

nrow(icebergr_files(readings))
#> [1] 48
nrow(icebergr_snapshots(readings))
#> [1] 48
```

### Put small files together

``` r

icebergr_compact(readings)
#> Compacting would write 48 files (112.1 kB) again, as 2.
#> ℹ Nothing was changed. `dry_run = FALSE` does it.
#> # A tibble: 2 × 6
#>   partition    data_files delete_files record_count file_size_in_bytes new_files
#>   <chr>             <dbl>        <dbl>        <dbl>              <dbl>     <dbl>
#> 1 at_day=2026…         24            0         2880              56034         1
#> 2 at_day=2026…         24            0         2880              56076         1
```

On its own,
[`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
changes nothing and says what it would do. This does it:

``` r

readings <- icebergr_compact(readings, dry_run = FALSE)
#> Wrote 48 files (112.1 kB) again, as 2 (34.6 kB).
#> ℹ What was there before stays until its snapshots expire; see icebergr_expire_snapshots().
icebergr_files(readings)[, c("partition", "record_count")]
#> # A tibble: 2 × 2
#>   partition         record_count
#>   <chr>                    <dbl>
#> 1 at_day=2026-11-02         2880
#> 2 at_day=2026-11-03         2880
```

No row is new and none is gone. The snapshot says so as well: its
operation is `replace`, which tells a program that follows the table’s
changes to pass over it.

It takes only files that are worth the work. A file should have about
the size in the table’s property `write.target-file-size-bytes`, which
is 512 MB unless you set it. What is much smaller is written again once
a partition has five such files, or enough to fill one. Files with rows
that another engine has marked as deleted are written again without
them, since every reader has to leave those out anew each time. If there
is nothing to do, there is no commit, so run it as often as you like.

- **Only the recent part**:
  `where = at >= Sys.time() - 7 * 24 * 60 * 60` leaves files from before
  last week alone.
- **In order**: if the table has a sort order, each new file is sorted
  by it, and a filter on that column then skips most of a file. After
  [`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md),
  name every file to have them all in the new order:
  `files = icebergr_files(readings)$file_path`.
- **While others write**: rows that others append are never in the way.
  If somebody deletes or updates rows of the same files, nothing happens
  and the error says so, or with `conflict = "retry"` it begins again.

### Let go of old snapshots

The small files are still there for the snapshots from before, so the
table takes more space now than it did. It gets that back when these
snapshots go:

``` r

readings <- icebergr_expire_snapshots(readings, older_than = Sys.time(), delete_files = TRUE)
#> Expired 48 snapshots and deleted 144 files (402.6 kB) that only they needed.
nrow(icebergr_snapshots(readings))
#> [1] 1
```

Here every snapshot but the current one went. For a table that people
use, keep as many days as somebody may want to look back, with
`older_than = Sys.time() - as.difftime(30, units = "days")` for example.
A program that reads what is new, with `icebergr_scan(after = )`, needs
the snapshots since it last did. A state that an analysis was made from
is best kept by name:
[`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
keeps its snapshot, and every file of it, for as long as the tag is
there.

### Find what is left over

A job that is killed while it writes leaves files behind that belong to
no snapshot.

``` r

left <- icebergr_remove_orphans(readings, older_than = Sys.time())
#> No snapshot needs 1 file (17.4 kB) from before 2026-12-28 17:46 UTC.
#> ℹ Nothing was deleted. `dry_run = FALSE` deletes them.
basename(left$file_path)
#> [1] "00000-0-5d6e2c1f-0b7a-4e57-9f0e-2f1c8a3b9d10-00001.parquet"
```

The files of a write that is still under way look just the same. That is
why it takes only files that are more than three days old unless you say
otherwise, and deletes them only with `dry_run = FALSE`.

### Keep the metadata short

With each commit comes a new metadata file that lists all snapshots, and
a table keeps the last hundred of these. After many small commits they
are most of what is on the disk. These properties make them small, and
few:

``` r

readings <- icebergr_update_properties(readings, set = c(
  "write.metadata.compression-codec" = "gzip",
  "write.metadata.delete-after-commit.enabled" = "true",
  "write.metadata.previous-versions-max" = "20"
))
```

DuckDB has to be told about the first when it opens such a table by its
path; see
[`?icebergr_update_properties`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_properties.md).

### Is everything there?

[`icebergr_check()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_check.md)
goes through every snapshot and reports each file that is missing or is
not what the table says it is. No rows mean that the table is intact:

``` r

nrow(icebergr_check(readings))
#> [1] 0
```

### A schedule to start from

All of it can run while others read and write the table:

``` r

look_after <- function(tbl, days = 30) {
  tbl <- icebergr_compact(tbl, dry_run = FALSE, conflict = "retry")
  tbl <- icebergr_expire_snapshots(tbl,
    older_than = Sys.time() - as.difftime(days, units = "days"), delete_files = TRUE
  )
  icebergr_remove_orphans(tbl, dry_run = FALSE)
  problems <- icebergr_check(tbl)
  if (nrow(problems)) warning(problems$detail[[1]])
  tbl
}
readings <- look_after(readings)
#> Nothing to compact in 2 files.
#> ℹ Files from 402.7 MB to 966.4 MB have the right size, and a few smaller ones are not worth the work.
#> No snapshot was to expire, so no file was deleted.
#> No file from before 2026-12-25 17:46 UTC is left over: a snapshot needs each of them.
#> ℹ 33 files (466.1 kB) that came later stay: a write that is under way may need them.
```

| Commits to the table       | Run it             | Look back |
|:---------------------------|:-------------------|:----------|
| A few each week            | Every three months | 90 days   |
| A few each hour            | Each week          | 30 days   |
| All day long, by many jobs | Each night         | 7 days    |

### What it is good for

A table on the shared disk of a cluster got 500 appends of 1,000 rows
each. This is how long it took to use before and after
[`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
and
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md):

|  | 500 small files | One file | Times as fast |
|:---|---:|---:|:---|
| Read every row | 94 ms | 38 ms | 2.5 (2.5 to 2.6, worst 2.1) |
| Append another 1,000 rows | 94 ms | 29 ms | 3.2 (3.1 to 3.4, worst 2.6) |
| Open it and count its rows | 11 ms | 1.3 ms | 8.9 (6.0 to 9.5, worst 5.9) |

These are medians of 25 pairs of measurements, with a 95% interval and
the worst pair. In object storage each file is at least one more
request. The 500 appends made 5.0 MB of data and 114.7 MB of metadata,
which is 4.6 MB with the properties from above.

### Fewer small files to begin with

- **Append many rows at once.** One append of a day’s rows makes one
  file per partition, and an append for each hour makes 24.
- **Partition by as much as a filter needs.** The readings above are
  2,880 rows a day, which is too few for a partition of their own. With
  `partition_by = "month(at)"` there are thirty times fewer files, and
  [`icebergr_update_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_partitions.md)
  changes it for a table that is in use.
- **Let jobs that run side by side write files, and add them all in one
  commit.** Each task of an array job writes a Parquet file of its own,
  with `arrow::write_parquet()` for example, and the last one makes them
  part of the table with
  [`icebergr_add_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_add_files.md).

## References

The Apache Software Foundation. 2026. *Apache Iceberg Table Spec*.
Apache Iceberg documentation. <https://iceberg.apache.org/spec/>.
