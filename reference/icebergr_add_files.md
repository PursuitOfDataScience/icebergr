# Add existing Parquet files to an Iceberg table

Makes Parquet files part of a table where they are, without reading or
copying their rows. That turns a folder that `arrow::write_dataset()`
wrote, or the files of a Hive table, into rows of an Iceberg table
within seconds, however large it is.

## Usage

``` r
icebergr_add_files(tbl, files, properties = NULL, branch = NULL)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- files:

  The paths of Parquet files, or their addresses in object storage. For
  the ones in a directory:
  `list.files("export", "[.]parquet$", recursive = TRUE, full.names = TRUE)`.

- properties:

  Optional named character vector recorded in the new snapshot's
  summary, for provenance. Do not put credentials here: snapshot
  summaries are stored in table metadata and are readable by anyone who
  can read the table. The keys Iceberg writes into a summary itself,
  such as `"operation"` and `"added-records"`, are refused, since a
  value for one would corrupt the record of what the commit did.
  `engine-name` and `engine-version` are recorded as `"icebergr"` and
  the package version unless given here.

- branch:

  The branch to write to, by name, instead of the table's current state,
  which is the branch `main`. Rows there can be checked before anybody
  else sees them; see
  [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md).

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it: `tbl <- icebergr_add_files(tbl, files)`.

What was done is said in a message of class `icebergr_rows_changed`. A
program finds the numbers in the condition's fields: `added`,
`files_added` and `files_empty`. Files without rows are left out.

## Details

From then on the files belong to the table.
[`icebergr_drop_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_table.md)
with `purge = TRUE` deletes them with the rest of it, and so does
removing the last snapshot that has them together with its files. Leave
them where they are, do not change them, and do not add a file that
another table has.

Only the end of each file is read, where Parquet says what is in it.
That has to show that every engine can read the file as part of the
table:

- Its columns have the names that they have in the table, and the same
  types. An integer column of the file may be `long` in the table, a
  `float` one `double`, and a decimal may have more digits there. A
  column that the file lacks is `NA` in its rows, or has the default
  that it has in the table.

- Its times are in microseconds, as `arrow::write_parquet()` has them
  for a `POSIXct`.

- All of its rows are in one partition, if the table has any. The
  smallest and largest values that the file records tell which. A column
  that stands only in the names of the directories, as in
  `export/region=north/part-0.parquet`, is read from there if the table
  is partitioned by it.

A file that does not fit is an error that says why, and none of the
files is added then.
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
takes the rows of such a file, and converts and sorts them as the table
needs it. An error of class `icebergr_already_exists` is for a file that
the table has. To add what is new in a directory that grows, take those
out before:
`setdiff(normalizePath(files, "/"), icebergr_files(tbl)$file_path)`.

Most Parquet files have only names for their columns, where Iceberg goes
by numbers. The table property `schema.name-mapping.default` says which
is which, and is set when such files are added.
[`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
keeps it right when a column gets another name.

## See also

[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
for files that are an Iceberg table already.

## Examples

``` r
# A directory of Parquet files, as another program might have left it.
export <- tempfile("export")
dir.create(export)
events <- icebergr_example_table(rows = 10)
invisible(file.copy(icebergr_files(events)$file_path, export))

# A table with their columns, and the files in it.
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(catalog, "db.events", icebergr_collect(events))
tbl <- icebergr_add_files(tbl, list.files(export, "[.]parquet$", full.names = TRUE))
#> Added 2 files with 20 rows.
icebergr_collect(tbl)
#> # A tibble: 20 × 5
#>       id event    amount day        recorded_at        
#>    <int> <chr>     <dbl> <date>     <dttm>             
#>  1     1 click       0.5 2024-01-01 2024-01-01 00:00:00
#>  2     2 view       28.2 2024-01-02 2024-01-01 01:00:00
#>  3     3 purchase   55.9 2024-01-03 2024-01-01 02:00:00
#>  4     4 scroll     83.7 2024-01-04 2024-01-01 03:00:00
#>  5     5 click     111.  2024-01-05 2024-01-01 04:00:00
#>  6     6 view      139.  2024-01-06 2024-01-01 05:00:00
#>  7     7 purchase  167.  2024-01-07 2024-01-01 06:00:00
#>  8     8 scroll    195.  2024-01-08 2024-01-01 07:00:00
#>  9     9 click     222.  2024-01-09 2024-01-01 08:00:00
#> 10    10 view      250   2024-01-10 2024-01-01 09:00:00
#> 11  1001 purchase  500   2024-06-01 2024-06-01 00:00:00
#> 12  1002 refund    556.  2024-06-02 2024-06-01 01:00:00
#> 13  1003 purchase  611.  2024-06-03 2024-06-01 02:00:00
#> 14  1004 refund    667.  2024-06-04 2024-06-01 03:00:00
#> 15  1005 purchase  722.  2024-06-05 2024-06-01 04:00:00
#> 16  1006 refund    778.  2024-06-06 2024-06-01 05:00:00
#> 17  1007 purchase  833.  2024-06-07 2024-06-01 06:00:00
#> 18  1008 refund    889.  2024-06-08 2024-06-01 07:00:00
#> 19  1009 purchase  944.  2024-06-09 2024-06-01 08:00:00
#> 20  1010 refund   1000   2024-06-10 2024-06-01 09:00:00
```
