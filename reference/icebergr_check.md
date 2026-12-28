# Check that a table is intact

Goes through every snapshot of a table and reports each file that is
missing, damaged or not what the table says it is. It changes nothing.

## Usage

``` r
icebergr_check(x, table = NULL)
```

## Arguments

- x:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).
  For a table that does not open, the `icebergr_catalog` it is in.

- table:

  With a catalog, the table's name, `"namespace.table"` or
  `c("namespace", "table")`.

## Value

A tibble with one row per problem, and so with no rows for a table that
is intact:

- `problem`:

  What is wrong; see below.

- `content`:

  What sort of file it is about: `"data"`, `"position_deletes"`,
  `"equality_deletes"`, `"manifest"`, `"manifest list"`, `"metadata"`
  and a few others.

- `file`:

  Where the file is, or should be.

- `detail`:

  A sentence about it.

- `current`:

  Whether the table as it is now needs the file.

- `snapshots`:

  A list of character vectors: the ids of the snapshots that need the
  file. The others can still be read.

## Details

It reads the table's metadata and manifests, and asks for the size of
every other file, which is one small request each where the files are in
object storage. The data itself is not read, so a file with the right
size and the wrong content goes unnoticed.

A table handle is checked as it is. Use
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
first to include what others have changed since it was opened.

## What it finds, and what to do

- `"missing"`, `"wrong size"`, `"unreadable"`:

  Reads that need the file fail. If there is a backup of it, put it back
  under the same name. If not, the snapshots that do not need the file
  still read: `icebergr_scan(tbl, snapshot_id = )` reads one of those
  that are not in `snapshots`, and
  [`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
  makes it the table's current one. A damaged `"metadata"` file is the
  newest one of a table in a `directory` catalog. Move it out of the
  directory, and the table is what the file before it says.

- `"forked"`:

  Two writers that did not know of each other each made the next version
  of the table, which a `memory` catalog in two processes does. If the
  table does not open, decide which of the files to keep, move the other
  away and repeat what it had changed. A `directory` catalog lets only
  one of two writers have a version.

- `"wrong bounds"`:

  The table has a smallest and a largest value for each column of a
  file, and these leave out some of the file's text. A filter on such a
  column then misses rows. icebergr 0.3.0 and earlier wrote this for
  appends of more than a million rows with text longer than 64 bytes in
  some of them. The rows are all there, and
  [`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
  puts it right if you name the files:
  `files = problems$file[problems$current]`.

- `"invalid name"`:

  icebergr 0.3.0 wrote the name of a partition field into the manifest
  as it was, dots and spaces included. icebergr reads that again, as
  DuckDB, PyIceberg and Spark do. Engines that are built on iceberg-rust
  0.11 do not, until
  [`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
  has written every file again, with
  `files = icebergr_files(tbl)$file_path`.

- `"outdated"`:

  The file that tells some engines which version is the newest names
  another. The next change that icebergr makes to the table corrects it.

- `"left behind"`:

  A temporary file of a write that was cut off. Nothing needs it, and
  [`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md)
  deletes it.

## See also

[`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md)
and
[`icebergr_manifests()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_manifests.md)
for what the table says it has.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
icebergr_check(tbl)
#> # A tibble: 0 × 6
#> # ℹ 6 variables: problem <chr>, content <chr>, file <chr>, detail <chr>,
#> #   current <lgl>, snapshots <list>

# Lose a file, and find out which snapshots need it.
files <- icebergr_files(tbl)
unlink(files$file_path[[1]])
problems <- icebergr_check(tbl)
problems$detail
#> [1] "It has 10 rows of the table."
setdiff(icebergr_snapshots(tbl)$snapshot_id, unlist(problems$snapshots))
#> [1] "6822131912482868314"
```
