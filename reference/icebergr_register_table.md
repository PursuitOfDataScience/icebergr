# Register an existing table with a catalog

Points a catalog at a table that already exists, by giving it the
table's metadata file or its directory. This is how a warehouse
directory becomes visible to an in-process `memory` catalog, which keeps
no persistent registry of its own. A `directory` catalog needs none of
this: it finds every table under its warehouse by path.

## Usage

``` r
icebergr_register_table(catalog, table, metadata_location, confine = TRUE)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- table:

  The name to register it under, `"namespace.table"` or
  `c("namespace", "table")`.

- metadata_location:

  The table's directory, its `metadata` directory, or one metadata file
  in it. Given a directory, the metadata file with the highest version
  is used, which is the table's current state. A location in object
  storage, such as `"s3://bucket/db/events/metadata/..."`, has to name
  the file. A local path has to exist, and may start with `file:`, as
  Java writes it.

- confine:

  Whether to require `metadata_location` to sit inside the catalog's own
  `warehouse`. `TRUE` (the default) refuses anything outside it; `FALSE`
  allows any path. Neither says anything about a warehouse that is not a
  local directory, such as one that a REST catalog knows by name or one
  in object storage. `"strict"` refuses the table if anything that it
  names is outside; see below.

## Value

An `icebergr_table` handle.

## Choosing the metadata file

Every commit writes a new metadata file, and only the newest describes
the table as it is. Registering an older one reads an older state, and
**appending from it forks the table**: the commit derives the next
version from the old file, and every later commit is lost from the new
history. So give the directory and let icebergr pick: it chooses by the
version number in each file's name, never by modification time, which
copying, syncing or restoring a warehouse reorders. Two files with the
same highest version are a fork that has already happened, and are
refused, naming both. A file that is not the newest in its directory is
registered with a warning.

## Registering a metadata file you did not write

A metadata file names its table's `location`, its manifest list and
every data file, all as absolute paths, and registering it makes this
package read them. Those paths are not constrained by where the metadata
file itself sits, so a file from a shared drive or an issue attachment
can point anywhere on disk. With object storage compiled in it can also
point at an `s3://` or `https://` location, which turns opening a
nominally offline `memory`-catalog table into an outbound request to a
host of its author's choosing.

`confine = TRUE` is the guard: the metadata file has to be inside the
catalog's warehouse, which is the directory you nominated. It does not
vet the paths *within* the file, so treat `confine = FALSE` as
equivalent to running the file's author's code against your filesystem.

`confine = "strict"` vets those too, for a table from somebody that you
have no reason to trust. Before it registers anything it goes through
all of the table: its location, the places that its properties give for
new files, its earlier metadata files, its files with statistics, and
every snapshot's manifests, data files and delete files, those of
earlier states included. If one of them is outside the warehouse, with
every symbolic link followed, the table is refused, and no file outside
is ever opened. It also works for a warehouse in object storage. It
reads the table with what
[`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md)
was given for the storage, since a catalog hands out keys of its own
only for tables that it has. It takes longer the more manifests there
are, and vouches for the table as it is then.

## Examples

``` r
# Build a table, then re-attach it from a second catalog, as you would in a
# new session: a memory catalog keeps no registry between sessions.
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_create_table(catalog, "db.events", data.frame(id = 1:3))
tbl <- icebergr_append(tbl, data.frame(id = 1:3))

# The table's directory is enough: the newest metadata file is used.
reopened <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(reopened, "db")
again <- icebergr_register_table(reopened, "db.events", file.path(warehouse, "db", "events"))
icebergr_collect(again)
#> # A tibble: 3 × 1
#>      id
#>   <int>
#> 1     1
#> 2     2
#> 3     3
```
