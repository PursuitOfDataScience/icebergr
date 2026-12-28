# Package index

## Connecting

A catalog is the thing that knows where tables are. Credentials come
from the environment, never from arguments.

- [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md)
  : Connect to an Iceberg catalog
- [`icebergr_first_connection`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
  : Connecting to a company's catalog for the first time
- [`icebergr_list_namespaces()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_list_namespaces.md)
  : List namespaces in a catalog
- [`icebergr_list_tables()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_list_tables.md)
  : List tables in a namespace
- [`icebergr_create_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_namespace.md)
  : Create a namespace
- [`icebergr_drop_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_namespace.md)
  : Drop a namespace
- [`icebergr_namespace_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_namespace_properties.md)
  : The properties of a namespace
- [`icebergr_update_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_namespace.md)
  : Set and remove namespace properties

## Table handles

A handle is bound to one snapshot, which is what makes two scans off it
agree.
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
is how you opt in to newer commits.

- [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md)
  : Open an Iceberg table
- [`icebergr_table_exists()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table_exists.md)
  : Whether a table exists in a catalog
- [`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
  : Re-read a table's metadata from its catalog
- [`icebergr_drop_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_table.md)
  : Drop a table from its catalog
- [`icebergr_rename_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rename_table.md)
  : Rename a table

## Reading

[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
pushes the filter and the column list down into `iceberg-rust`;
[`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
shows what survived before any data file is opened. A scan leaves as a
tibble, batch by batch, as a table in DuckDB, or as an Arrow stream for
everything else.

- [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  : Scan an Iceberg table
- [`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
  : Inspect the file plan for a scan
- [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  [`as.data.frame(`*`<icebergr_scan>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  [`as.data.frame(`*`<icebergr_table>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  : Materialise a scan or a table
- [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
  : Process a scan one batch at a time
- [`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md)
  : Hand a table to DuckDB
- [`as_nanoarrow_array_stream(`*`<icebergr_scan>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/as_nanoarrow_array_stream.icebergr_scan.md)
  [`as_nanoarrow_array_stream(`*`<icebergr_table>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/as_nanoarrow_array_stream.icebergr_scan.md)
  : A scan as an Arrow array stream
- [`icebergr_dplyr`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_dplyr.md)
  : dplyr verbs on a table
- [`icebergr_count()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_count.md)
  : Count the rows of a table or scan
- [`head(`*`<icebergr_scan>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/head.icebergr_scan.md)
  [`head(`*`<icebergr_table>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/head.icebergr_scan.md)
  : The first rows of a table or scan

## Inspecting

Everything here comes from the table’s metadata and manifests, without
opening a data file.

- [`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
  : The schema of an Iceberg table
- [`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md)
  : The partition specification of an Iceberg table
- [`icebergr_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_sort_order.md)
  : The sort order of an Iceberg table
- [`icebergr_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_properties.md)
  : The properties of an Iceberg table
- [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md)
  : Snapshot history of an Iceberg table
- [`icebergr_refs()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_refs.md)
  : Branches and tags of an Iceberg table
- [`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md)
  : The data and delete files of an Iceberg table
- [`icebergr_manifests()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_manifests.md)
  : The manifests of an Iceberg table
- [`icebergr_metadata_log()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_metadata_log.md)
  : The metadata file history of an Iceberg table
- [`summary(`*`<icebergr_table>`*`)`](https://pursuitofdatascience.github.io/icebergr/reference/summary.icebergr_table.md)
  : Summarise an Iceberg table from its metadata

## Writing

Create a table, add rows to it, and delete, replace or update the ones
that are there. Each of these is one commit, which happens whole or not
at all, and the state before it can still be read.

- [`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
  : Write rows to a table, creating it if there is none
- [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  : Append rows to an Iceberg table
- [`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
  : Replace rows of an Iceberg table
- [`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
  : Update rows by their key, and add new ones
- [`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md)
  : Delete rows from an Iceberg table
- [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
  : Create an Iceberg table
- [`icebergr_add_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_add_files.md)
  : Add existing Parquet files to an Iceberg table
- [`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
  : Register an existing table with a catalog

## Versions

Name a snapshot and cite what was read of it, so that an analysis can
say which data it used and others can check that they have the same. Go
back to an earlier state, and look at new rows on a branch before
publishing them.
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
reads any of them.

- [`icebergr_cite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
  [`icebergr_verify()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
  : Cite the rows that were read
- [`icebergr_tar_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_tar_format.md)
  : Tables and scans in a targets pipeline
- [`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
  [`icebergr_create_branch()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
  : Name a snapshot with a tag or a branch
- [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md)
  : Bring a branch up to date with another
- [`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
  : Drop a tag or a branch
- [`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
  : Go back to an earlier state of a table

## Changing the table itself

Properties, columns, partitioning, sort order and format version. Each
is one commit that changes only metadata, and no data file is written
again.

- [`icebergr_update_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_properties.md)
  : Set and remove table properties
- [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
  : Change a table's columns
- [`icebergr_update_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_partitions.md)
  : Change what a table is partitioned by
- [`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md)
  : Replace a table's sort order
- [`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md)
  : Upgrade a table's format version

## Upkeep

Keep a table that is written to often quick and small: put small files
together, let go of old snapshots, delete what nothing needs any more,
and see whether every file is there and whole.
[`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
puts them in order.

- [`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
  : Put small files of an Iceberg table together
- [`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
  : Expire old snapshots
- [`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md)
  : Delete files that no snapshot needs
- [`icebergr_check()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_check.md)
  : Check that a table is intact

## Knowing the boundary

Which parts of the Iceberg spec this build supports, and for each gap,
whether it is missing here or missing in `iceberg-rust`. What an error’s
class says, and what happens when a commit’s answer is lost. What to put
into a report of a problem.

- [`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
  : What this build of icebergr supports
- [`icebergr_errors`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md)
  : Errors that icebergr raises
- [`icebergr_sitrep()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_sitrep.md)
  : What a report of a problem should say

## Examples and package overview

- [`icebergr_example_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_example_table.md)
  : A small Iceberg table for offline examples and tests
- [`icebergr`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr-package.md)
  [`icebergr-package`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr-package.md)
  : icebergr: Read and Write 'Apache Iceberg' Tables
