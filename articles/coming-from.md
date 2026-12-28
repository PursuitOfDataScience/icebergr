# Coming From Python, Spark or DuckDB

An Iceberg table belongs to no program (The Apache Software Foundation
2026). R reads and changes what PyIceberg, Spark or DuckDB wrote, and
they do the same with what R wrote. This page puts their words next to
icebergr’s. In all of the tables, `tbl` is an open table, `df` is a data
frame, `id` is the number of a snapshot and `when` a time.

### From PyIceberg

| PyIceberg | icebergr |
|:---|:---|
| `tbl = catalog.load_table("db.events")` | `tbl <- icebergr_table(catalog, "db.events")` |
| `tbl.scan().to_pandas()` | `icebergr_collect(tbl)` |
| `tbl.scan("amount > 100", ("id", "amount"))` | `icebergr_scan(tbl, amount > 100, c("id", "amount"))` |
| `tbl.scan(snapshot_id=id)` | `icebergr_scan(tbl, snapshot_id = id)` |
| `tbl.scan("amount > 100").plan_files()` | `icebergr_scan_plan(icebergr_scan(tbl, amount > 100))` |
| `tbl.scan().to_arrow_batch_reader()` | `nanoarrow::as_nanoarrow_array_stream(icebergr_scan(tbl))` |
| `tbl.inspect.snapshots()` | `icebergr_snapshots(tbl)` |
| `tbl.inspect.files()` | `icebergr_files(tbl)` |
| `tbl.append(df)` | `tbl <- icebergr_append(tbl, df)` |
| `tbl.overwrite(df, "day == '2026-07-01'")` | `tbl <- icebergr_overwrite(tbl, df, day == as.Date("2026-07-01"))` |
| `tbl.delete("amount < 0")` | `tbl <- icebergr_delete(tbl, amount < 0)` |
| `tbl.upsert(df, ["id"])` | `tbl <- icebergr_upsert(tbl, df, by = "id")` |
| `tbl.add_files(files)` | `tbl <- icebergr_add_files(tbl, files)` |
| `tbl.manage_snapshots().create_tag(id, "paper").commit()` | `tbl <- icebergr_create_tag(tbl, "paper", id)` |
| `tbl.scan().use_ref("paper")` | `icebergr_scan(tbl, ref = "paper")` |
| `tbl.manage_snapshots().rollback_to_snapshot(id).commit()` | `tbl <- icebergr_rollback(tbl, id)` |
| `update.add_column("note", StringType())` | `tbl <- icebergr_update_schema(tbl, add = data.frame(note = character()))` |
| `update.rename_column("amount", "price")` | `tbl <- icebergr_update_schema(tbl, rename = c(price = "amount"))` |
| `update.add_field("id", BucketTransform(4))` | `tbl <- icebergr_update_partitions(tbl, add = "bucket(4, id)")` |
| `tbl.maintenance.expire_snapshots().older_than(when).commit()` | `tbl <- icebergr_expire_snapshots(tbl, older_than = when)` |

`update` is what PyIceberg calls the change in
`with tbl.update_schema() as update:` and
`with tbl.update_spec() as update:`. For two things that PyIceberg
leaves to other tools, there are
[`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md),
which puts small files together, and
[`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md),
which deletes files that no snapshot needs.

### From Spark

These are the statements of Spark SQL after `USE` with the name of the
catalog:

| Spark SQL | icebergr |
|:---|:---|
| `SELECT id, amount FROM db.events WHERE amount > 100` | `icebergr_collect(icebergr_scan(tbl, amount > 100, c("id", "amount")))` |
| `SELECT * FROM db.events TIMESTAMP AS OF '2030-01-01'` | `icebergr_scan(tbl, as_of = as.Date("2030-01-01"))` |
| `SELECT * FROM db.events.snapshots` | `icebergr_snapshots(tbl)` |
| `SELECT * FROM db.events.files` | `icebergr_files(tbl)` |
| `SELECT * FROM db.events.refs` | `icebergr_refs(tbl)` |
| `DESCRIBE TABLE db.events` | `icebergr_schema(tbl)` |
| `CREATE TABLE db.new (...) USING iceberg PARTITIONED BY (months(day))` | `new <- icebergr_create_table(catalog, "db.new", df, partition_by = "month(day)")` |
| `INSERT INTO db.events SELECT * FROM df` | `tbl <- icebergr_append(tbl, df)` |
| `INSERT OVERWRITE db.events SELECT * FROM df` | `tbl <- icebergr_overwrite(tbl, df, partitions = "dynamic")` |
| `DELETE FROM db.events WHERE amount < 0` | `tbl <- icebergr_delete(tbl, amount < 0)` |
| `MERGE INTO db.events t USING df s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *` | `tbl <- icebergr_upsert(tbl, df, by = "id")` |
| `` CALL system.add_files('db.events', '`parquet`.`/data/new`') `` | `tbl <- icebergr_add_files(tbl, files)` |
| `ALTER TABLE db.events CREATE TAG paper` | `tbl <- icebergr_create_tag(tbl, "paper")` |
| `SELECT * FROM db.events VERSION AS OF 'paper'` | `icebergr_scan(tbl, ref = "paper")` |
| `ALTER TABLE db.events CREATE BRANCH audit` | `tbl <- icebergr_create_branch(tbl, "audit")` |
| `INSERT INTO db.events.branch_audit SELECT * FROM df` | `tbl <- icebergr_append(tbl, df, branch = "audit")` |
| `CALL system.fast_forward('db.events', 'main', 'audit')` | `tbl <- icebergr_fast_forward(tbl, "main", to = "audit")` |
| `CALL system.rollback_to_snapshot('db.events', id)` | `tbl <- icebergr_rollback(tbl, id)` |
| `ALTER TABLE db.events ADD COLUMN note STRING` | `tbl <- icebergr_update_schema(tbl, add = data.frame(note = character()))` |
| `ALTER TABLE db.events RENAME COLUMN amount TO price` | `tbl <- icebergr_update_schema(tbl, rename = c(price = "amount"))` |
| `ALTER TABLE db.events ALTER COLUMN id TYPE BIGINT` | `tbl <- icebergr_update_schema(tbl, types = c(id = "long"))` |
| `ALTER TABLE db.events ADD PARTITION FIELD bucket(4, id)` | `tbl <- icebergr_update_partitions(tbl, add = "bucket(4, id)")` |
| `ALTER TABLE db.events WRITE ORDERED BY id` | `tbl <- icebergr_update_sort_order(tbl, "id")` |
| `CALL system.rewrite_data_files('db.events')` | `tbl <- icebergr_compact(tbl, dry_run = FALSE)` |
| `CALL system.expire_snapshots('db.events', when)` | `tbl <- icebergr_expire_snapshots(tbl, when, delete_files = TRUE)` |
| `CALL system.remove_orphan_files('db.events')` | `icebergr_remove_orphans(tbl, dry_run = FALSE)` |

`INSERT OVERWRITE` is what Spark does with
`spark.sql.sources.partitionOverwriteMode=dynamic`: it replaces the
partitions that the new rows are in.

### From DuckDB

| DuckDB | icebergr |
|:---|:---|
| `SELECT id, amount FROM db.events WHERE amount > 100` | `icebergr_collect(icebergr_scan(tbl, amount > 100, c("id", "amount")))` |
| `SELECT * FROM db.events AT (VERSION => id)` | `icebergr_scan(tbl, snapshot_id = id)` |
| `SELECT * FROM db.events AT (TIMESTAMP => when)` | `icebergr_scan(tbl, as_of = when)` |
| `SELECT * FROM iceberg_snapshots(db.events)` | `icebergr_snapshots(tbl)` |
| `SELECT * FROM iceberg_metadata(db.events)` | `icebergr_files(tbl)` |
| `INSERT INTO db.events SELECT * FROM df` | `tbl <- icebergr_append(tbl, df)` |
| `DELETE FROM db.events WHERE amount < 0` | `tbl <- icebergr_delete(tbl, amount < 0)` |
| `UPDATE db.events SET amount = 6 WHERE id = 1` | `tbl <- icebergr_upsert(tbl, data.frame(id = 1L, amount = 6), by = "id")` |
| `ALTER TABLE db.events ADD COLUMN note VARCHAR` | `tbl <- icebergr_update_schema(tbl, add = data.frame(note = character()))` |

To go on with SQL in R,
[`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md)
puts what a scan reads into a DuckDB table:

``` r

con <- DBI::dbConnect(duckdb::duckdb())
#> duckdb keeps downloaded extensions and secrets in a temporary directory:
#> ℹ /tmp/RtmpWRjvab/duckdb
#> This is removed when the R session ends.
#> • Extensions are re-downloaded each session.
#> • Secrets are lost.
#> ℹ Run duckdb(shared_home = TRUE) (or create ~/.duckdb) to keep them (suitable for most users).
#> ℹ Run duckdb(shared_home = FALSE) to accept the temporary directory (and silence this message).
#> ℹ See ?duckdb_storage for details and alternatives.
icebergr_to_duckdb(icebergr_scan(tbl, amount > 0), con, "events")
DBI::dbGetQuery(con, "SELECT kind, sum(amount) AS total FROM events GROUP BY kind ORDER BY kind")
#>   kind total
#> 1    a    13
#> 2    b   370
DBI::dbDisconnect(con)
```

### What is different in R

**A change returns the table as it is after it.** So assign the result,
as every line above does. The handle from before still reads the state
from before.

**A filter is R code**, with R’s functions and your own variables in it,
and a row for which it is `NA` is left out, as in
[`dplyr::filter()`](https://dplyr.tidyverse.org/reference/filter.html).
[`vignette("pushdown")`](https://pursuitofdatascience.github.io/icebergr/articles/pushdown.md)
says what of it Iceberg can use to skip files.

``` r

smallest <- 100
wanted <- c("a", "b")
icebergr_collect(icebergr_scan(tbl, amount > smallest & kind %in% wanted))
#> # A tibble: 2 × 5
#>      id amount day        kind  note 
#>   <int>  <dbl> <date>     <chr> <chr>
#> 1     4    120 2026-08-02 b     NA   
#> 2     2    250 2026-07-02 b     NA
```

**dplyr’s verbs work on a table**, and nothing is read before
[`collect()`](https://dplyr.tidyverse.org/reference/compute.html):

``` r

library(dplyr)
tbl |>
  filter(amount > 100) |>
  select(id, amount) |>
  collect()
#> # A tibble: 2 × 2
#>      id amount
#>   <int>  <dbl>
#> 1     4    120
#> 2     2    250
```

**The number of a snapshot is text**, such as `"8338292487226011837"`,
because R’s numbers have too few digits for it.

**Upkeep asks first.**
[`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
and
[`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md)
say what they would do until `dry_run = FALSE`, and
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
leaves the files where they are until `delete_files = TRUE`.

### Where the settings go

The address of a catalog is an argument, and every secret comes from an
environment variable. These are the names for a REST catalog:

| PyIceberg and Spark | DuckDB | icebergr |
|:---|:---|:---|
| `uri` | `ENDPOINT` | `icebergr_catalog("rest", uri = )` |
| `warehouse` | the name after `ATTACH` | `icebergr_catalog("rest", warehouse = )` |
| `token` | `TOKEN` | `ICEBERGR_REST_TOKEN` |
| `credential` | `CLIENT_ID` and `CLIENT_SECRET` | `ICEBERGR_REST_CREDENTIAL` |
| `oauth2-server-uri` | `OAUTH2_SERVER_URI` | `ICEBERGR_REST_OAUTH2_SERVER_URI` |
| `scope` | `OAUTH2_SCOPE` | `ICEBERGR_REST_SCOPE` |

Spark puts `spark.sql.catalog.<name>.` in front of its names. Any other
setting that the catalog wants, such as `prefix`, is a further argument
of
[`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).
[`icebergr_first_connection()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
writes the lines for a catalog of your kind, and
[`vignette("catalog-configuration")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md)
explains them.

### Tables in a directory

Without a server, a directory is the catalog, here `/data/lab`:

|  |  |
|:---|:---|
| icebergr | `icebergr_catalog("directory", warehouse = "/data/lab")` |
| Spark | `spark.sql.catalog.lab.type=hadoop` and `spark.sql.catalog.lab.warehouse=/data/lab` |
| DuckDB | `SELECT * FROM iceberg_scan('/data/lab/db/events')` |
| PyIceberg | `StaticTable.from_metadata("/data/lab/db/events")` |

R and Spark change such a table side by side. DuckDB and PyIceberg read
it.

PyIceberg’s own local catalog, `type="sql"`, keeps the name of a table’s
newest metadata file in a database. `icebergr_catalog("directory")` with
that catalog’s warehouse opens its tables as well. Read them from R, and
leave changes to PyIceberg, whose database would not know of R’s.

## References

The Apache Software Foundation. 2026. *Apache Iceberg Table Spec*.
Apache Iceberg documentation. <https://iceberg.apache.org/spec/>.
