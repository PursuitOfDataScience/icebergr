# Writing and Changing Tables

Writing is where a table format earns its keep: a commit is a
table-format operation, not a query (The Apache Software Foundation
2026). This package creates namespaces and tables, partitioned or not,
adds rows to them, deletes, replaces and updates rows, and changes the
tables themselves: properties, columns, partitioning, tags and branches,
sort order and format version. Everything it will not do, it refuses
before writing anything.
[`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
is about keeping a table that is written to often quick and small.

Every example here runs against a local warehouse on your own machine.

``` r

warehouse <- file.path(tempdir(), "icebergr-writing")
dir.create(warehouse, showWarnings = FALSE)

catalog <- icebergr_catalog("directory", warehouse = warehouse)
show(catalog)
#> <icebergr_catalog>
#>   type:      directory
#>   name:      icebergr
#>   warehouse: <tempdir>/icebergr-writing
```

A `directory` catalog is the warehouse directory itself: namespaces are
directories, and every table under it is found by its path, so nothing
has to be registered, in this session or the next. It writes the layout
Spark’s `HadoopCatalog` writes, which DuckDB’s `iceberg_scan()` also
reads.
[`vignette("catalog-configuration")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md)
covers REST and AWS Glue, which are what you use when many people and
engines share a table.

### A namespace, then a table

``` r

icebergr_create_namespace(catalog, "shop")
icebergr_list_namespaces(catalog)
#> [1] "shop"
```

[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
takes a data frame, but **only to read its schema off: no rows are
written**. Alongside it go the things a data frame cannot say: how the
table is partitioned, how its files are sorted, Iceberg types R has no
equivalent for, and which columns may never be missing.

``` r

template <- data.frame(
  id = integer(),
  item = character(),
  amount = character(),
  day = as.Date(character())
)

orders <- icebergr_create_table(
  catalog, "shop.orders", template,
  partition_by = "month(day)",
  sort_by = "day",
  types = c(amount = "decimal(10, 2)"),
  required = "id"
)
show(orders)
#> <icebergr_table>
#>   table:    shop.orders
#>   location: <tempdir>/icebergr-writing/shop/orders
#>   format:   v2
#>   snapshot: <none>
#>   rows:     0
#>   columns:  4
#>     id <int> [required]
#>     item <string>
#>     amount <decimal(10, 2)>
#>     day <date>
#>   partitioned by: month(day)
#>   sorted by: day asc
```

`snapshot: <none>` is the tell. An Iceberg table with no commits is a
legitimate state, a schema with no data. `partition_by` takes the
transforms in the spelling Spark SQL uses: a bare column, `year()`,
`month()`, `day()`, `hour()`, `bucket(n, col)` and
`truncate(width, col)`.

### Appending

``` r

orders <- icebergr_append(orders, data.frame(
  id = 1:4,
  item = c("mug", "kettle", "mug", "grinder"),
  amount = c("9.50", "42.00", "9.50", "60.00"),
  day = as.Date(c("2026-06-30", "2026-07-01", "2026-07-02", "2026-08-01"))
))

icebergr_collect(orders, decimal = "character")
#> # A tibble: 4 × 4
#>      id item    amount day       
#>   <int> <chr>   <chr>  <date>    
#> 1     1 mug     9.50   2026-06-30
#> 2     2 kettle  42.00  2026-07-01
#> 3     3 mug     9.50   2026-07-02
#> 4     4 grinder 60.00  2026-08-01
```

[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
returns a *new* handle, pointing at the snapshot the append created.
Reassigning is not optional bookkeeping; the old handle still reads the
old snapshot, by design.

Each row’s partition values were computed with the table’s transforms,
and each partition got its own files, which is what a filter on `day`
prunes on:

``` r

plan <- icebergr_scan_plan(icebergr_scan(orders, filter = day >= as.Date("2026-07-01")))
plan$partition
#> [1] "day_month=2026-07" "day_month=2026-08"
```

Two of the three monthly partitions were planned; the June file was
skipped without being opened. The transforms agree with the values Java,
Spark and PyIceberg compute, dates before 1970 and negative numbers
included, which the package’s tests check against the Iceberg
specification’s own reference values.

#### One call: `icebergr_write()`

For “put this data frame in that table”,
[`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
creates the table when it does not exist, with any of
[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)’s
arguments, and appends either way:

``` r

returns <- icebergr_write(
  catalog, "shop.returns",
  data.frame(order_id = c(2L, 3L), reason = c("broken", "duplicate"))
)
returns <- icebergr_write(catalog, "shop.returns", data.frame(order_id = 4L, reason = "late"))
icebergr_count(returns)
#> [1] 3
```

#### Streams, and what a failure leaves behind

`data` can be anything
[`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html)
accepts, such as an Arrow table, a DuckDB result or another scan, and a
stream is written batch by batch, so it need not fit in memory. The
incoming columns are checked against the table before the first batch is
read; a failure after that, such as a value in a later batch that does
not fit its column, removes every file the append had written. A failed
append leaves the warehouse as it found it.

#### Files that are there already

[`icebergr_add_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_add_files.md)
makes Parquet files part of a table where they are. Nothing is copied,
so a folder that another program filled is a table in seconds:

``` r

files <- list.files(export, "[.]parquet$", full.names = TRUE)
basename(files)
#> [1] "2026-08-05.parquet" "2026-08-06.parquet"

visits <- icebergr_create_table(
  catalog, "shop.visits", data.frame(id = integer(), item = character(), day = as.Date(character())),
  partition_by = "day(day)"
)
visits <- icebergr_add_files(visits, files)
#> Added 2 files with 4 rows.
icebergr_count(icebergr_scan(visits, filter = day == as.Date("2026-08-06")))
#> [1] 2
```

The end of a Parquet file says which columns it has and between which
values they lie, which is how each file got its partition. One that does
not fit the table is refused with the reason, and
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
can take its rows.

#### Values go in as they are

An append does not change a value to make it fit. `2.5` for an `int`
column, or a time for a `date` one, is refused by its row and value, and
`cast = "lossy"` is there for when cutting it off is what you want.
[`vignette("types")`](https://pursuitofdatascience.github.io/icebergr/articles/types.md)
has the whole correspondence.

#### Write properties

The files follow the table’s own `write.*` properties, as they would
from any other engine: the Parquet codec, row-group and page sizes, the
target file size, and where data files go. `compression` overrides the
codec for one append:

``` r

orders <- icebergr_append(
  orders,
  data.frame(id = 5L, item = "scale", amount = "15.00", day = as.Date("2026-08-02")),
  compression = "snappy"
)
```

Which codec to prefer is a decode-speed against file-size trade, and it
is measured across the open formats in Zeng et al. (2023): dictionary
encoding does most of the work, and block compression on top of it buys
less than it used to. `zstd`, Iceberg’s default, is a reasonable choice
for cold data; `snappy` decodes faster.

### Changing rows

[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md)
deletes the rows for which a condition is `TRUE`. The condition can say
what a scan’s `filter` can, and a row for which it is `NA` stays:

``` r

orders <- icebergr_delete(orders, item == "scale")
#> Deleted 1 row.
#> ℹ 1 file removed.
```

[`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md)
puts other rows in their place in the same commit, so nobody reads the
table between the two. It replaces the rows that `where` names, every
partition that the new rows are in, or, without either, the whole table:

``` r

july <- data.frame(
  id = 2:3, item = c("kettle", "mug"), amount = c("40.00", "9.00"),
  day = as.Date(c("2026-07-01", "2026-07-02"))
)
orders <- icebergr_overwrite(orders, july, partitions = "dynamic")
#> Replaced 2 rows with 2.
#> ℹ 1 file removed.
```

[`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
goes by a key. It updates the rows that the table has, adds the others,
and leaves alone what is equal already, so a job that failed can simply
run again:

``` r

orders <- icebergr_upsert(orders, by = "id", data.frame(
  id = 4:5, item = c("grinder", "scale"), amount = c("55.00", "15.00"),
  day = as.Date(c("2026-08-01", "2026-08-02"))
))
#> Added 1 row and updated 1.
#> ℹ 1 file removed.
```

A column that the data does not have keeps its values. With
`insert = FALSE` as well, that changes one column of the rows that are
there:

``` r

orders <- icebergr_upsert(orders, data.frame(id = 1L, amount = "8.50"),
  by = "id", insert = FALSE
)
#> Updated 1 row.
#> ℹ 1 file removed.
icebergr_collect(orders, decimal = "character")
#> # A tibble: 5 × 4
#>      id item    amount day       
#>   <int> <chr>   <chr>  <date>    
#> 1     2 kettle  40.00  2026-07-01
#> 2     3 mug     9.00   2026-07-02
#> 3     4 grinder 55.00  2026-08-01
#> 4     5 scale   15.00  2026-08-02
#> 5     1 mug     8.50   2026-06-30
```

A data file is never changed. One with rows that go is written again
without them, and one in which every row goes, such as those of a whole
partition, is taken out of the table unread. So it helps if a table is
partitioned by what its rows are deleted or replaced by. The snapshots
before still have the old rows, and
[`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
brings them back.

A merge-on-read table, whose deleted rows another engine keeps in files
of their own, can be changed as well.

### Commits are atomic, and optimistic

An append writes its Parquet, writes new manifests, and then swaps the
table pointer in one atomic step, whose failure mode is that nothing
happened rather than that half of it did. If another writer committed in
between, the swap is rejected and retried against the new state, which
is how all three lakehouse formats handle concurrency (Armbrust et al.
2020; Jain et al. 2023).

A server can also make the swap and lose the answer. So before a
function that changes a table reports a failure, it looks at the table:
if the change is there, it succeeds, and if nobody can say, the error is
of class `icebergr_commit_unknown` and the data files stay where they
are.
[`?icebergr_errors`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md)
lists the classes that a script can act on.

A REST catalog’s server makes that swap, and so does a `directory`
catalog, with an exclusive create of the next metadata file: of two
processes racing for the same version, one wins and the other retries on
top of it. That makes a `directory` catalog on a shared filesystem safe
for a Slurm array or a PSOCK cluster appending to one table at once. A
`memory` catalog lives inside one R process and cannot see another’s
commits; icebergr checks the metadata directory before and after
committing and stops with an error rather than fork the table, but
parallel writers belong on a `directory` or REST catalog.

For a reader, a scan never sees a partial append. That guarantee is the
format’s, not this package’s, and it is the reason the Hive directory
convention had to be replaced (Thusoo et al. 2009; Armbrust et al.
2021).

A delete, an overwrite or an upsert is worked out from the table as your
handle has it. What others do elsewhere in the table in the meantime is
kept. If they have changed the rows that yours is about, it was decided
on rows that are no longer there, and is an error of class
`icebergr_concurrent_commit`. With `conflict = "retry"` it is worked out
again from the table as it is by then, which is what jobs that run side
by side want.

### Look at new rows before anybody else does

Every function that writes rows can do so on a branch, which is the
table with commits of its own. Nobody sees them who does not ask for the
branch:

``` r

orders <- icebergr_create_branch(orders, "load")
orders <- icebergr_append(orders, branch = "load", data.frame(
  id = 8:9, item = "strainer", amount = c("3.50", "-3.50"), day = as.Date("2026-08-03")
))
icebergr_count(icebergr_scan(orders, ref = "load", filter = amount < 0))
#> [1] 1
orders <- icebergr_delete(orders, amount < 0, branch = "load")
#> Deleted 1 row.
#> ℹ 1 file written again.
```

[`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md)
then publishes it, all at once and without writing the rows again:

``` r

orders <- icebergr_fast_forward(orders, "main", to = "load")
orders <- icebergr_drop_ref(orders, "load")
icebergr_count(orders)
#> [1] 6
```

### Changing the table itself

Each of these is one metadata-only commit, and each returns a new
handle.

**Properties** configure how every engine writes and maintains the
table:

``` r

orders <- icebergr_update_properties(orders, set = c(
  "write.parquet.compression-codec" = "zstd",
  "write.target-file-size-bytes" = "268435456"
))
icebergr_properties(orders)
#> # A tibble: 2 × 2
#>   name                            value    
#>   <chr>                           <chr>    
#> 1 write.parquet.compression-codec zstd     
#> 2 write.target-file-size-bytes    268435456
```

**Columns** are added, dropped, renamed, widened and moved without
rewriting any data file: Iceberg tracks columns by id, so a renamed
column keeps its values, and rows written before a column existed read
it as `NA`.

``` r

orders <- icebergr_update_schema(
  orders,
  add = data.frame(channel = character()),
  rename = c(product = "item"),
  types = c(id = "long"),
  move = c(channel = "after:id"),
  doc = c(amount = "In dollars, tax included")
)
icebergr_schema(orders)[, c("name", "type", "required", "doc")]
#> # A tibble: 5 × 4
#>   name    type           required doc                     
#>   <chr>   <chr>          <lgl>    <chr>                   
#> 1 id      long           TRUE     NA                      
#> 2 channel string         FALSE    NA                      
#> 3 product string         FALSE    NA                      
#> 4 amount  decimal(10, 2) FALSE    In dollars, tax included
#> 5 day     date           FALSE    NA
```

It is one commit, so nobody sees the table halfway. An append can add
columns on the way in, with `evolve = TRUE`, and that is one commit with
the rows.

In a table of format version 3 a column can have a default, for the rows
that are there and for later ones that say nothing. That lets a new
column be `required`:

``` r

staff <- icebergr_create_table(catalog, "shop.staff", data.frame(name = character()), format_version = 3)
staff <- icebergr_append(staff, data.frame(name = c("Ada", "Ben")))
staff <- icebergr_update_schema(
  staff,
  add = data.frame(role = character()), default = list(role = "barista"), required = "role"
)
staff <- icebergr_append(staff, data.frame(name = c("Cem", "Dee"), role = c("baker", "barista")))
staff <- icebergr_append(staff, data.frame(name = "Eva"))
icebergr_collect(staff)
#> # A tibble: 5 × 2
#>   name  role   
#>   <chr> <chr>  
#> 1 Ada   barista
#> 2 Ben   barista
#> 3 Cem   baker  
#> 4 Dee   barista
#> 5 Eva   barista
```

**Partitioning** can change as the table grows. The files that are there
stay as they are and are still found by their old partitions; what is
written from now on follows the new ones:

``` r

orders <- icebergr_update_partitions(orders, add = "bucket(4, id)")
orders <- icebergr_append(orders, data.frame(
  id = 6:7, channel = "web", product = "filter", amount = "3.50",
  day = as.Date("2026-08-03")
))
icebergr_partitions(orders, all = TRUE)[, c("spec_id", "name", "transform", "data_files")]
#> # A tibble: 3 × 4
#>   spec_id name        transform data_files
#>     <int> <chr>       <chr>          <dbl>
#> 1       0 day_month   month              4
#> 2       1 day_month   month              2
#> 3       1 id_bucket_4 bucket[4]          2
```

**A bad load** is undone by
[`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md),
which goes back to an earlier snapshot, and
[`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
names a state to keep.
[`vignette("time-travel")`](https://pursuitofdatascience.github.io/icebergr/articles/time-travel.md)
has both.

**Sort order** and **format version** round this out:
[`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md)
replaces the order files are written in, and
[`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md)
moves a table to version 2, which every engine of today reads, or to
version 3, which adds defaults, more types and numbers that rows keep:

``` r

staff <- icebergr_upsert(staff, data.frame(name = "Ben", role = "baker"), by = "name")
#> Updated 1 row.
#> ℹ 1 file written again.
changes <- icebergr_scan(staff, select = c("name", "role", "_row_id", "_last_updated_sequence_number"))
icebergr_collect(changes)
#> # A tibble: 5 × 4
#>   name  role    `_row_id` `_last_updated_sequence_number`
#>   <chr> <chr>     <int64>                         <int64>
#> 1 Cem   baker           2                               2
#> 2 Dee   barista         3                               2
#> 3 Eva   barista         4                               3
#> 4 Ben   baker           1                               4
#> 5 Ada   barista         0                               1
```

An update leaves a row its `_row_id` and notes the commit, so a program
can tell a row that changed from a new one.
[`vignette("types")`](https://pursuitofdatascience.github.io/icebergr/articles/types.md)
has the types.

### Registering a table someone else wrote

A `directory` catalog finds tables by path. A `memory` catalog keeps no
registry, so a table it did not create in this session is added with
[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md),
from the table’s directory:

``` r

memory <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(memory, "shop")
again <- icebergr_register_table(memory, "shop.orders", file.path(warehouse, "shop", "orders"))
icebergr_count(again)
#> [1] 8
```

Given a directory, icebergr picks the metadata file with the highest
version, which is the table’s current state. It goes by the version in
each file’s name, never by modification time, which copying, syncing or
restoring a warehouse reorders; registering an older file and appending
from it would fork the table.

The file has to sit inside the catalog’s warehouse, which is what the
default, `confine = TRUE`, requires. A metadata file names absolute
paths for its data, so one from an untrusted source reads whatever its
author chose. For such a table, `confine = "strict"` makes sure first
that every file it names is in the warehouse too. Pass `confine = FALSE`
only for a file you trust.

### What is refused, and why that is the design

What icebergr cannot do to a table, it refuses before touching the
warehouse:

``` r

features <- icebergr_spec_support()$features
features[!features$supported %in% TRUE, c("feature", "supported", "reason")]
#> # A tibble: 10 × 3
#>    feature                            supported reason                          
#>    <chr>                              <lgl>     <chr>                           
#>  1 Signed REST requests (AWS SigV4)   FALSE     For the REST catalogs of AWS Gl…
#>  2 Storage keys from the catalog      FALSE     Asked for with each table and r…
#>  3 Row filters and masks of a catalog FALSE     Not applied by this version of …
#>  4 AWS Glue catalog                   FALSE     Requires the optional 'glue' Ca…
#>  5 Object storage (S3)                FALSE     Requires the optional 's3' Carg…
#>  6 Google Cloud Storage               FALSE     Requires the optional 'gcs' Car…
#>  7 Azure Data Lake Storage            FALSE     Requires the optional 'azure' C…
#>  8 Reading a single field of a struct FALSE     iceberg-rust reads a struct col…
#>  9 Hadoop/filesystem catalog          FALSE     Not implemented in iceberg-rust…
#> 10 Table encryption                   FALSE     Not exposed by this version of …
```

That split, refusing loudly here while reading whatever anyone else
wrote, is deliberate. A narrow surface that is correct is worth more
than a broad one that commits something subtly wrong, and the format is
designed so that a client which does not implement a feature can still
read tables that use it (The Apache Software Foundation 2026).

### Checking before you write

``` r

icebergr_table_exists(catalog, "shop.orders")
#> [1] TRUE
icebergr_table_exists(catalog, "shop.nothing_here")
#> [1] FALSE

icebergr_list_tables(catalog, "shop")
#> [1] "orders"  "returns" "staff"   "visits"
```

## References

Armbrust, Michael, Tathagata Das, Sameer Paranjpye, et al. 2020. “Delta
Lake: High-Performance ACID Table Storage over Cloud Object Stores.”
*Proceedings of the VLDB Endowment* 13 (12): 3411–24.
<https://doi.org/10.14778/3415478.3415560>.

Armbrust, Michael, Ali Ghodsi, Reynold Xin, and Matei Zaharia. 2021.
“Lakehouse: A New Generation of Open Platforms That Unify Data
Warehousing and Advanced Analytics.” *Proceedings of the 11th Conference
on Innovative Data Systems Research (CIDR)*.
<https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf>.

Jain, Paras, Peter Kraft, Conor Power, Tathagata Das, Ion Stoica, and
Matei Zaharia. 2023. “Analyzing and Comparing Lakehouse Storage
Systems.” *Proceedings of the 13th Conference on Innovative Data Systems
Research (CIDR)*. <https://www.cidrdb.org/cidr2023/papers/p92-jain.pdf>.

The Apache Software Foundation. 2026. *Apache Iceberg Table Spec*.
Apache Iceberg documentation. <https://iceberg.apache.org/spec/>.

Thusoo, Ashish, Joydeep Sen Sarma, Namit Jain, et al. 2009. “Hive: A
Warehousing Solution over a Map-Reduce Framework.” *Proceedings of the
VLDB Endowment* 2 (2): 1626–29.
<https://doi.org/10.14778/1687553.1687609>.

Zeng, Xinyu, Yulong Hui, Jiahong Shen, Andrew Pavlo, Wes McKinney, and
Huanchen Zhang. 2023. “An Empirical Evaluation of Columnar Storage
Formats.” *Proceedings of the VLDB Endowment* 17 (2): 148–61.
<https://doi.org/10.14778/3626292.3626298>.
