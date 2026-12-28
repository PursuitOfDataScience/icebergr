# Changelog

## icebergr 0.4.0

Rows can now be deleted, updated and replaced, on branches as well, and
a table can be compacted, repartitioned and upgraded to format version
3. Reading is several times faster, and what other engines write reads
as they mean it. **Please update if you write tables with 0.3.0 or
earlier.** The first section says why.

Built on the development branch of `iceberg-rust`, 327 commits after
0.11.0, with the small patches that are listed in `DEVELOPMENT.md`.

### Tables that earlier releases could destroy

Each of these left a table that nobody could read, or lost a part of it,
and some of them reported success. **`icebergr_check(tbl)` says whether
a table was hit**, and its help page what to do then.

- **Partitioning by a column whose name has a dot in it.**
  `icebergr_write(catalog, "db.iris", iris, partition_by = "Petal.Width")`
  reported success, and every later read and append failed with “Invalid
  field name”. So it did with a space, a hyphen, an accent or a leading
  digit, with every transform, and after an append to a table that
  another engine had partitioned by such a column. The names are now
  written as Java writes them, and **a table that 0.3.0 left unreadable
  opens again**, with every row.
- **An append to a REST or Glue catalog whose answer got lost.** A
  server can make a change and then fail, or a proxy in front of it, or
  the connection drops. icebergr took that for a refusal and deleted the
  data files, which the table named by then, and no engine could read it
  any more. Now it looks at the table before it reports a failure. If
  the change is there, the call succeeds. If nobody can say, the data
  files stay and the error, of class `icebergr_commit_unknown`, names
  them.
  [`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
  takes a table that was hit back to before that append.
- **The same in a `directory` catalog on NFS**, which can lose the
  answer to a link that it made. On a filesystem without hard links, a
  full disk could leave a new version cut short, and the table did not
  open.
- **A change from a computer whose clock is behind** could leave a
  `directory` table that did not open. A new version is now read back
  before it becomes the table, and the error names the clock.
- **Changes to one `memory` table by two processes** could each make the
  same version, and one of them was lost. Only an append noticed. Now
  every change does.
- **A property with an accented letter in Latin-1** left a table that
  did not open, and so did one that `icebergr_append(properties = )`
  gave to a snapshot. Every name and setting is converted to UTF-8 now,
  as the text in a column was.
- **An append to a format version 1 table deleted its tags and
  branches**, and in every version the retention settings of `main`.
- **A handle to a table that had been dropped and made again** under the
  same name wrote into the new table, and matched the columns by number.
  It is refused.

### Breaking changes

- **An append stores each value as it is, or is refused.** `1.5` into an
  `int` column used to become `1`, `2` into a `boolean` one `TRUE`,
  `1.239` into a `decimal(9, 2)` one `1.24`, a `POSIXct` into a `date`
  one its day, and a `Date` into an `int` one a number of days, all
  without a word. Each is now an error that names the column, the row
  and the value, before anything is written. `cast = "lossy"` in
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md)
  and
  [`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
  does what 0.3.0 did.
- **`NaN` is stored as `NaN`**, not as a missing value, so
  [`is.nan()`](https://rdrr.io/r/base/is.finite.html) in a filter finds
  it and other engines see it. `NA` is still a missing value.
- **A `long` inside a list or a map reads as `integer64`**, as it does
  in a column of its own, and not as a double that rounds it.
- **nanoarrow 0.10.0 or later is required**: earlier versions stored
  every 64-bit integer in a list as 0.
- **A read uses the table’s columns as they are now.** A column added
  after the last write is there at once, `NA` in every row, where it
  used to appear with the next write. A dropped or renamed column is
  gone or renamed at once, too. A read of a snapshot, a tag or a time
  shows the columns the table had then.
- **`icebergr_catalog("rest")` contacts the server**, so a wrong address
  or a rejected credential is an error there rather than at the first
  table.
- **An argument that
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  does not have is an error.** `icebergr_collect(tbl, limit = 10)` read
  the whole table without a word. A `limit` belongs to
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).
- **A name with an empty level is an error**: `"a..b"` and `".events"`
  were read as `"a.b"` and `"events"`, so a typo could create or drop
  the wrong table.
- A struct column that a table is made with is optional, as every other
  column, unless `required` names it.
- The bounds of a text column in `icebergr_files()$column_stats` are the
  text, and no longer have quotes around it. `summary()$last_updated` is
  the time of the last change of any kind, and not of the last append.
- **A REST catalog does not follow a redirect to another address.** It
  used to take the credential along, over plain HTTP if the redirect
  asked for that. A redirect that stays on the same scheme, host and
  port still works.
- **A table of which a catalog shows an account only a part is
  refused**, with an error of class `icebergr_restricted`. A REST
  catalog can say that some rows are to be left out or some columns
  masked, and leaves that to the reader. icebergr showed everything that
  it could read. Rows can still be appended to such a table.
- In a vector each element is one level of a name: `c("a.b", "c")` is
  the table `c` in the namespace `a.b`, and was `c` in `b` in `a`.
- **A `uri` with a user name or password in it is refused**, and so is
  any other address among the properties. It was saved with the catalog
  by [`saveRDS()`](https://rdrr.io/r/base/readRDS.html) and shown by
  [`str()`](https://rdrr.io/r/utils/str.html). Use
  `ICEBERGR_REST_CREDENTIAL`, or `header.Authorization` for HTTP basic
  authentication.
- `iceberg-version` is one of the names that
  `icebergr_append(properties = )` refuses, since Iceberg writes it into
  a snapshot itself now.
- **`names(tbl)`, `length(tbl)` and `tbl$name` are about a table’s
  columns**, and those of a scan. They used to be about the parts that
  icebergr keeps in a handle. `tbl$amount` reads the column, and a name
  that is not one is an error, where it was `NULL`.
- **A handle that comes back from
  [`readRDS()`](https://rdrr.io/r/base/readRDS.html), or arrives in
  another process, reads the same rows as before**, for as long as the
  table has that snapshot. It used to read whatever the table had by
  then.
  [`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
  does that.
- **Rows come back in the order in which they were appended**, and in
  the same order each time. They used to come in the order in which the
  files happened to arrive. Iceberg promises no order, though, and an
  update or a compaction moves rows, so sort the result where it
  matters.

### New features

- **Rows can be deleted, replaced and updated**, each time in one commit
  that every engine reads:
  - `icebergr_delete(tbl, amount < 0)` deletes the rows for which a
    condition is `TRUE`.
  - `icebergr_overwrite(tbl, data)` replaces every row, those that
    `where` names, or with `partitions = "dynamic"` each partition that
    `data` has rows for. `icebergr_write(mode = "overwrite")` does it to
    a table that may not be there yet.
  - `icebergr_upsert(tbl, data, by = "id")` updates the rows that have
    the same key, adds the others, and leaves alone what is equal
    already.

  The snapshots before still have the old rows. If another writer has
  changed the same rows since the table was opened, nothing happens and
  the error says so, or the change is made again to the table as it is
  by then, with `conflict = "retry"`.
- **Rows can be written to a branch**, with `branch` in every function
  that writes, and looked at before anybody else sees them.
  [`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md)
  publishes them.
- **[`icebergr_add_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_add_files.md)
  makes existing Parquet files part of a table** where they are, without
  copying a row: a folder that `arrow::write_dataset()` wrote, or the
  files of a Hive table. Only the end of each file is read, and one that
  not every engine could read as part of the table is refused, with the
  reason.
- [`icebergr_check()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_check.md)
  says whether a table is intact: it reports each file that is missing,
  damaged or not of the size that the table has for it, two versions
  made at the same time, and what an earlier release of icebergr left
  wrong. It works on a table that does not open as well.
- **Columns can be renamed, widened, moved, documented and made
  optional**, all in one commit and without rewriting a file: `rename`,
  `types`, `move`, `doc` and `optional` in
  [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md).
  `identifier` names the columns that identify a row, and
  [`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
  shows them.
- **[`icebergr_update_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_partitions.md)
  changes how a table is partitioned** while it is in use. The files
  that are there stay as they are, and a filter finds them by their old
  partitions. A printed table says how many files are under which
  partitioning, and so does `icebergr_partitions(tbl, all = TRUE)`.
- **Tables of format version 3 are created and changed**, with what that
  version adds. `icebergr_create_table(format_version = 3)` makes one,
  and `icebergr_upgrade_format(tbl, 3)` makes one of a table that is
  there. Version 2 stays the default, because fewer programs read
  version 3.
  - **A column can have a default**: `default = list(status = "new")` in
    [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
    is for the rows that are there and for new ones that say nothing.
    With a default, a new column can be `required`.
  - **A row has a number that it keeps** when it is updated or moved to
    another file. `select` takes it as `_row_id`, and as
    `_last_updated_sequence_number` the commit that changed the row
    last.
  - **`variant` columns** have values of any shape, and are JSON text
    in R. **`geometry` and `geography` columns** have places, as
    well-known binary, which sf and wk read. DuckDB gets them as its own
    types. A column that has no values yet can be `unknown`, and gets
    its type when it is known.

  [`vignette("types")`](https://pursuitofdatascience.github.io/icebergr/articles/types.md)
  has examples.
- **A program can read only what is new**:
  `icebergr_scan(tbl, after = seen)` reads the rows that were appended
  after a snapshot, from the files that were added since. If rows were
  deleted or replaced in the meantime, that is an error of class
  `icebergr_not_incremental`, so that nothing is missed.
- **R can evaluate what Iceberg cannot**: with `unsupported = "local"`
  in
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md),
  or `options(icebergr.unsupported = "local")`, a filter such as
  `day == today & a > b` skips the files of other days, and R looks at
  the rows that are left. A message says which part that is. dplyr’s
  [`filter()`](https://dplyr.tidyverse.org/reference/filter.html)
  follows it.
- **A filter can name a field of a struct**, `place$lat > 45`, and files
  are skipped for it.
- A filter can use
  [`between()`](https://dplyr.tidyverse.org/reference/between.html),
  [`xor()`](https://rdrr.io/r/base/Logic.html),
  [`is.finite()`](https://rdrr.io/r/base/is.finite.html),
  [`is.infinite()`](https://rdrr.io/r/base/is.finite.html),
  `grepl("^text", x)`, `%notin%` (R 4.6), dplyr’s
  [`if_any()`](https://dplyr.tidyverse.org/reference/across.html) and
  [`if_all()`](https://dplyr.tidyverse.org/reference/across.html), and
  `NA` in a set. dplyr’s
  [`filter_out()`](https://dplyr.tidyverse.org/reference/filter.html)
  works too.
- **A table is a data frame that has not been read.**
  [`names()`](https://rdrr.io/r/base/names.html),
  [`dim()`](https://rdrr.io/r/base/dim.html) and
  [`str()`](https://rdrr.io/r/utils/str.html) say what it has,
  `tbl$amount` reads one column, and an editor completes the columns’
  names after the `$`. The same goes for a scan.
- **More of dplyr**:
  [`rename()`](https://dplyr.tidyverse.org/reference/rename.html),
  [`rename_with()`](https://dplyr.tidyverse.org/reference/rename.html),
  [`relocate()`](https://dplyr.tidyverse.org/reference/relocate.html)
  and `select(new = old)` read nothing,
  [`distinct()`](https://dplyr.tidyverse.org/reference/distinct.html)
  and [`count()`](https://dplyr.tidyverse.org/reference/count.html) take
  expressions and read only the columns that they name, and
  [`glimpse()`](https://pillar.r-lib.org/reference/glimpse.html) works.
  A verb that needs all of the rows, such as
  [`mutate()`](https://dplyr.tidyverse.org/reference/mutate.html) or a
  join, says how to go on. See
  [`?icebergr_dplyr`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_dplyr.md).
- **[`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md)
  hands a table to DuckDB**, or what a scan returns of it, for SQL and
  for all of dplyr’s verbs. The rows do not pass through R’s memory, and
  every column keeps its exact type.
- **[`icebergr_cite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
  writes a citation of the rows that were read**: the table, the
  snapshot, a checksum, and the code that reads them again.
  [`icebergr_verify()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
  tells anybody who has the citation whether they have the same rows.
  The new
  [`vignette("reproducible")`](https://pursuitofdatascience.github.io/icebergr/articles/reproducible.md)
  shows both.
- **Tables work in a targets pipeline**: with
  `format = icebergr_tar_format()`, what depends on a table runs again
  when the table has changed, and only then.
- **A long call says how far it has got**, on one line and in
  interactive sessions only, once it has taken two seconds.
  `options(icebergr.progress = FALSE)` turns that off. Ctrl-C ends a
  long
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  at once.
- **Tags and branches**:
  [`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
  names the snapshot that an analysis used and keeps it readable,
  [`icebergr_create_branch()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
  makes a branch, and
  [`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
  drops either.
- **[`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
  goes back to an earlier snapshot.** It deletes nothing, so that can be
  undone as well.
- **Files that nothing needs any more can be deleted.**
  `icebergr_expire_snapshots(delete_files = TRUE)` deletes those that
  only the expired snapshots needed, and
  [`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md)
  what failed writes and earlier expiries have left behind. It only
  lists them unless `dry_run = FALSE`. Until now nothing that icebergr
  did to a table gave space back.
- **[`icebergr_compact()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_compact.md)
  puts small files together.** A table that a job appends to every hour
  is slow to read after a year, because every read opens thousands of
  files. It writes the rows of files that are far too small or too large
  again, in the table’s sort order if it has one, and those of files
  with rows that another engine has marked as deleted. No row changes,
  others can go on appending meanwhile, and a program that follows the
  table’s changes sees no new rows. It only says what it would do unless
  `dry_run = FALSE`.
- The table property `write.metadata.delete-after-commit.enabled` is
  followed in a `directory` catalog too, and deletes old metadata files.
  After many commits they are most of what a table takes on the disk.
- The new
  [`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
  says when to use these, with a function that does all of it.
- **The keys to the storage that a REST catalog hands out are used**,
  and renewed before they end, so that a large table can take longer to
  read or to write than a key lasts. Most catalogs give each account a
  key for one table and an hour. With them, a table in S3, Google Cloud
  Storage or Azure needs nothing but the token for the catalog.
- **AWS’s own REST catalogs work**, that of Glue and that of S3 Tables.
  They want each request signed, and icebergr signs with the AWS key
  that the computer has. This takes a build with the feature `s3`, such
  as the r-universe binaries.
- **[`?icebergr_first_connection`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
  is for a catalog that others run**: what to ask them for, the
  addresses of nine products, and what to do about certificates and
  proxies. The usual mistakes, such as a wrong address, no token, an
  authority that is not known or no key to the storage, are now errors
  that say what to do.
- A REST catalog that says that it is busy is asked again, for up to
  half a minute. The property `rest.client.max-retries` is for more or
  less patience.
- A name with a dot in it can be used: `c("db", "a.b")` is the table
  `a.b`. If a table is not found and a dot may be the reason, the error
  says so.
- `icebergr_register_table(confine = "strict")` registers a table only
  if every file that it names is in the warehouse, for one from somebody
  that you have no reason to trust.
- `evolve = TRUE` adds the columns and the rows in one commit, so that
  nobody sees the columns without the rows, and a failed append leaves
  the columns as they were.
- [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md)
  has a column `deleted_records`. A count that a writer left out because
  it was zero is 0, and no longer `NA`.
  [`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
  has the columns `identifier`, `initial_default` and `write_default`.
- **[`icebergr_sitrep()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_sitrep.md)
  shows what a report of a problem should say**: versions, what this
  build has, threads, time limit, whether HTTPS works, and the names of
  the settings that are set, never what they hold.

### Faster

Measured against 0.3.0, on 2 million rows and 10 columns, two of them
text. A number is the median of 32 pairs of measurements in new R
processes, with its 95% interval and the worst pair.

- **[`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  is 7.2 times faster** (6.4 to 7.8, worst 5.5), and takes 0.32 seconds
  where it took 2.34. Text of which most values differ becomes R’s
  strings when it is first used: with that included, it is 1.3 times
  faster (1.2 to 1.3, worst 1.2), and without the text columns 1.6 times
  (1.5 to 1.6, worst 1.4).
- **[`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
  is 7.1 times faster** with a small function (6.8 to 7.6, worst 6.1),
  an Arrow stream 2.1 times (2.1 to 2.2, worst 1.9), and a filter that
  keeps every other row 3.2 times (3.2 to 3.3, worst 2.9). Files are
  read and decoded by two threads, and the next batches while R is busy
  with the first. `ICEBERGR_WORKER_THREADS` gives it more threads.
- A batch has up to 8,192 rows and not 1,024, unless the rows are large
  or `batch_size` says so, so that
  [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
  calls its function less often.
- **`%in%` with a long set takes no longer than with a short one**, and
  skips the files that have none of its values. Each row used to be
  compared with each value. Finding 5,000 integers went from 8.0 to 0.11
  seconds (75 times; 73 to 77, worst 60), and finding 1,000 strings from
  10.6 to 0.11 (98 times; 95 to 102, worst 85).
- **`limit` and [`head()`](https://rdrr.io/r/utils/head.html) read no
  more than they need**: only the files that have the first rows, and of
  those only the pages. A `limit` used to plan and open every file.
- **Many small appends slow a table down far less.** Once it has 100
  lists of files (manifests), an append puts them together, as Java’s
  Iceberg does. The one after 500 others is 3.6 times faster (3.1 to
  3.9, worst 1.7). The table properties
  `commit.manifest.min-count-to-merge` and
  `commit.manifest-merge.enabled` are followed.
- **A large result takes less memory**, and what is no longer needed
  goes back to the system. To collect 4 million rows took 634 MB at most
  and 320 MB afterwards, where 0.3.0 took 868 MB and kept them. A scan
  in batches reads up to 128 MB ahead, and takes 300 to 450 MB however
  large the table is, where it took 130 to 210.

### Errors that a program can handle

- **Errors have classes**, so
  [`tryCatch()`](https://rdrr.io/r/base/conditions.html) can act on one
  without reading its message: `icebergr_not_found`,
  `icebergr_already_exists`, `icebergr_concurrent_commit`,
  `icebergr_commit_unknown`, `icebergr_permission`,
  `icebergr_unsupported`, `icebergr_timeout`, `icebergr_http_error` and
  more, and `icebergr_error` for every error of this package. See
  [`?icebergr_errors`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md).
- An error knows which table and which snapshot it is about, as
  `e$table` and `e$snapshot`, and names the function that you called,
  not one that icebergr calls inside it.
- An error from a server says what the server said, and no longer prints
  its headers and its whole answer. They are in the condition, as
  `status`, `headers` and `response`.
- **A table that icebergr cannot read says why**, that its data is
  intact, and what does read it: one with ORC or Avro files, of a format
  version or with a type that is newer than this release, or encrypted.
  It used to look like a damaged file.

### Bug fixes

#### Filters and appends that gave wrong answers

- **`filter = x == v` on a `double` column missed about one value in
  five**, and `%in%` as well, whenever `v` has many digits, such as
  `0.1 + 0.2`: the number was read back one unit off in its last place
  on the way to the scan. 0.3.0 and earlier have this bug.
- **A filter could lose every row of a large append with long text in
  it.** Where some values of a text column are longer than 64 bytes and
  an append has more than 1,048,576 rows, the file could be given the
  bounds of its shorter values only, and then `x == "a"` found nothing.
  Other engines skip such a file as well.
  [`icebergr_check()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_check.md)
  finds the ones that 0.3.0 and earlier wrote.
- **`limit` was ignored when a scan was appended, streamed or read in
  batches**: `icebergr_append(tbl, icebergr_scan(other, limit = 5))`
  copied the whole table.
- **Lists of 64-bit integers were stored as zeros.**
- A bound that a column cannot hold is answered as R answers it:
  `id < 3e9`, `id == 1.5` and `id < Inf` on an `int` column, or
  `amount == 1.239` on a `decimal(9, 2)` one. They were refused, or
  rounded first and wrong.
- A `POSIXct` is stored to the nearest microsecond. One in seventy came
  back a microsecond early. A time of day comes back equal to what was
  written.
- A filter on a date or a time before the year 1000 or after 9999 works.
- **Accented letters were stored as `<c3><a9>` where R runs in the C
  locale**, as it does under `cron` and in many batch systems, and a
  filter with one in it found nothing. R does not know there what text
  is in. Text that can be UTF-8 is taken as that now, and any other is
  an error.

#### Wrong rows from tables that another engine wrote or changed

- **Renamed or moved columns came back with each other’s values** when
  the new names and positions no longer matched the old. The same
  happened to fields moved inside a struct.
- **A filter on a widened column dropped rows** (`int` to `long`,
  `float` to `double`) from every file written before the change, and
  [`icebergr_count()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_count.md)
  counted without them.
- **Tables migrated from Hive, or built with Spark’s `add_files`**: a
  filter on the partition column found nothing, old `INT96` timestamps
  read as `NA`, and nested columns as `NULL`.
- **Files with timestamps in milliseconds or nanoseconds**, which
  `add_files` takes as they are: a filter lost their rows, and the
  column was refused or read as 1970.
- A file whose column has another type than the table says is an error
  that names both. The column used to read as `NA`.
- A column with a default value, in format version 3, was filtered as if
  it were `NA` in the files older than the column.
- A filter on a time before 1970 lost rows from the last second of a
  day, where the table is partitioned by `day()`. That includes tables
  written by icebergr.
- [`startsWith()`](https://rdrr.io/r/base/startsWith.html) found nothing
  after an accented letter where the column is partitioned by
  [`truncate()`](https://rdrr.io/r/base/seek.html).
- A filter on a partition column whose name Avro has to escape, such as
  `event-type`, found nothing.

#### Tables that did not open, or did not take an append

- **A partitioned table could not be created on a REST server built on
  Iceberg’s Java library**, which is most of them: “Cannot parse missing
  int: spec-id”.
- **A field added inside a struct made the whole column unreadable**,
  whether `icebergr_update_schema(parent =)` or another engine added it.
- A table could not be read once another engine had deleted rows of it
  by a field inside a struct.
- **A table could not be read once it had dropped a column that it used
  to be partitioned by**, and an append was refused where the
  partitioning had been removed.
- A table can be made from any Arrow stream whose values Iceberg can
  hold: with a time zone other than UTC, which is what DuckDB sends, or
  with times in seconds, milliseconds or nanoseconds, half floats, or
  decimals of another width. A type that it cannot hold is refused by
  the column’s name, with the `types` that would store it.
- [`icebergr_update_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_namespace.md)
  works on a REST catalog.
- A new column cannot have a name that Iceberg keeps for metadata, such
  as `_file`, because Spark does not read a table that has one.
  Selecting such a column from another writer’s table gave the metadata
  and gives the column now.
- A format version 3 table did not open if it had an `unknown`,
  `geometry` or `geography` column, or if it had been a version 1 table
  once. A filter on a `decimal` column partitioned by
  [`truncate()`](https://rdrr.io/r/base/seek.html) failed.
  [`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md)
  failed on a time with a zone before 1970.
- On Glue, a table with a `POSIXct` column could not be created or
  appended to.
- On a REST catalog, a namespace inside another could be created and
  then not used, where the server asks for a separator of its own.
- On a REST catalog, dropping a column that was just added failed, and
  so did going back to an earlier sort order: “Cannot set last added
  schema”.

#### Credentials and connections

- **This computer’s own sign-in to AWS, Google or Azure could go to any
  address that a REST catalog named.** 0.3.0 kept the `AWS_*` variables
  from such an address, and then, where there was no key, the client for
  the storage looked for one by itself. A token for Google or Azure
  travels with the request, so a catalog could have collected it. What
  is found on the computer now goes to Amazon, Google and Microsoft
  only, and to an address that you have named yourself.
- A `uri` with a slash at its end works. It was asked for with two,
  which most servers answer with 404.
- **A session on a REST catalog outlives its first token.** With
  `ICEBERGR_REST_CREDENTIAL`, icebergr asks for the next token before
  the last one ends. Every call used to be refused once the first had
  expired, often after an hour, in tables that were already open too.
- **An append to S3, Google Cloud Storage or Azure gets through a slow
  connection.** A file goes up in pieces of 8 MiB, and each has 30
  seconds. 32 MB in one piece used to fail on a connection that sends 2
  MB per second.
- **A credential does not travel over plain HTTP by any of the ways it
  still could**: to `gcs.service.host`, `adls.authority-host` or any
  other address among the properties, to an address that the server
  names in its configuration, or to an `abfs://` or `wasb://` location.
  Those two are now reached over HTTPS, as in Java.
- `ICEBERGR_ADLS_CONNECTION_STRING` works. It was read, and then
  refused.
- A blank before an address, as a copied one can have, does not hide it
  from the checks for a password in it and for a credential over plain
  HTTP.

#### Data frames that failed

- **Ordered factors, plain lists and lists of factors, dates, times,
  data frames and lists are written**, at any depth, with or without
  vctrs. A list of data frames with the columns `key` and `value` fills
  a `map` column.
- What Iceberg has no type for is refused by the column’s name, with
  what to do about it, before a table is made or a file written: complex
  numbers, matrices (in a list as well, where they lost their shape),
  value labels from SPSS or Stata, durations, infinite dates and times
  of day outside a day.
- More than 2 GB of text in one column can be appended.
- A column may have any name, `...` and `_file` too.
- [`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
  creates a table from a scan, a table or an Arrow stream, as its help
  page said. If the rows cannot be written, it leaves no empty table
  behind.
- **A struct column can be added to a table**, with
  [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
  or `evolve = TRUE`. It was refused as required, whatever it held.
- `evolve = TRUE` adds the new columns of an Arrow stream and of a scan
  too.
- `types`, `required` and `doc` reach the fields inside a column:
  `"place.lat"`, `"tags.element"`, `"scores.value"`. A name in one of
  them that is in neither the data nor the table is an error, where
  [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
  ignored it.
- Text that is not UTF-8 is refused by its column and row, and in a
  column’s name as well. A name used to end in a Rust panic, and R 4.2
  had each such byte stored as its number, `<e9>`.
- Row names were dropped without a word, and are now with one.
- [`select()`](https://dplyr.tidyverse.org/reference/select.html) on a
  table knows the columns’ types, so `where(is.numeric)` works in it.
  `filter(.by =)` and `slice_head(by =)` are refused instead of ignored.
- `icebergr_create_table(format_version = 1)` makes a version 1 table on
  a REST catalog too, where the server allows it.

#### Values that R cannot hold

- Text with a NUL byte, which other engines can write, is an error that
  names its column. It was cut off there.
- The smallest `int` and the smallest `long` are `NA` in R, and
  collecting one now warns, with the name of the column.

#### Other fixes

- **A data frame is sorted by the table’s sort order exactly**, whatever
  the type of the column and also through a transform, and its files say
  so. Numbers above 2^53 were compared as doubles.
- The table’s own settings for Parquet files are followed:
  `write.parquet.*`, such as the size of a row group, and
  `write.metadata.metrics.*`. A setting for other engines, such as
  `write.distribution-mode`, is stored, with a message.
- `{{ }}` works in
  [`filter()`](https://dplyr.tidyverse.org/reference/filter.html),
  [`pull()`](https://dplyr.tidyverse.org/reference/pull.html) and
  [`count()`](https://dplyr.tidyverse.org/reference/count.html), so they
  can be called from a function. `pull(name = )` could pair a value with
  another row’s name, and `count(wt = )` takes an expression.
- A filter works where `options(OutDec = ",")` is set.
- **Several processes can write their first tables at the same moment**,
  into a namespace or a table that is not there yet. All but one of them
  failed with “File exists” or “already exists”, because the first had
  made it after they had looked.
- A change that is refused leaves no file behind. The manifests that it
  had written stayed.
- Dropping a table from a `directory` catalog removes what expired
  snapshots and failed writes had left, so that a table of that name can
  be created again. A file that is not Iceberg’s stays and is named.
- A local path can be written as `file:/dir`, as Java does it, or
  `file:///dir`.
- A local warehouse can have a backslash in its name, where the system
  allows that.
- A column of very long texts is read in batches that it fits into. More
  than 2 GB of it in one batch was an error.
- [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
  and
  [`icebergr_count()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_count.md)
  keep only a few batches in memory. R does not know how large a batch
  is, and could keep hundreds that it no longer used.
- A handle that cannot be opened again gives the reason.
- [`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md)
  and
  [`icebergr_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_sort_order.md)
  name a field inside a struct column in full, as `s.a`. It was `a`,
  which may be another column.
- An error in creating the table for
  [`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)
  no longer prints the function and all of the data.
- HTTPS on a machine without root certificates, such as a small
  container, is an error that says how to get them. It was a Rust panic
  with S3.
- The package can be installed by `root` in a container without real
  root rights, as Podman and Apptainer run them. Unpacking the sources
  of the crates failed there.
- **Ctrl-C ends an append while it writes**, and removes what it wrote.
  It used to be ignored, and the append was committed. An append that
  runs out of time (`ICEBERGR_TIMEOUT_SECONDS`) no longer leaves its
  files behind.
- A filter on a `time` column works.
- `partition_by` and `sort_by` take a column’s name as it is, so one
  that is not valid R, such as `"event-type"`, no longer needs
  backticks.
- On Windows, a row whose partition value has a `*` in it or ends in two
  dots can be written. Windows has no directory of such a name.
- icebergr can be installed from source on Windows for ARM.
- On Windows, icebergr loads again when it is built with Rust 1.101 and
  Rtools45. Loading it ended in “A dynamic link library (DLL)
  initialization routine failed”, because Rtools’ linker has Windows
  move the offsets by which that release of Rust finds its thread-local
  variables.

## icebergr 0.3.0

CRAN release: 2026-12-18

icebergr becomes a complete everyday client. It writes partitioned
tables, manages catalogs, namespaces and tables, maintains tables
(properties, columns, snapshot expiry, sort order, format version), and
hands data to Arrow and dplyr without a detour through a data frame. A
new `directory` catalog makes local and shared-filesystem warehouses
persistent and safe for several writers at once. A REST catalog now
works out of the box, every Iceberg type reads back exactly or says why
not, and the r-universe binaries reach S3, Google Cloud Storage and
Azure. Built on `iceberg-rust` 0.11.

### Breaking changes

- **Partitioned tables are appended to** rather than refused. Each row’s
  partition values are computed with the table’s own transforms.
- **A `uuid` column reads as character, and a `fixed` or `binary` column
  as a `blob`**, where collecting either used to fail.
- **A `POSIXlt` column is written as a timestamp**, where a tibble
  holding one created a `struct` of its components.
- `icebergr_append(compression = NULL)` is the new default, and means
  the table’s `write.parquet.compression-codec` property, which is
  `"zstd"` unless the table says otherwise. The table’s other `write.*`
  properties now govern the files too.
- **A handle restored with
  [`readRDS()`](https://rdrr.io/r/base/readRDS.html), or sent to a
  parallel worker, reconnects** on first use, reading credentials from
  the environment, rather than failing with `icebergr_dead_handle`. A
  catalog given a credential through `...` keeps no recipe and still
  fails, saying why.
- In a filter, `!!` is rlang’s injection operator, as in dplyr. Write a
  double negation as `!(!x)`.
- [`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md)
  gains an `is_default` column and `all = TRUE` for every spec;
  [`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
  gains `file_format`, `spec_id`, `partition`, `delete_file_count` and
  `delete_files`.
- nanoarrow 0.8.0 or later is required: earlier versions could not read
  a map column, and mixed up rows and columns for a struct nested in a
  struct.

### Bug fixes

- **A REST catalog could not open any table with the default
  `storage = "auto"`.** Listing worked, and then
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md)
  failed with “StorageFactory must be provided”, for every REST catalog
  that names its warehouse rather than giving a URL, which is the common
  case. Storage now follows each file’s location, so a table on a local
  path reads from disk and one in object storage from that store; a
  store the build lacks is reported at the first file that needs it,
  naming the location and the build that has it.
- **Decimals lost digits without a word.** A `decimal(38, 2)` amount
  read as a double, which keeps about 15 significant digits.
  `icebergr_collect(decimal = "character")`, or
  `options(icebergr.decimal = "character")`, now reads it exactly, and
  the first time a session rounds such a column, a message says so.
- **Two processes appending through their own `memory` catalogs each
  committed the same version, and one append was lost.** Both reported
  success. Such an append now checks the metadata directory before and
  after committing and stops with an error naming the files. The new
  `directory` catalog commits atomically and prevents it.
- **[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
  chose a table’s “newest” metadata file by modification time** in its
  own example, which copying or restoring a warehouse reorders;
  appending from an older file forks the table. It now takes the table’s
  directory and picks the highest version, refuses two files with the
  same version, and warns when a file named explicitly is not the
  newest.
- **An `hms` column could not create a table**, because nanoarrow infers
  milliseconds and Iceberg’s `time` is microseconds. It is written as
  `time` now. A `difftime` that is not an `hms` is a duration, which
  Iceberg has no type for, and is refused with the alternatives.
- **An append buffered its whole input, and left its Parquet behind when
  it failed part way.** It now streams, batch by batch, after checking
  the incoming columns against the table, and a failure in a later batch
  or at the commit removes every data file it had written.
- **A filter on a `uuid` or `fixed` column failed the whole scan**,
  inside `iceberg-rust`’s page index, and **`%in%` on a `binary` column
  returned no rows** where `==` returned the right one. Both now return
  what R would.
- Fixed upstream in `iceberg-rust` 0.11, and so fixed here: rows with a
  null equality-delete key were dropped from merge-on-read tables, a
  positional delete load could hang, a required field absent from an
  older data file read as null, a table whose old partition spec names a
  since-dropped column could fail to plan, and the date and time
  partition transforms now agree with Java’s.
- `thrift` 0.17 (CVE-2026-43868, in every install through `parquet`) is
  gone: parquet 58.4.2 depends on thrift 0.23.

### New features

#### Catalogs and tables

- **`icebergr_catalog("directory")`**: a local warehouse directory that
  is the catalog. Every table under it is found by its path, in this
  session or the next, with nothing to register. It writes Spark’s
  `HadoopCatalog` layout (`v<N>.metadata.json` and `version-hint.text`),
  which DuckDB’s `iceberg_scan()` reads, and opens tables the `memory`
  catalog wrote. Each commit is an exclusive create of the next metadata
  file, so processes appending to one table at once, on a local disk,
  NFS or GPFS, all land. The right catalog for a Slurm array or a PSOCK
  cluster.
- [`icebergr_drop_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_table.md)
  (with `purge = TRUE` to delete the files),
  [`icebergr_rename_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rename_table.md),
  [`icebergr_drop_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_namespace.md),
  [`icebergr_namespace_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_namespace_properties.md),
  [`icebergr_update_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_namespace.md),
  and `properties` in
  [`icebergr_create_namespace()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_namespace.md).

#### Writing

- **Partitioned tables**: `icebergr_create_table(partition_by =)` takes
  transforms in Spark SQL’s spelling (`"day(at)"`, `"bucket(16, id)"`,
  `"truncate(4, name)"`, a bare column for identity) and names partition
  fields as Java does. Appends compute each row’s values and write one
  set of files per partition, with `max_partitions` as a guard. The
  transforms are checked against the Iceberg specification’s reference
  values, before 1970 included.
- [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
  also takes `sort_by`, `properties`, `types` (Iceberg types R cannot
  infer, such as `uuid`, `decimal(38, 2)` and `fixed[16]`), `required`,
  `doc` and `format_version`.
- **[`icebergr_write()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_write.md)**
  creates a table when it does not exist and appends either way.
- `icebergr_append(evolve = TRUE)` adds new columns to the table first.
  A data frame is sorted by the table’s sort order before it is written.
  Each snapshot records `engine-name` and `engine-version`. A character
  column bound for a `uuid` column is parsed, and a malformed value
  names its row.

#### Maintaining

- [`icebergr_update_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_properties.md),
  [`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
  (add optional columns, drop columns),
  [`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
  (by age, keeping the last few, or by id),
  [`icebergr_upgrade_format()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upgrade_format.md)
  and
  [`icebergr_update_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_sort_order.md).
  Each is one metadata-only commit.

#### Reading and inspecting

- **Arrow out**:
  [`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html)
  on a scan or a table hands it to arrow, DuckDB or any Arrow consumer,
  and
  [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md)
  processes a table larger than memory one batch at a time.
- **dplyr verbs**:
  [`filter()`](https://dplyr.tidyverse.org/reference/filter.html),
  [`select()`](https://dplyr.tidyverse.org/reference/select.html),
  [`slice_head()`](https://dplyr.tidyverse.org/reference/slice.html),
  [`pull()`](https://dplyr.tidyverse.org/reference/pull.html),
  [`count()`](https://dplyr.tidyverse.org/reference/count.html) and
  [`collect()`](https://dplyr.tidyverse.org/reference/compute.html)
  build a lazy scan when dplyr is installed, pushed down as
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  would push it. [`head()`](https://rdrr.io/r/utils/head.html) works
  without dplyr.
- **Filters** take rlang’s `.data` and `.env` pronouns and `!!`
  injection, a boolean column on its own, and raw vectors or blobs
  against `binary` and `fixed` columns.
- `icebergr_scan(ref =)` reads a branch or tag;
  [`icebergr_refs()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_refs.md)
  lists them.
- Metadata columns `_file`, `_pos`, `_spec_id` and `_partition` in
  `select`.
- [`icebergr_files()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_files.md)
  (each live file, with its column statistics),
  [`icebergr_manifests()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_manifests.md),
  [`icebergr_metadata_log()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_metadata_log.md),
  [`icebergr_sort_order()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_sort_order.md),
  [`icebergr_count()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_count.md)
  (from metadata when that is exact), and
  [`summary()`](https://rdrr.io/r/base/summary.html) for a table.
- `icebergr_scan(concurrency =)` tunes how many files are read at once.

### Installation and dependencies

- Built on `iceberg-rust` 0.11.0, with arrow and parquet 58.4.2. The
  rustc floor stays at 1.88: every dependency was checked on 1.88 and on
  1.91, CRAN’s oldest builder.
- **The r-universe binaries include S3, Google Cloud Storage and
  Azure.** From source, choose them with `ICEBERGR_CARGO_FEATURES`
  (`s3`, `gcs`, `azure`, `glue`). The CRAN package stays without them,
  within its size budget, and `icebergr_spec_support()$storage` says
  what a build has. Credentials for GCS and Azure come from
  `ICEBERGR_GCS_*` and `ICEBERGR_ADLS_*` variables.
- An `http://` `s3.endpoint` that is not a loopback address is now
  refused when credentials are set, as an `http://` catalog already was.
- New in Suggests: blob, hms, tidyselect and webfakes. utils is
  imported.

### Documentation

- [`vignette("writing")`](https://pursuitofdatascience.github.io/icebergr/articles/writing.md)
  covers partitioned tables, maintenance and concurrent writers;
  [`vignette("types")`](https://pursuitofdatascience.github.io/icebergr/articles/types.md)
  the exact types;
  [`vignette("catalog-configuration")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md)
  the directory catalog, object storage on r-universe, and restored
  handles;
  [`vignette("time-travel")`](https://pursuitofdatascience.github.io/icebergr/articles/time-travel.md)
  branches, tags and expiry;
  [`vignette("pushdown")`](https://pursuitofdatascience.github.io/icebergr/articles/pushdown.md)
  pronouns, metadata columns and file statistics.

## icebergr 0.2.0

CRAN release: 2026-10-12

No function was gained or lost. This release fixes an append that could
leave a table unreadable, filters that returned the wrong rows without
saying so, including on any table whose schema another engine has
changed, and a hang in forked workers. It stops handing credentials to
things that should not have them, and it installs where 0.1.0 could not:
on Alpine Linux, and with the older Rust toolchain on CRAN’s oldest
macOS builder.

### Bug fixes

- **A filter on a column that older data files lack returned rows R
  would not.** After another engine adds a column, the files written
  before it do not have one, and `iceberg-rust` 0.10 answers a predicate
  on such a file with a fixed value per operator, some of them TRUE:
  `b < 15` returned every row of every older file, each with `b` `NA`,
  and so did `b <= 15`, `!(b > 15)`, `s < "y"` and
  `!startsWith(s, "x")`. Each comparison now also requires a value to be
  present, which is what R and Iceberg’s own null rules both say. Of 100
  random filters over such a table, 15 disagreed with R before and none
  do now.

- **A read made after another engine changed the schema without writing
  checked names against the wrong schema.** An
  `ALTER TABLE ... RENAME COLUMN` makes a new schema current while the
  current snapshot still names the old one, and `iceberg-rust` reads
  with the snapshot’s. `filter` and `select` were checked against the
  table’s current schema instead, so the renamed column could be
  selected by neither name, an added one passed the check and failed in
  planning, and a read that found no rows reported columns one that
  found rows did not. Names now resolve against the current snapshot’s
  schema, and selecting a column only the newer schema has says why it
  is refused.

- **`case_sensitive = FALSE` broke filters on a table with both `id` and
  `ID`.** Each name was resolved to the right column here, then bound
  again by `iceberg-rust`, whose case-insensitive index keeps only one
  of the two, so a filter on the other failed with “Can’t convert
  datum”, or, between columns of the same type, read the wrong one. An
  empty result could also report the wrong one of the pair.

- **A decimal filter value below about 1e-5, or of 1e16 or more, was
  refused** as “exponent notation” although R had written it out in
  full, so a `decimal(18, 8)` column could not be compared with
  `0.00000002` at all.

- **An append to a table registered from a metadata file outside the
  table’s `metadata` directory** wrote its Parquet and then failed to
  commit, leaving the files behind. It is now refused before anything is
  written, as a misnamed file already was. Both checks are now skipped
  for a REST catalog, whose server chooses metadata locations itself and
  may name them as it likes.

- **`icebergr_create_table(location =)` recorded the path as typed.**
  `"~/tables/events"` created a directory literally called `~` in the
  working directory, a relative path left the table readable only from
  there, and `""` tried to create `/metadata` at the filesystem root. A
  local path is now expanded and made absolute, and an empty one is
  refused.

- An infinite `Date` or `POSIXct` in a filter is refused as infinite,
  rather than reaching `iceberg-rust` as a date to parse spelled “Inf”.

- **`icebergr_append(properties =)` could make a table unreadable.** A
  property named `operation` was written as a second `"operation"` key
  in the table’s metadata, after which no engine could load, register or
  append to the table again. Iceberg’s own summary metrics were open to
  it too: a `deleted-records` property was subtracted into
  `total-records`. Every key Iceberg writes into a snapshot summary
  itself is now refused, and so is a name given twice.

- **A timestamp filter was a microsecond out.** Fractional seconds were
  truncated rather than rounded, and the double R holds for a
  microsecond timestamp is often just below it, so `ts == x`, with `x`
  read back from the same table, found no row for most values, and `>=`
  or `<` moved the boundary.

- **A `POSIXlt` filter value or `as_of` was read in the wrong zone.**
  Its wall-clock fields were taken as UTC, so a time from
  `strptime(..., tz = "America/New_York")` filtered or travelled four or
  five hours away from the instant it named.

- **A filter now keeps the rows R would, where `NA` and `NaN` are
  concerned.** It was handed to Iceberg with Iceberg’s semantics, which
  differ from R’s in four ways. `x > 1` matched `NaN`, and only in files
  the scan read, since file statistics leave `NaN` out: of two identical
  `NaN` rows, one could come back and the other not. `is.na(x)` missed
  `NaN`. `x == 0` missed a stored `-0`. And `!(x %in% c(1, 2))` dropped
  the rows where `x` is `NA`, which R keeps because `%in%` is never
  `NA`. Checked against R’s own evaluation of 3,200 random filters over
  columns holding all of these. String ordering still follows Iceberg’s
  byte order, which is R’s only in the C locale.

- **A column on the value side of a filter was read as a local
  variable.** `filter = a > b`, with `b` a column, compared `a` against
  whatever local `b` was in scope, silently. An Iceberg predicate cannot
  compare two columns, so this is now an error that says so.

- **A forked worker hung forever.** After any icebergr call in the
  parent, the first call in a
  [`parallel::mclapply()`](https://rdrr.io/r/parallel/mclapply.html)
  worker waited on runtime threads that do not survive `fork()`, with no
  error, and neither Ctrl-C nor the timeout could end it. It now fails
  at once and points at
  [`parallel::makeCluster()`](https://rdrr.io/r/parallel/makeCluster.html).

- **A data frame naming a column twice lost the second one** on append.
  It is now refused.

- [`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
  accepts an object-storage location such as `s3://...`, which it used
  to refuse as a missing file, and no longer refuses every registration
  on a REST catalog whose `warehouse` is a name rather than a directory.

- A catalog property given as a number or a logical reaches
  `iceberg-rust` in the form it parses: `1e5` as `"100000"` rather than
  `"1e+05"`, and `TRUE` as `"true"`. A property passed twice through
  `...` is refused rather than silently keeping the last.

- An `S3://` warehouse is object storage whatever the case of its
  scheme, as it already was for forwarding credentials; it used to be
  put on the local disk.

- The cleartext check recognises `http://LOCALHOST` and the rest of
  127.0.0.0/8 as loopback, and counts a `header.Authorization`,
  `header.Cookie` or `header.X-Api-Key` property as a credential.

- `batch_size = 0` is refused rather than read as the default.

- A large append no longer runs under a single timeout. Rows reach the
  Parquet writer in slices, each its own call, so the five-minute
  ceiling bounds one slice rather than the whole upload. The files
  written are byte-identical.

- [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md)
  orders a v1 table’s snapshots the same way on every call, and its
  `summary` JSON lists keys in sorted rather than hash order.

- An interrupt or a timeout while reading a batch is reported as such,
  rather than as “the Iceberg scan panicked”.

### Credentials and robustness

Closing the review findings tracked in
[\#2](https://github.com/PursuitOfDataScience/icebergr/issues/2).

- **A credential is no longer sent over an unencrypted connection.** An
  `http://` `uri`, or OAuth2 endpoint, is now an error when any
  credential property is populated, rather than putting
  `Authorization: Bearer ...` on the wire in the clear. A loopback
  address is exempt; set `ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true` to
  override.
- **Ambient `AWS_*` credentials are forwarded only to object storage.**
  They were previously added to every catalog regardless of type, so a
  third-party REST catalog, which controls each table’s `location` and
  can return its own `s3.endpoint`, could have the client sign requests
  to a host it chose using the user’s keys. They now require
  `storage = "s3"`, `type = "glue"`, or an `s3://` warehouse. The
  explicit `ICEBERGR_S3_*` variables are unaffected.
- **[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
  gains `confine`, defaulting to `TRUE`.** A metadata file names
  absolute paths for its `location`, manifests and data files, so
  registering one from an untrusted source read whatever it nominated,
  and with the `s3` feature compiled in it could make an outbound
  request from a nominally offline `memory` catalog. The file must now
  sit inside the catalog’s warehouse; pass `confine = FALSE` for the
  previous behaviour.
- An error carrying an upstream message no longer leaks a credential the
  upstream echoed: `user:password@` in a URL, and the value of a secret
  query or form parameter such as `client_secret` or `X-Amz-Signature`,
  are redacted, whether it is written `key=value`, `key = value` or as a
  JSON field, `"client_secret": "..."`. The module already promised this
  and only delivered it for the key list.
- [`print()`](https://rdrr.io/r/base/print.html) on a catalog redacts
  `user:password@` in its `uri`.
- **Every await now has a five-minute ceiling.** A catalog that accepted
  the connection and never answered used to wedge the session
  permanently, since `block_on` parks R’s thread and Ctrl-C is only
  checked between evaluations. `ICEBERGR_TIMEOUT_SECONDS` changes it;
  `0` disables it. The ceiling is per request, per record batch or per
  slice of an append, so a long scan or a large write is not truncated.
- `ICEBERGR_WORKER_THREADS` is clamped to 64. It had no upper bound, so
  a typo spawned threads until the allocator gave up.
- [`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
  drains the plan into its five output columns as tasks arrive, rather
  than collecting every `FileScanTask` and then walking the collection
  five times. One row per task is inherent, but a task carries its
  schema, its predicate and its delete-file list, none of which this
  function returns, so holding all of them alongside the columns was
  avoidable.
- **Ctrl-C now interrupts a blocking catalog or storage call.**
  `block_on` parks R’s own thread and R only tests its interrupt flag
  between evaluations, so an interrupt used to do nothing at all until
  the call finished. The future is now polled in 200 ms slices, and
  between slices, back on R’s thread and outside the runtime, R’s flag
  is read and turned into an ordinary error. The timeout above remains
  the backstop for where Ctrl-C cannot reach, such as a non-interactive
  session. Closes
  [\#12](https://github.com/PursuitOfDataScience/icebergr/issues/12).
- **An interrupt or a timeout now reports itself as a plain R error.**
  Both are raised from Rust as panics, because the value they have to
  abandon is the future’s own type and there is nothing to return in its
  place, and a panic prints a banner naming a source line and offering a
  backtrace before extendr converts it. Pressing Ctrl-C should not look
  like a crash, so the panic hook recognises this package’s own
  deliberate aborts and stays quiet for them. A genuine bug, such as an
  index out of bounds or an `unwrap()` on `NULL`, still prints in full.

### Installation

- **Installs on Alpine Linux and other musl systems.** `vendor.tar.xz`
  was compressed with a 128 MiB dictionary, and BusyBox’s `tar`, which
  those systems use, refuses anything over 64 MiB, reporting only
  “corrupted data”. CRAN’s musl check recorded exactly that for 0.1.0.
  It is now 64 MiB, and `tools/vendor.R` checks the archive it writes.
- **`rustc` 1.88 or newer, down from 1.92**, measured by building the
  vendored tree with 1.88.0 and running the test suite on it. CRAN’s
  r-oldrel-macos-arm64 builder carries 1.91.1, so 0.1.0 could not be
  installed there. `uuid` is held below 1.27, the first release to need
  1.89.
- Every Rust dependency is at its latest compatible version.
  `iceberg-rust` is 0.10.1, whose Rust code is identical to 0.10.0’s.
  `rustls` 0.23.45 fixes RUSTSEC-2026-0285, `tokio` 1.53.2 fixes several
  runtime and timer bugs, and for the optional `s3` and `glue` features
  `h2` 0.4.19 fixes RUSTSEC-2026-0258. Those two features still carry
  `quick-xml` 0.39.4, affected by RUSTSEC-2026-0194 and
  RUSTSEC-2026-0195, because `opendal` 0.57, the version `iceberg-rust`
  0.10 requires, depends on it.
- [`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
  now reads the `iceberg-rust` and `arrow` versions it reports out of
  `Cargo.lock` when the package is built, rather than from strings typed
  into the source that a dependency bump could leave stale, and
  `arrow_version` carries the patch number.

### Documentation

- [`?icebergr_catalog`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md)
  now says that a REST or Glue handle does not contact the server:
  `iceberg-rust` connects on the first operation that needs it, so a
  mistyped `uri`, an unreachable host or an unset credential all return
  a handle and fail later, at
  [`icebergr_list_namespaces()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_list_namespaces.md)
  or
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).
  The troubleshooting section of
  [`vignette("catalog-configuration")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md)
  gained the same note, since the symptom reads as a fault in those
  functions.
- Corrections that were wrong in 0.1.0 or in this release’s drafts:
  [`vignette("catalog-configuration")`](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.md)
  gave `glue.region` as the Glue region property, where the Glue client
  reads `region_name`, and showed SigV4 settings for a REST catalog that
  `iceberg-rust` 0.10.0 does not support and silently ignores.
  [`vignette("time-travel")`](https://pursuitofdatascience.github.io/icebergr/articles/time-travel.md)
  said a rollback removes a snapshot-log entry (it adds one) and that
  `iceberg-rust` lacks snapshot expiry (it lacks rollback). The
  description no longer says that going through DuckDB rules out writes,
  which DuckDB has supported for REST catalogs since 1.4.
- Seven vignettes, up from two. `table-format` explains what a table
  format is as distinct from a file format, and what the Hive directory
  convention could not do; `pushdown` shows the three levels a filter
  acts at and how to confirm each with
  [`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md)
  rather than assume it; `time-travel` covers snapshot history and the
  two ways `as_of` is easy to misread; `writing` covers appends,
  creation and registration, and why the operations it cannot do are
  refused before anything reaches the warehouse; `types` covers the R,
  Arrow and Iceberg correspondence and the five cases that need care.
  Each carries a bibliography.
- [`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)’s
  behaviour is now documented rather than implied: it reads a schema off
  the data frame and writes **no rows**, leaving a table with no
  snapshot at all.
- A `pkgdown` site at
  <https://pursuitofdatascience.github.io/icebergr/>.
- A package logo, generated by `data-raw/logo.R`.
- A much shorter README, with the packaging analysis it used to carry
  left in `FEASIBILITY.md`, where it was already duplicated.

## icebergr 0.1.0

CRAN release: 2026-09-10

First release. A deliberately narrow but correct subset of Apache
Iceberg for R, built on `iceberg-rust` 0.10.0 via `extendr`.

### Features

- Catalogs:
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md)
  for REST catalogs, in-process `memory` catalogs (used for local
  warehouses and the bundled test fixture), and AWS Glue when the
  package is compiled with the optional `glue` Cargo feature.
- Discovery:
  [`icebergr_list_namespaces()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_list_namespaces.md)
  and
  [`icebergr_list_tables()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_list_tables.md).
- Table handles:
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md),
  [`icebergr_table_exists()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table_exists.md),
  [`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md),
  [`icebergr_partitions()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_partitions.md),
  [`icebergr_properties()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_properties.md),
  and
  [`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
  to re-read metadata so a handle can see a commit made by another
  session. `icebergr_schema(snapshot_id = )` reports the schema as it
  was at an earlier snapshot, which is also what
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  resolves `filter` and `select` against when reading one: Iceberg keeps
  a schema per snapshot, so a column another engine has since renamed or
  dropped is still nameable as of the snapshot that had it.
- Reads:
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  with predicate and projection pushdown, materialised with
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  or [`as.data.frame()`](https://rdrr.io/r/base/as.data.frame.html).
  Arrow is the interchange layer throughout, using the Arrow C stream
  interface, so no serialisation round trip occurs between Rust and R.
  `long` columns come back as
  [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
  at any depth, including inside a `struct`, so a value past 2^53 stays
  exact. A filter on a `decimal` column runs with `iceberg-rust`’s
  row-level selection disabled, since in 0.10.0 that stage discards
  every row of an ordering comparison against a decimal; file and row
  group pruning still apply. `case_sensitive = FALSE` prefers an exact
  match, so a table holding both `id` and `ID` resolves each to itself,
  and a name matching two columns and neither exactly is an error rather
  than a silent choice.
- Time travel:
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md)
  for snapshot history, and `icebergr_scan(snapshot_id = )` or
  `icebergr_scan(as_of = )` to read an earlier state of a table. `as_of`
  resolves against Iceberg’s snapshot *log*, so a snapshot a rollback
  abandoned, or one that only ever existed on another branch, is not
  selected even though the snapshot list still carries it with a
  matching timestamp.
- Append-only writes:
  [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md),
  to an unpartitioned table whose metadata file is named the way Iceberg
  names them. Both of those are checked before any data file is written,
  because Iceberg only discovers them at the commit, which would leave
  orphan Parquet in the warehouse and report the cause in terms of
  neither the table nor the file.
- Nested types: `struct` and `list` columns read and write, a `struct`
  arriving as a data frame column. Iceberg cannot push a filter or a
  projection down *onto* a nested field, so read the parent column and
  subset it in R. Nanosecond timestamps read, write and filter, but an R
  `POSIXct` is a double of seconds, so sub-microsecond precision is
  lost.
- [`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
  reports the supported Iceberg spec version and the full
  supported/unsupported feature matrix programmatically.

### Deliberately not included

Row-level deletes, MERGE/upsert, full schema evolution, partition
evolution, compaction and maintenance operations, and a `dbplyr`
backend. Several of these are also absent from `iceberg-rust` itself;
see
[`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
and the README for which is which.

### Naming

The package is named `icebergr`, not `iceberg`. Apache Software
Foundation trademark policy does not permit third parties to use Apache
marks as the primary branding of their own products, and a bare
`iceberg` package would also imply that this is an ASF-governed client,
which it is not. See `inst/NOTICE`.

### Distribution

Installing from source compiles Apache Iceberg’s Rust implementation, so
a Rust toolchain is required: `rustc` 1.92 or newer. `iceberg-rust`
0.10.0 declares 1.94, but nothing in the tree uses a feature newer than
1.92, so cargo is passed `--ignore-rust-version` and `configure` gates
on the version the package is actually tested against. The Rust
dependencies a default install compiles are vendored in
`src/rust/vendor.tar.xz`, so that install never touches the network; it
compiles 264 crates and takes a while the first time. CI exercises that
exact offline path on every commit. The optional `s3` and `glue`
features are the exception: they draw in about a hundred further crates,
which would have tripled the source tarball, so enabling one of them
resolves those from crates.io and needs network access.
