# Time Travel: Snapshots, Timestamps and Rollbacks

Every Iceberg commit leaves the previous state of the table intact and
readable (The Apache Software Foundation 2026). Nothing is overwritten,
so a snapshot from before a bad load is still there, and reading it
needs no backup, no restore and no cooperation from whoever wrote it.

``` r

tbl <- icebergr_example_table(rows = 200)
```

### Snapshot history

``` r

history <- icebergr_snapshots(tbl)
history[, c(
  "snapshot_id", "parent_snapshot_id", "operation", "added_records",
  "deleted_records", "total_records"
)]
#> # A tibble: 2 × 6
#>   snapshot_id         parent_snapshot_id operation added_records deleted_records
#>   <chr>               <chr>              <chr>             <dbl>           <dbl>
#> 1 7860541985567538300 NA                 append              200               0
#> 2 8083446954194294612 78605419855675383… append              200               0
#> # ℹ 1 more variable: total_records <dbl>
```

The example table was built with two appends, so there are two snapshots
and the second’s parent is the first. `total_records` is cumulative;
`added_records` and `deleted_records` are what that commit did.

**Snapshot ids are `character`, not numeric.** Iceberg assigns them as
random 64-bit integers and an R double carries only 53 bits of mantissa,
so a numeric round trip would silently select a *different, existing*
snapshot rather than fail. This is the one type decision in the package
that exists purely to prevent a wrong answer:

``` r

class(history$snapshot_id)
#> [1] "character"
```

### Reading a snapshot by id

``` r

first <- history$snapshot_id[[1]]

nrow(icebergr_collect(icebergr_scan(tbl, snapshot_id = first)))
#> [1] 200
nrow(icebergr_collect(icebergr_scan(tbl)))
#> [1] 400
```

The first snapshot holds one append; the current table holds both.
Pushdown works against a historical snapshot exactly as it does against
the current one, because the manifests of that snapshot are still on
disk with their statistics intact:

``` r

nrow(icebergr_scan_plan(icebergr_scan(tbl, snapshot_id = first)))
#> [1] 1
nrow(icebergr_scan_plan(icebergr_scan(tbl)))
#> [1] 2
```

### Reading as of a time

`as_of` takes a time and resolves it to a snapshot:

``` r

icebergr_collect(
  icebergr_scan(tbl, as_of = history$timestamp[[1]], select = "id", limit = 3)
)
#> # A tibble: 3 × 1
#>      id
#>   <int>
#> 1     1
#> 2     2
#> 3     3
```

Two things about that argument are worth being explicit about, because
both are easy to get wrong.

**It is a commit time, not a time in your data.** `as_of` asks “what did
this table look like then”, not “which rows are from then”. A `day` or
`recorded_at` column is data; filter on it with `filter`.

**It resolves against the snapshot log, not the snapshot list.** Iceberg
keeps both: the list of every snapshot that still exists, and the *log*
of which snapshot was current at which time. A rollback adds a log entry
pointing back at the earlier snapshot, while the snapshot it abandoned
stays in the list with its own, later, timestamp. Resolving against the
list would find that abandoned snapshot and read a state the table was
rolled back *out of*; `icebergr` resolves against the log, so it does
not.

The same applies to a snapshot that only ever existed on another branch:
present in the list, never in this branch’s log, and so never selected
by `as_of`. It is still reachable by id, which is the right split: an
explicit id is a request for a specific state, while a time is a request
for the state this table was in.

### Reading only what is new

A program that follows a table as it grows need not read all of it each
time. It keeps the id of the last snapshot that it has read, and asks
for what was appended `after` that:

``` r

new <- icebergr_scan(tbl, after = first)
nrow(icebergr_scan_plan(new))
#> [1] 1
icebergr_count(new)
#> [1] 200
```

Only the files that were added since are read. The next time, it goes on
from the snapshot that is the current one now:

``` r

seen <- summary(tbl)$snapshot_id
icebergr_count(icebergr_scan(tbl, after = seen))
#> [1] 0
```

A compaction in between changes no rows, and is passed over. If rows
were deleted or replaced in between, the new ones are not all that has
changed. That is an error of class `icebergr_not_incremental`, for which
a program reads the whole table once:

``` r

new <- tryCatch(
  icebergr_scan(tbl, after = seen),
  icebergr_not_incremental = function(e) icebergr_scan(tbl)
)
```

### The schema travels too

Iceberg records a schema per snapshot, so a column that has since been
renamed or dropped is still nameable as of the snapshot that had it:

``` r

identical(
  icebergr_schema(tbl, snapshot_id = first)$name,
  icebergr_schema(tbl)$name
)
#> [1] TRUE
```

Nothing was renamed here, so the two agree. Where they would not, a read
of a snapshot, by id, by time or through a tag, resolves `filter` and
`select` against that snapshot’s schema. That is what makes a historical
read reproducible: the names that worked then still work, and you do not
have to know what happened to the schema in between.

A read of the current state, or of a branch, has the table’s current
schema. A column another engine has just added with
`ALTER TABLE ... ADD COLUMN` is there at once, `NA` in every row written
before it.

### Isolation, and why a handle looks stale

A table handle is bound to a snapshot. Another session’s commit does not
change what your handle reads:

``` r

current <- icebergr_snapshots(tbl)
tbl2 <- icebergr_reload(tbl)
identical(nrow(icebergr_snapshots(tbl2)), nrow(current))
#> [1] TRUE
```

[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
is how you opt in to seeing new commits. Until you call it, every scan
off that handle reads one consistent state: snapshot isolation in the
sense of Berenson et al. (1995), obtained from immutability rather than
from locking. All three lakehouse formats get it the same way (Jain et
al. 2023).

The practical consequence: two scans off the same handle are guaranteed
to agree, which is what you want when a report runs several queries and
has to add up.

### Branches and tags

Iceberg names snapshots with references: branches, which move as commits
land on them, and tags, which name one snapshot for good. Every table
with a snapshot has a `main` branch. A tag is how an analysis says which
data it used, and it keeps them from being expired:

``` r

tbl <- icebergr_create_tag(tbl, "paper-v1", keep_for = as.difftime(3650, units = "days"))
icebergr_refs(tbl)
#> # A tibble: 2 × 6
#>   name     type   snapshot_id         min_snapshots_to_keep max_snapshot_age_ms
#>   <chr>    <chr>  <chr>                               <dbl>               <dbl>
#> 1 main     branch 8083446954194294612                    NA                  NA
#> 2 paper-v1 tag    8083446954194294612                    NA                  NA
#> # ℹ 1 more variable: max_ref_age_ms <dbl>
```

Any reference reads by name, whoever made it, and `as_of` with a
reference follows that branch’s own history rather than the table’s log:

``` r

icebergr_count(icebergr_scan(tbl, ref = "paper-v1"))
#> [1] 400
```

[`icebergr_create_branch()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
makes a branch. Every function that writes rows can do so on one, with
`branch`, and
[`icebergr_fast_forward()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_fast_forward.md)
makes what is there the table’s current state;
[`vignette("writing")`](https://pursuitofdatascience.github.io/icebergr/articles/writing.md)
has an example. With `replace = TRUE` a tag or a branch that is there
moves to another snapshot.
[`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
drops the name and leaves the snapshots.

### Going back

[`icebergr_rollback()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_rollback.md)
makes an earlier snapshot the table’s current one, for everybody who
reads the table. After a bad load, that is the repair:

``` r

back <- icebergr_rollback(tbl, first)
icebergr_count(back)
#> [1] 200
```

It deletes nothing, so the way forward is open too. The snapshot that
was left did not lead to where the table is now, which `any = TRUE`
allows:

``` r

tbl <- icebergr_rollback(back, history$snapshot_id[[2]], any = TRUE)
icebergr_count(tbl)
#> [1] 400
```

If another writer has changed the table since `tbl` was opened, that
change would be undone unseen, so it is an error.
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
shows what is there now.

### Expiring snapshots

Every snapshot stays in the metadata until it is expired, so a table
appended to every hour accumulates thousands.
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
removes them by age, keeping a minimum number, or by id:

``` r

first <- history$snapshot_id[[1]]
trimmed <- icebergr_expire_snapshots(tbl, snapshot_ids = first)
icebergr_snapshots(trimmed)$snapshot_id
#> [1] "8083446954194294612"
```

Time travel to an expired snapshot stops working:

``` r

icebergr_scan(trimmed, snapshot_id = first)
#> Error in `icebergr_scan()`:
#> ! Snapshot 7860541985567538300 is not in this table's history.
#> ℹ Available: 8083446954194294612.
```

The current snapshot and every branch and tag head are never expired.

By itself this changes metadata only. `delete_files = TRUE` also deletes
the files that only the expired snapshots needed, which is what gives
space back, and cannot be undone.
[`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
has more on that. What an expiry without it has left,
[`icebergr_remove_orphans()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_remove_orphans.md)
finds later:

``` r

found <- icebergr_remove_orphans(trimmed, older_than = Sys.time() + 1)
#> No snapshot needs 1 file (1.6 kB) from before 2026-12-28 04:06 UTC.
#> ℹ Nothing was deleted. `dry_run = FALSE` deletes them.
basename(found$file_path)
#> [1] "snap-7860541985567538300-0-01a2bad3-ae33-70d0-b2d6-a19b78518aca.avro"
```

## References

Berenson, Hal, Philip A. Bernstein, Jim Gray, Jim Melton, Elizabeth J.
O’Neil, and Patrick E. O’Neil. 1995. “A Critique of ANSI SQL Isolation
Levels.” *Proceedings of the 1995 ACM SIGMOD International Conference on
Management of Data*, 1–10. <https://doi.org/10.1145/223784.223785>.

Jain, Paras, Peter Kraft, Conor Power, Tathagata Das, Ion Stoica, and
Matei Zaharia. 2023. “Analyzing and Comparing Lakehouse Storage
Systems.” *Proceedings of the 13th Conference on Innovative Data Systems
Research (CIDR)*. <https://www.cidrdb.org/cidr2023/papers/p92-jain.pdf>.

The Apache Software Foundation. 2026. *Apache Iceberg Table Spec*.
Apache Iceberg documentation. <https://iceberg.apache.org/spec/>.
