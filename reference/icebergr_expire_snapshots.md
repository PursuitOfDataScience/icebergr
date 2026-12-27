# Expire old snapshots

Removes snapshots from the table's metadata, so time travel to them
stops working and the metadata stops growing with every commit. This is
the routine maintenance every Iceberg table needs once it is written to
regularly.

## Usage

``` r
icebergr_expire_snapshots(
  tbl,
  older_than = NULL,
  retain_last = NULL,
  snapshot_ids = NULL
)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- older_than:

  Expire snapshots committed before this time, a `POSIXct` or `Date`.
  `"table"` uses the table's `history.expire.max-snapshot-age-ms` (five
  days unless set). `NULL` (the default) expires by age only when
  `snapshot_ids` is also `NULL`, using the table's setting.

- retain_last:

  Always keep at least this many of the most recent snapshots of each
  branch, however old. `NULL` uses the table's
  `history.expire.min-snapshots-to-keep` (one unless set).

- snapshot_ids:

  Character ids of particular snapshots to expire, from
  [`icebergr_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_snapshots.md).

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Four things to know:

- Only metadata changes. The data and manifest files of expired
  snapshots stay on disk; deleting the ones no remaining snapshot needs
  is orphan-file cleanup, a separate step.

- The current snapshot and the head of every branch and tag are never
  expired; naming one in `snapshot_ids` is an error.

- Naming `snapshot_ids` alone expires exactly those. Age-based expiry
  runs only when `older_than` says so, or when nothing is named at all.

- A tag or branch that another writer puts on an old snapshot in the
  very moment in which it is expired can be lost with it if the catalog
  is a REST server, since Iceberg's protocol has no check for that.

A table with `gc.enabled = false` refuses, as it does in every engine.

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
history <- icebergr_snapshots(tbl)
nrow(history)
#> [1] 2

# Expire the first snapshot by id; the current one is kept.
tbl <- icebergr_expire_snapshots(tbl, snapshot_ids = history$snapshot_id[[1]])
nrow(icebergr_snapshots(tbl))
#> [1] 1
```
