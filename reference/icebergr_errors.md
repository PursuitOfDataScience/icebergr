# Errors that icebergr raises

An error about a catalog, a table, a commit or a server has a class that
says what happened, so a script can act on it without reading the
message. An error about an argument, found before anything was done, is
a plain one.

## Details

Every class here comes with `icebergr_error`, which catches them all.

- `icebergr_not_found`: the namespace or the table is not there.

- `icebergr_already_exists`: it is there already.

- `icebergr_concurrent_commit`: another writer changed the table first,
  or it was dropped and created again, and this change was not made.
  Reload the table and try again.

- `icebergr_commit_unknown`: nobody can say whether the change was made;
  see below.

- `icebergr_not_incremental`: more has happened to a table since a
  snapshot than that rows were appended, so `icebergr_scan(after = )`
  cannot read what is new.

- `icebergr_restricted`: the catalog lets this account see only a part
  of a table, and wants the reader to leave out the rest or to mask it.
  icebergr does not do that yet, so it shows none of the table's rows,
  files or bounds and changes no row that is there. Its metadata can be
  looked at, and rows can be appended.

- `icebergr_timeout`: the catalog or the storage took longer than
  `ICEBERGR_TIMEOUT_SECONDS`, which is 300 unless it is set.

- `icebergr_http_error`: a server refused a request. The condition has
  the `status` as a number, and the server's `headers` and whole
  `response` as text, without any credential that is recognised in them.

- `icebergr_dead_handle`: a handle that came back from
  [`saveRDS()`](https://rdrr.io/r/base/readRDS.html) or from another
  process, and that cannot be opened again by itself.

- `icebergr_unsupported_filter`: a filter that cannot be pushed down, or
  a condition that R cannot evaluate a batch of rows at a time.

- `icebergr_ambiguous_column`: a name that fits two columns.

Pressing Ctrl-C raises an ordinary interrupt.

## When the answer to a commit is lost

A catalog can make a change and lose the answer: a server or a proxy
fails once the work is done, or the connection drops. So before a
function that changes a table reports a failure, it looks at the table.
If the change is there, the function succeeds. If the catalog refused
it, the function raises an error and removes the data files it had
written.

If neither is certain, it raises `icebergr_commit_unknown` and keeps the
data files, because the table needs them if the change arrives after
all. They are named in the condition's `files`. Look at the table again
a little later, with
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md).
Only if the change is still missing is it safe to repeat it and to
delete those files.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)

tryCatch(
  icebergr_table(catalog, "db.events"),
  icebergr_not_found = function(e) "nobody has written it yet"
)
#> [1] "nobody has written it yet"
```
