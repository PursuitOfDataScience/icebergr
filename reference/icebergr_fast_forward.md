# Bring a branch up to date with another

Moves a branch to where another branch or a tag is, so that it has what
that one has. This is how rows are published that were written to a
branch and checked there: whoever reads the table sees all of them or
none, and never rows that failed the check.

## Usage

``` r
icebergr_fast_forward(tbl, name, to)
```

## Arguments

- tbl:

  An `icebergr_table` from
  [`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md).

- name:

  The branch to move, such as `"main"`, which is the table's current
  state.

- to:

  The branch or tag to move it to.

## Value

An updated `icebergr_table` handle. The handle passed in is unchanged,
so reassign it.

## Details

Only a branch that has nothing of its own can be moved forward. If
`main` has changed since the other branch was made from it, that change
would be lost, so it is an error of class `icebergr_concurrent_commit`.
Make a new branch from `main` as it is then, and write the rows to that.

No file is read or written, however much is published. The other branch
stays;
[`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
drops it.

A branch has rows of its own and not columns: those that an append with
`evolve = TRUE` or
[`icebergr_update_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_update_schema.md)
adds are in the whole table at once.

## See also

`branch` in
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md),
[`icebergr_overwrite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_overwrite.md),
[`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
and
[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md),
and `ref` in
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).

## Examples

``` r
tbl <- icebergr_example_table(rows = 10)
new_rows <- icebergr_collect(icebergr_scan(tbl, limit = 5))

# Write, check, publish.
tbl <- icebergr_create_branch(tbl, "audit")
tbl <- icebergr_append(tbl, new_rows, branch = "audit")
stopifnot(icebergr_count(icebergr_scan(tbl, ref = "audit", filter = is.na(id))) == 0)
icebergr_count(tbl)
#> [1] 20
tbl <- icebergr_fast_forward(tbl, "main", to = "audit")
icebergr_count(tbl)
#> [1] 25
tbl <- icebergr_drop_ref(tbl, "audit")
```
