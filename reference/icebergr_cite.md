# Cite the rows that were read

The data in a table change. A citation of them has to say which version
was used and what was read of it, and has to let others see that they
have the same rows (Rauber and others, 2021). `icebergr_cite()` writes
such a citation, and `icebergr_verify()` checks one.

## Usage

``` r
icebergr_cite(x, tag = NULL, ...)

icebergr_verify(citation, x)
```

## Arguments

- x:

  An `icebergr_scan` from
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md),
  or an `icebergr_table` for all of its rows. `icebergr_verify()` reads
  what the citation says from a table, and compares what a scan returns
  as it is.

- tag:

  A name for the snapshot, such as `"smith-2027"`. The table gets a tag
  of that name, which keeps the snapshot from being expired. A tag that
  is there already and names the same snapshot will do, so a script can
  be run again. `NULL` leaves the table as it is.

- ...:

  Fields for the citation, as
  [`utils::bibentry()`](https://rdrr.io/r/utils/bibentry.html) takes
  them: `author`, `title`, `publisher`, `doi`, `key` and others.

- citation:

  What `icebergr_cite()` returned, or the same read from a BibTeX file.

## Value

`icebergr_cite()` returns a
[`utils::bibentry()`](https://rdrr.io/r/utils/bibentry.html), which
prints as a reference and which
[`toBibtex()`](https://rdrr.io/r/utils/toLatex.html) writes for a
bibliography. Beside the usual fields it has

- `table`, `snapshot` and `tag`: what was read,

- `rows` and `checksum`: how many rows there were, and what they come
  to,

- `code`: an R expression that reads them again.

`icebergr_verify()` returns `TRUE`. Other rows than those that were
cited are an error of class `icebergr_not_as_cited`.

## What can be cited

Any columns of any snapshot, and any filter that Iceberg evaluates. The
citation has the filter's values and not the names of your variables. A
scan with a `limit` cannot be cited, since a table does not say which of
its rows come first, and nor can one with `after` or with conditions
that R evaluates.

`code` names the catalog by its type, its address and its warehouse.
What else it takes to connect, such as a credential, is not in the
citation. A `memory` catalog forgets its tables when the session ends,
so cite those of one that keeps them.

An expired snapshot is gone, and what was cited of it with it. That is
what `tag` is for. It is a change of the table, so open the table again
before you change it further. The tag stays until
[`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
removes it.

`icebergr_verify()` runs nothing that a citation says: it takes the
columns, the values and the snapshot from `code`, and refuses anything
else in it.

## The checksum

Two reads have the same checksum if they returned the same rows, in any
order. It can be worked out without icebergr. Each row is written as
bytes, one column after another:

- a value as Iceberg's specification writes single values ("Binary
  single-value serialization"), after the number of its bytes; every NaN
  is written as the usual one,

- a missing value as the number -1,

- a struct as the number of its fields and then these, a list as the
  number of its elements and then these, and a map as the number of its
  entries and then the key and the value of each.

These numbers take four bytes each, the lowest first. The first 16 bytes
of the SHA-256 of a row are a number too, with the highest byte first.
The checksum is the sum of these numbers over all rows, modulo 2^128, as
32 hexadecimal digits behind `icebergr-1:`. It finds what has changed by
accident, and is no signature.

## References

Rauber A, Gößwein B, Zwölf CM and others (2021). Precisely and
Persistently Identifying and Citing Arbitrary Subsets of Dynamic Data.
*Harvard Data Science Review*, 3(4).
[doi:10.1162/99608f92.be565013](https://doi.org/10.1162/99608f92.be565013)

## See also

[`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
for tags, and
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
for what they protect from.

## Examples

``` r
tbl <- icebergr_example_table(rows = 100)
large <- icebergr_scan(tbl, filter = amount > 900, select = c("id", "amount"))

cited <- icebergr_cite(large,
  tag = "smith-2027",
  author = person("Ann", "Smith"), title = "Events with a large amount"
)
cited
#> Smith A (2026). “Events with a large amount.” Apache Iceberg table.
#> Snapshot 7652556587414320452 of 2026-12-28 12:17:53 UTC, 20 rows,
#> checksum icebergr-1:e463aea504152dbb8516a14e9720ad04.
cat(cited$code)
#> icebergr_catalog("memory", warehouse = "/tmp/RtmpR6u3tZ/icebergr-warehouse2ab81d548982") |>
#>   icebergr_table("db.events") |>
#>   icebergr_scan(
#>     filter = amount > 900,
#>     select = c("id", "amount"),
#>     snapshot_id = "7652556587414320452"
#>   ) |>
#>   icebergr_collect()

# The table changes, and what was cited of it stays.
tbl <- icebergr_append(icebergr_reload(tbl), icebergr_collect(tbl))
icebergr_verify(cited, tbl)
#> [1] TRUE

# The same rows from elsewhere, such as a copy of the table
tryCatch(
  icebergr_verify(cited, icebergr_scan(tbl, filter = amount > 900, select = c("id", "amount"))),
  icebergr_not_as_cited = function(e) conditionMessage(e)
)
#> [1] "These are not the rows that were cited.\n\033[31m✖\033[39m There were 20 rows, and here there are 40.\n\033[34mℹ\033[39m The checksum that was cited is icebergr-1:e463aea504152dbb8516a14e9720ad04, and here it is icebergr-1:c8c75d4a082a5b770a2d429d2e415a08."
```
