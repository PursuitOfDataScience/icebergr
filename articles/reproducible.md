# Reproducible Analyses

The data behind a result go on changing: rows arrive late, and mistakes
are corrected. A paper that says “the trial data, January 2027” does not
say which rows those were. An Iceberg table keeps its earlier states, so
an analysis can name the one that it used, and everybody who can read
the table can read exactly that.

``` r

warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)

trial <- data.frame(
  patient = 1:6,
  arm = rep(c("drug", "placebo"), 3),
  change = c(-4.1, -0.3, -5.2, 0.4, -3.8, -1.1)
)
tbl <- icebergr_write(catalog, "study.trial", trial)
```

### One state for a whole analysis

A table handle reads one snapshot, however often others write to the
table in the meantime. So open the table once, at the top of a script,
and all of its numbers add up. For data that were frozen on a day,
`icebergr_scan(tbl, as_of = )` reads the state that the table had then.

``` r

used <- icebergr_scan(tbl, filter = arm == "drug", select = c("patient", "change"))
mean(icebergr_collect(used)$change)
#> [1] -4.366667
```

### Cite what was read

[`icebergr_cite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
writes a citation of those rows, with what the literature asks for in
one of data that change (Rauber et al. 2021): which version of the data,
what was read of it, and a checksum that shows whether two people have
the same rows.

``` r

cited <- icebergr_cite(used,
  tag = "smith-2027",
  author = person("Ann", "Smith"), title = "Change under treatment"
)
cited
#> Smith A (2026). "Change under treatment." Apache Iceberg table.
#> Snapshot 5697030433227834059 of 2026-12-28 08:16:30 UTC, 3 rows,
#> checksum icebergr-1:02d3b71a84e5081da023c073d8f1c265.
```

`tag` gives the snapshot a name. Without one, the next clean-up of the
table may remove it, and nobody could read the cited rows again.

A citation is what R calls a `bibentry`, so
[`toBibtex()`](https://rdrr.io/r/utils/toLatex.html) writes it for the
bibliography of a paper. It holds more than is printed, among it the
code that reads the rows again:

``` r

show(toBibtex(cited))
#> @Misc{smith-2027,
#>   author = {Ann Smith},
#>   title = {Change under treatment},
#>   year = {2026},
#>   howpublished = {Apache Iceberg table},
#>   note = {Snapshot 5697030433227834059 of 2026-12-28 08:16:30 UTC, 3 rows, checksum icebergr-1:02d3b71a84e5081da023c073d8f1c265},
#>   accessed = {2026-12-28},
#>   table = {study.trial},
#>   snapshot = {5697030433227834059},
#>   tag = {smith-2027},
#>   rows = {3},
#>   checksum = {icebergr-1:02d3b71a84e5081da023c073d8f1c265},
#>   code = {icebergr_catalog("directory", warehouse = "<tempdir>/warehouse2fa95bc193c9") |>
#>   icebergr_table("study.trial") |>
#>   icebergr_scan(
#>     filter = arm == "drug",
#>     select = c("patient", "change"),
#>     snapshot_id = "5697030433227834059"
#>   ) |>
#>   icebergr_collect()},
#> }
```

### Check it later

The table goes on. A value is corrected, and today’s result is another
one:

``` r

tbl <- icebergr_reload(tbl)
tbl <- icebergr_upsert(tbl, data.frame(patient = 3L, change = -2.5), by = "patient")
#> Updated 1 row.
#> ℹ 1 file written again.
mean(icebergr_collect(icebergr_scan(tbl, filter = arm == "drug"))$change)
#> [1] -3.466667
```

The citation still leads to the rows that the paper is about, and
[`icebergr_verify()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
says whether they are what they were:

``` r

icebergr_verify(cited, tbl)
#> [1] TRUE
```

Put that at the top of a report, and it stops if they are not. This is
what it says of the rows that the table has now:

``` r

now <- icebergr_scan(tbl, filter = arm == "drug", select = c("patient", "change"))
icebergr_verify(cited, now)
#> Error in `icebergr_verify()`:
#> ! These are not the rows that were cited.
#> ✖ There are as many, 3 rows, but not all of them are the same.
#> ℹ The checksum that was cited is icebergr-1:02d3b71a84e5081da023c073d8f1c265, and here it is icebergr-1:9a857a8464a5f08ac3a9e4ceefa339d8.
```

It compares rows and not files, so it knows a copy as well. That is for
readers who cannot open the table itself, but can have the rows from an
archive:

``` r

archive <- icebergr_write(catalog, "archive.smith2027", used)
icebergr_verify(cited, icebergr_scan(archive))
#> [1] TRUE
```

### In a pipeline

The targets package (Landau 2021) runs the steps of an analysis again
whose inputs have changed, and skips the others. Files are easy for it.
With `format = icebergr_tar_format()` it knows a table as well:

``` r

# _targets.R
library(targets)
library(icebergr)

list(
  tar_target(
    trial,
    icebergr_table(icebergr_catalog("directory", warehouse = "/data/warehouse"), "study.trial"),
    format = icebergr_tar_format(), cue = tar_cue(mode = "always")
  ),
  tar_target(drug, icebergr_collect(icebergr_scan(trial, filter = arm == "drug"))),
  tar_target(result, mean(drug$change))
)
```

[`tar_make()`](https://docs.ropensci.org/targets/reference/tar_make.html)
asks the table for its snapshot each time, which costs next to nothing.
If that is the same as before, `drug` and `result` are skipped. Only the
snapshot’s id is stored, and never the rows.
[`saveRDS()`](https://rdrr.io/r/base/readRDS.html) does the same for a
handle: read again, it is the table as it was when it was saved.

### What keeps the rows readable

Whoever looks after a table expires old snapshots, because they take up
space. A tag protects the snapshot that it names, from icebergr’s
[`icebergr_expire_snapshots()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_expire_snapshots.md)
as from those of other engines, until
[`icebergr_drop_ref()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_ref.md)
drops it. The one that
[`icebergr_cite()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_cite.md)
makes is for good.
[`icebergr_create_tag()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_tag.md)
makes others, for a limited time if that will do.
[`icebergr_refs()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_refs.md)
lists them all:

``` r

icebergr_refs(tbl)[, c("name", "type", "snapshot_id")]
#> # A tibble: 2 × 3
#>   name       type   snapshot_id        
#>   <chr>      <chr>  <chr>              
#> 1 main       branch 9029695841674178206
#> 2 smith-2027 tag    5697030433227834059
```

[`vignette("time-travel")`](https://pursuitofdatascience.github.io/icebergr/articles/time-travel.md)
has more on snapshots, and
[`vignette("upkeep")`](https://pursuitofdatascience.github.io/icebergr/articles/upkeep.md)
on what goes when they are expired.

## References

Landau, William. 2021. “The Targets R Package: A Dynamic Make-Like
Function-Oriented Pipeline Toolkit for Reproducibility and
High-Performance Computing.” *Journal of Open Source Software* 6 (57):
2959. <https://doi.org/10.21105/joss.02959>.

Rauber, Andreas, Bernhard Gößwein, Carlo Maria Zwölf, et al. 2021.
“Precisely and Persistently Identifying and Citing Arbitrary Subsets of
Dynamic Data.” *Harvard Data Science Review* 3 (4).
<https://doi.org/10.1162/99608f92.be565013>.
