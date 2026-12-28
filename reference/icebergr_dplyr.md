# dplyr verbs on a table

With dplyr installed, its verbs work on a table from
[`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md)
and on a scan from
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md).
What Iceberg can do itself stays lazy, and nothing is read before
[`collect()`](https://dplyr.tidyverse.org/reference/compute.html).

## Verbs that read nothing

- [`filter()`](https://dplyr.tidyverse.org/reference/filter.html) and
  [`filter_out()`](https://dplyr.tidyverse.org/reference/filter.html)
  skip the files that cannot have a matching row. They take what the
  `filter` of
  [`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
  takes, and with `options(icebergr.unsupported = "local")` any other
  condition as well.

- [`select()`](https://dplyr.tidyverse.org/reference/select.html),
  [`rename()`](https://dplyr.tidyverse.org/reference/rename.html),
  [`rename_with()`](https://dplyr.tidyverse.org/reference/rename.html)
  and
  [`relocate()`](https://dplyr.tidyverse.org/reference/relocate.html)
  read only the columns that are left. They only change what is
  returned, and not the table.

- [`slice_head()`](https://dplyr.tidyverse.org/reference/slice.html)
  stops reading once there are enough rows.

`tbl |> rename(when = recorded_at) |> filter(when > start)` finds its
files as well as the table's own names would.

Iceberg's metadata columns, which
[`icebergr_scan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan.md)
lists, are not the table's, so
[`everything()`](https://tidyselect.r-lib.org/reference/everything.html)
does not bring them. A verb that names one gets it:
`` select(tbl, id, `_file`) ``, or `` count(tbl, `_file`) `` for the
rows in each file.

## Verbs that read what they need

[`count()`](https://dplyr.tidyverse.org/reference/count.html),
[`tally()`](https://dplyr.tidyverse.org/reference/count.html),
[`distinct()`](https://dplyr.tidyverse.org/reference/distinct.html) and
[`pull()`](https://dplyr.tidyverse.org/reference/pull.html) return their
result at once. They read the columns that they are about, and no
others. A [`count()`](https://dplyr.tidyverse.org/reference/count.html)
of all rows reads nothing.

## All other verbs

[`mutate()`](https://dplyr.tidyverse.org/reference/mutate.html),
[`arrange()`](https://dplyr.tidyverse.org/reference/arrange.html),
[`summarise()`](https://dplyr.tidyverse.org/reference/summarise.html),
[`group_by()`](https://dplyr.tidyverse.org/reference/group_by.html),
joins and the like are errors that name two ways to go on:

- [`collect()`](https://dplyr.tidyverse.org/reference/compute.html)
  first, once a filter and a selection have left what fits into memory.

- [`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md),
  and then the same verbs on `dplyr::tbl(con, name)`. DuckDB does the
  work there, and R gets the result only.

To keep the rows of which another table has the key, a filter does
better than a join: `filter(tbl, id %in% other$id)` skips files.

[`rows_append()`](https://dplyr.tidyverse.org/reference/rows.html) and
its relatives are errors that name the function which changes a table:
[`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md),
[`icebergr_upsert()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_upsert.md)
or
[`icebergr_delete()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_delete.md).

## See also

[`vignette("pushdown", package = "icebergr")`](https://pursuitofdatascience.github.io/icebergr/articles/pushdown.md)

## Examples

``` r
tbl <- icebergr_example_table(rows = 100)
library(dplyr, warn.conflicts = FALSE)

scan <- tbl |>
  filter(id > 1000, amount > 900) |>
  select(id, value = amount)
scan
#> <icebergr_scan>
#>   table:    db.events
#>   select:   id, value = amount
#>   filter:   id > 1000 & amount > 900 (pushed down)
#>   Use icebergr_collect() to read it.
collect(scan)
#> # A tibble: 20 × 2
#>       id value
#>    <int> <dbl>
#>  1  1081  904.
#>  2  1082  909.
#>  3  1083  914.
#>  4  1084  919.
#>  5  1085  924.
#>  6  1086  929.
#>  7  1087  934.
#>  8  1088  939.
#>  9  1089  944.
#> 10  1090  949.
#> 11  1091  955.
#> 12  1092  960.
#> 13  1093  965.
#> 14  1094  970.
#> 15  1095  975.
#> 16  1096  980.
#> 17  1097  985.
#> 18  1098  990.
#> 19  1099  995.
#> 20  1100 1000 

count(tbl, event)
#> # A tibble: 5 × 2
#>   event        n
#>   <chr>    <int>
#> 1 click       25
#> 2 purchase    75
#> 3 refund      50
#> 4 scroll      25
#> 5 view        25
distinct(tbl, event)
#> # A tibble: 5 × 1
#>   event   
#>   <chr>   
#> 1 click   
#> 2 view    
#> 3 purchase
#> 4 scroll  
#> 5 refund  
```
