# What a report of a problem should say

Shows on one screen which versions are at work, what this build of
icebergr has, which settings are in force, and whether HTTPS works on
this computer. Paste it into a report at
<https://github.com/PursuitOfDataScience/icebergr/issues>.

## Usage

``` r
icebergr_sitrep()
```

## Value

A list of class `icebergr_sitrep`, which prints as described: the
`versions` of icebergr, `iceberg-rust` and `arrow`, the version of `R`,
the `platform`, the `packages` that icebergr works with, `catalogs` and
`storage` of this build, `threads` and `time_limit` in seconds (`Inf`
for none), `https`, which is `NA` if it works and else says why not,
`time_zone`, the names in `variables`, and the `options` that are set.

## Details

Of the environment variables that icebergr or its connections heed, it
shows the names of those that are set, and never what they hold: many
are secrets. It opens no connection and sends nothing.

## See also

[`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md)
for what icebergr can do with a table.

## Examples

``` r
icebergr_sitrep()
#> <icebergr_sitrep>
#>   versions:       icebergr 0.3.0, iceberg-rust 0.11.0+3a698d6, arrow 60.3.0
#>   R:              4.6.2 on Ubuntu 26.04.1 LTS (x86_64-pc-linux-gnu)
#>   packages:       nanoarrow 0.10.0, tibble 3.3.1, vctrs 0.7.4, rlang 1.3.0,
#>                   bit64 4.8.6, blob 1.3.0, hms 1.1.4, dplyr 1.2.1, duckdb
#>                   2.0.1, dbplyr 2.6.1, targets 1.12.1
#>   catalogs:       rest, memory, directory
#>   storage:        local
#>   threads:        2
#>   time limit:     300 seconds
#>   HTTPS:          works
#>   time zone:      UTC
#>   variables set:  <none>
```
