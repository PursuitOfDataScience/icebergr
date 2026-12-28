<!-- README.md is generated from README.Rmd. Please edit that file -->

# icebergr <img src="man/figures/logo.png" align="right" height="139" alt="" />

<!-- badges: start -->
[![CRAN status](https://www.r-pkg.org/badges/version/icebergr)](https://CRAN.R-project.org/package=icebergr)
[![CRAN downloads](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fcranlogs.r-pkg.org%2Fdownloads%2Ftotal%2F1990-01-01%3A2030-01-01%2Ficebergr&query=%24%5B0%5D.downloads&label=downloads&color=blue)](https://CRAN.R-project.org/package=icebergr)
[![R-CMD-check](https://github.com/PursuitOfDataScience/icebergr/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/PursuitOfDataScience/icebergr/actions/workflows/R-CMD-check.yaml)
<!-- badges: end -->

**Read, write, update and time-travel Apache Iceberg tables, straight from R.**\
No Spark, no JVM, no SQL engine in the middle. 🧊

## 📦 Installation

```r
# the CRAN release
install.packages("icebergr")

# or from r-universe, whose binaries also reach S3, Google Cloud Storage and Azure
install.packages("icebergr", repos = c(
  "https://pursuitofdatascience.r-universe.dev",
  "https://cloud.r-project.org"
))
```

On Windows and macOS that is a prebuilt binary. On Linux, R compiles it, so install
[Rust](https://rustup.rs) 1.88 or newer first:

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

## 🔍 Read

```r
library(icebergr)
library(dplyr)
tbl <- icebergr_example_table() # a real Iceberg table, built on your machine

tbl |>
  filter(amount > 997) |>
  select(id, event, amount) |>
  collect()
#> # A tibble: 3 × 3
#>      id event    amount
#>   <int> <chr>     <dbl>
#> 1  1498 refund      998
#> 2  1499 purchase    999
#> 3  1500 refund     1000
```

The filter runs inside Iceberg, which skips whole files before reading a byte:

<img src="man/figures/data-path.png" width="100%" alt="A filter written in R is pushed down into iceberg-rust, which plans the scan, prunes files and row groups, reads two of six data files, and returns the result to R over the Arrow C stream." />

## ✍️ Write, update, travel back

```r
dir.create("~/warehouse")
catalog <- icebergr_catalog("directory", warehouse = "~/warehouse")
tbl <- icebergr_write(catalog, "shop.events", collect(tbl), partition_by = "month(day)")
tbl <- icebergr_create_tag(tbl, "as-submitted")

tbl <- icebergr_delete(tbl, event == "refund")
#> Deleted 250 rows.
#> ℹ 2 files written again.
tbl <- icebergr_upsert(tbl, data.frame(id = c(1, 9999), amount = c(0, 42)), by = "id")
#> Added 1 row and updated 1.
#> ℹ 1 file written again.

c(now = icebergr_count(tbl), then = icebergr_count(icebergr_scan(tbl, ref = "as-submitted")))
#>  now then
#>  751 1000
icebergr_cite(tbl) # a snapshot id and a checksum, for the paper
```

Each change is one commit, which Spark, DuckDB and PyIceberg see whole or not at all.

## 🔌 Your own catalog

Put your token in `~/.Renviron` as `ICEBERGR_REST_TOKEN=...` and restart R, then:

```r
catalog <- icebergr_catalog("rest", uri = "https://your.catalog")
tbl <- icebergr_table(catalog, "db.events")
```

AWS Glue, object storage and every other setting:
[catalog configuration](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.html).

## 🗺️ What it does

| | |
| --- | --- |
| **Read** | dplyr verbs · filters, columns and limits that skip files · Arrow streams · DuckDB · only the rows added since last time |
| **Write** | append · overwrite · delete · upsert · partitions and sort orders · Parquet files that are there already |
| **Time travel** | by snapshot, time, tag or branch · roll back · citations that can be verified |
| **Look after** | add, rename, widen and drop columns · partition in another way · compact small files · expire snapshots · clear out orphaned files |
| **Format** | versions 1, 2 and 3 · nested columns, variants, geometry, nanoseconds, defaults |
| **Catalogs** | REST · local `directory` · `memory` · ⚙️ AWS Glue and S3 Tables · ⚙️ S3, GCS, Azure |

⚙️ in the r-universe binaries, or opt-in from source · `icebergr_spec_support()` lists
everything for your build · the same tasks
[in Python, Spark and DuckDB](https://pursuitofdatascience.github.io/icebergr/articles/coming-from.html)

## 💡 Good to know

| | |
| --- | --- |
| 🔑 | Credentials come from environment variables, never arguments, and never travel over plain `http://`. |
| 🆔 | Snapshot ids are `character`: they are 64-bit integers, and a double holds 53 bits. |
| 🔢 | Install `bit64` so `long` columns stay exact past 2^53; use `decimal = "character"` for exact decimals. |
| 🧵 | Parallel writers: give them a `directory` or REST catalog, which commit atomically. |
| 🩺 | `icebergr_sitrep()` describes your setup, and `icebergr_check()` looks a table over. |

## 📜 Licence

GPL (>= 3); bundled Rust crates keep their own licences (`inst/NOTICE`, `LICENSE.note`).
Apache, Apache Iceberg and Iceberg are trademarks of The Apache Software Foundation;
icebergr is a community package, not affiliated with or endorsed by the ASF.
