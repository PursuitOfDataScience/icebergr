<!-- README.md is generated from README.Rmd. Please edit that file -->

# icebergr <img src="man/figures/logo.png" align="right" height="139" alt="" />

<!-- badges: start -->
[![CRAN status](https://www.r-pkg.org/badges/version/icebergr)](https://CRAN.R-project.org/package=icebergr)
[![CRAN downloads](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fcranlogs.r-pkg.org%2Fdownloads%2Ftotal%2F1990-01-01%3A2030-01-01%2Ficebergr&query=%24%5B0%5D.downloads&label=downloads&color=blue)](https://CRAN.R-project.org/package=icebergr)
[![R-CMD-check](https://github.com/PursuitOfDataScience/icebergr/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/PursuitOfDataScience/icebergr/actions/workflows/R-CMD-check.yaml)
<!-- badges: end -->

**Read, write, time-travel and maintain Apache Iceberg tables, straight from R.**\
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
tbl <- icebergr_example_table() # a real Iceberg table, built on your machine

icebergr_collect(icebergr_scan(tbl, filter = amount > 997, select = c("id", "event", "amount")))
#> # A tibble: 3 × 3
#>      id event    amount
#>   <int> <chr>     <dbl>
#> 1  1498 refund      998
#> 2  1499 purchase    999
#> 3  1500 refund     1000
```

The filter runs inside Iceberg, which skips whole files before reading a byte:

<img src="man/figures/data-path.png" width="100%" alt="A filter written in R is pushed down into iceberg-rust, which plans the scan, prunes files and row groups, reads two of six data files, and returns the result to R over the Arrow C stream." />

## ✍️ Write, partition, travel back

```r
catalog <- icebergr_catalog("directory", warehouse = "~/warehouse") # persists across sessions
tbl <- icebergr_write(catalog, "shop.events", icebergr_collect(tbl), partition_by = "month(day)")
icebergr_count(icebergr_scan(tbl, filter = day >= as.Date("2024-06-01"))) # one partition read
#> [1] 500

first <- icebergr_snapshots(tbl)$snapshot_id[[1]]
tbl <- icebergr_append(tbl, head(icebergr_collect(tbl), 2)) # a new snapshot, nothing rewritten
c(now = icebergr_count(tbl), then = icebergr_count(icebergr_scan(tbl, snapshot_id = first)))
#>  now then
#> 1002 1000
```

Tables are maintained in place too: properties, added and dropped columns, snapshot
expiry and sort orders, each one commit.

## 🔌 Your own catalog

Put your token in `~/.Renviron` as `ICEBERGR_REST_TOKEN=...` and restart R, then:

```r
catalog <- icebergr_catalog("rest", uri = "https://your.catalog")
tbl <- icebergr_table(catalog, "db.events")
```

AWS Glue, object storage and every other setting:
[catalog configuration](https://pursuitofdatascience.github.io/icebergr/articles/catalog-configuration.html).

## 🗺️ What works

| | ✅ Works | 🚫 Not yet |
| --- | --- | --- |
| **Read** | filter and column pushdown · merge-on-read deletes · Arrow streams · dplyr verbs | 🦀 `limit` pushdown · 🦀 filters on nested fields |
| **Time travel** | by snapshot id, time, branch or tag · the schema as of any snapshot | |
| **Write** | partitioned appends · create, drop, rename · table write properties | 🦀 deletes, `MERGE`, overwrite |
| **Maintain** | properties · add and drop columns · expire snapshots · sort order | 🦀 partition evolution · 🦀 column renames |
| **Catalogs** | REST · local `directory` · `memory` · ⚙️ AWS Glue · ⚙️ S3, GCS, Azure | |

⚙️ in the r-universe binaries, or opt-in from source · 🦀 missing in `iceberg-rust` itself ·
`icebergr_spec_support()` lists everything for your build.

## 💡 Good to know

| | |
| --- | --- |
| 🔑 | Credentials come from environment variables, never arguments, and never travel over plain `http://`. |
| 🆔 | Snapshot ids are `character`: they are 64-bit integers, and a double holds 53 bits. |
| 🔢 | Install `bit64` so `long` columns stay exact past 2^53; use `decimal = "character"` for exact decimals. |
| 🧵 | Parallel writers: give them a `directory` or REST catalog, which commit atomically. |
| 🏷️ | Partitioning by a column with a dot in its name? Name the field: `partition_by = c(Petal_Width = "Petal.Width")`. |
| 🐢 | `limit` applies after the scan. To read less, filter. |

## 📜 Licence

GPL (>= 3); bundled Rust crates keep their own licences (`inst/NOTICE`, `LICENSE.note`).
Apache, Apache Iceberg and Iceberg are trademarks of The Apache Software Foundation;
icebergr is a community package, not affiliated with or endorsed by the ASF.
