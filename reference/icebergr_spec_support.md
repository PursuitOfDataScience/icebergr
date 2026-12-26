# What this build of icebergr supports

Reports the supported Iceberg spec versions and a feature-by-feature
matrix, resolved against the optional Cargo features this particular
binary was compiled with. Checking here is more reliable than inferring
from the documentation, because optional features change what is
available.

## Usage

``` r
icebergr_spec_support()
```

## Value

A list with class `icebergr_spec_support`:

- `iceberg_rust_version`:

  The `iceberg-rust` this build contains: a release, or
  `"0.11.0+224f0a5"` for a revision of the development branch after that
  release, which is kept at
  <https://github.com/PursuitOfDataScience/iceberg-rust>.

- `arrow_version`:

  The version of the Rust `arrow` crate the interchange layer was built
  against.

- `spec_versions`:

  Iceberg table spec versions that can be read and written.

- `catalogs`:

  Catalog types available in this build.

- `storage`:

  Storage backends available in this build: `"local"`, and `"s3"`,
  `"gcs"` and `"azure"` when compiled in.

- `cargo_features`:

  Optional Cargo features compiled in.

- `features`:

  A tibble of `feature`, `supported` and `reason`. `supported` is
  `TRUE`, `FALSE`, or `NA` for something this build supports only in
  part, with `reason` saying which part. A feature that depends on an
  optional Cargo feature is resolved against this build, so it is `TRUE`
  or `FALSE` here and never `NA`.

## Examples

``` r
support <- icebergr_spec_support()
support
#> <icebergr_spec_support>
#>   iceberg-rust:   0.11.0+fdd4c50
#>   arrow (Rust):   60.3.0
#>   spec versions:  v1, v2
#>   catalogs:       rest, memory, directory
#>   storage:        local
#>   cargo features: <none>
#> 
#>   Supported (44):
#>     + Read table (Arrow)
#>     + Arrow stream out
#>     + Predicate pushdown
#>     + Projection pushdown
#>     + Row group pruning
#>     + Metadata columns
#>     + Snapshot time travel
#>     + Timestamp time travel
#>     + Branch and tag reads
#>     + Snapshot history
#>     + Metadata tables
#>     + Append writes
#>     + Streaming appends
#>     + Create table
#>     + Partitioned table creation
#>     + Append to a partitioned table
#>     + Table write properties
#>     + Sorted writes
#>     + Create and drop namespaces
#>     + Namespace properties
#>     + Drop and purge tables
#>     + Rename tables
#>     + Register existing table
#>     + REST catalog
#>     + In-process memory catalog
#>     + Directory catalog
#>     + Read positional deletes
#>     + Read equality deletes
#>     + Nested types (read/write)
#>     + uuid and fixed columns
#>     + Exact decimals
#>     + Decimal predicates
#>     + Nanosecond timestamps
#>     + Time of day (hms)
#>     + Table properties (read)
#>     + Table properties (write)
#>     + Add and drop columns
#>     + Snapshot expiry
#>     + Format version upgrade
#>     + Sort order replacement
#>     + dplyr verbs
#>     + Handles survive serialisation
#>     + Spec v1 tables
#>     + Spec v2 tables
#> 
#>   Partial (1):
#>     ~ Spec v3 tables - Read, with deletion vectors applied by iceberg-rust
#>         0.11; writing to one is not supported
#> 
#>   Not supported (15):
#>     - AWS Glue catalog - Requires the optional 'glue' Cargo feature
#>     - Object storage (S3) - Requires the optional 's3' Cargo feature, which the
#>         r-universe binaries include
#>     - Google Cloud Storage - Requires the optional 'gcs' Cargo feature, which
#>         the r-universe binaries include
#>     - Azure Data Lake Storage - Requires the optional 'azure' Cargo feature,
#>         which the r-universe binaries include
#>     - Nested field pushdown - iceberg-rust cannot plan a scan filtered or
#>         projected on a nested field; read the parent column and filter in R
#>     - Rename, retype or reorder columns - iceberg-rust 0.11's schema action
#>         adds and drops columns only
#>     - Orphan file removal - Not in this version of icebergr: deleting files no
#>         snapshot references needs every retained manifest read and a margin for
#>         writes in flight
#>     - Hadoop/filesystem catalog - Not implemented in iceberg-rust; the
#>         directory catalog reads and writes Spark's Hadoop layout
#>     - Row limit pushdown - iceberg-rust has no row limit in its scan API; limit
#>         is applied after the scan
#>     - Row-level deletes (write) - iceberg-rust 0.11 can write an equality
#>         delete file but its transaction API has no action that commits one, so
#>         there is no path to a snapshot
#>     - MERGE / upsert - Needs row-level deletes plus an overwrite, neither of
#>         which iceberg-rust 0.11 can commit
#>     - Overwrite writes - iceberg-rust 0.11 has no overwrite or rewrite
#>         transaction action; fast_append is the only way to add files
#>     - Partition evolution - iceberg-rust 0.11 has no transaction action that
#>         adds a partition spec
#>     - Compaction / maintenance - Compaction needs a rewrite action iceberg-rust
#>         0.11 does not have
#>     - Table encryption - Not exposed by this version of icebergr

# Check a capability before relying on it.
features <- support$features
features[features$feature == "MERGE / upsert", ]
#> # A tibble: 1 × 3
#>   feature        supported reason                                               
#>   <chr>          <lgl>     <chr>                                                
#> 1 MERGE / upsert FALSE     Needs row-level deletes plus an overwrite, neither o…
```
