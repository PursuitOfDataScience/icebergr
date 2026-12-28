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
#>   iceberg-rust:   0.11.0+9d1e6e2
#>   arrow (Rust):   60.3.0
#>   spec versions:  v1, v2
#>   catalogs:       rest, memory, directory
#>   storage:        local
#>   cargo features: <none>
#> 
#>   Supported (60):
#>     + Read table (Arrow)
#>     + Arrow stream out
#>     + Copy into DuckDB
#>     + Predicate pushdown
#>     + Projection pushdown
#>     + Row group pruning
#>     + Metadata columns
#>     + Snapshot time travel
#>     + Timestamp time travel
#>     + Branch and tag reads
#>     + Manage branches and tags
#>     + Rollback
#>     + Snapshot history
#>     + Citations of what was read
#>     + Metadata tables
#>     + Append writes
#>     + Add existing Parquet files
#>     + Streaming appends
#>     + Row-level deletes (write)
#>     + Overwrite writes
#>     + MERGE / upsert
#>     + Writes to a branch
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
#>     + Filters on fields of a struct
#>     + Table properties (read)
#>     + Table properties (write)
#>     + Add and drop columns
#>     + Rename, retype or reorder columns
#>     + Partition evolution
#>     + Snapshot expiry
#>     + Orphan file removal
#>     + Compaction
#>     + Format version upgrade
#>     + Sort order replacement
#>     + dplyr verbs
#>     + Handles survive serialisation
#>     + targets pipelines
#>     + Row limit pushdown
#>     + Spec v1 tables
#>     + Spec v2 tables
#> 
#>   Partial (1):
#>     ~ Spec v3 tables - Read, with deletion vectors applied by iceberg-rust
#>         0.11; writing to one is not supported
#> 
#>   Not supported (10):
#>     - Signed REST requests (AWS SigV4) - For the REST catalogs of AWS Glue and
#>         S3 Tables; requires the optional 's3' Cargo feature, which the
#>         r-universe binaries include
#>     - Storage keys from the catalog - Asked for with each table and renewed
#>         before they end; requires the 's3', 'gcs' or 'azure' Cargo feature, all
#>         of which the r-universe binaries include
#>     - Row filters and masks of a catalog - Not applied by this version of
#>         icebergr, which refuses a table of which a catalog shows an account
#>         only a part
#>     - AWS Glue catalog - Requires the optional 'glue' Cargo feature
#>     - Object storage (S3) - Requires the optional 's3' Cargo feature, which the
#>         r-universe binaries include
#>     - Google Cloud Storage - Requires the optional 'gcs' Cargo feature, which
#>         the r-universe binaries include
#>     - Azure Data Lake Storage - Requires the optional 'azure' Cargo feature,
#>         which the r-universe binaries include
#>     - Reading a single field of a struct - iceberg-rust reads a struct column
#>         as a whole; select it and take the field in R
#>     - Hadoop/filesystem catalog - Not implemented in iceberg-rust; the
#>         directory catalog reads and writes Spark's Hadoop layout
#>     - Table encryption - Not exposed by this version of icebergr

# Check a capability before relying on it.
features <- support$features
features[features$feature == "Spec v3 tables", ]
#> # A tibble: 1 × 3
#>   feature        supported reason                                               
#>   <chr>          <lgl>     <chr>                                                
#> 1 Spec v3 tables NA        Read, with deletion vectors applied by iceberg-rust …
```
