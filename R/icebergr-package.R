#' @description
#' A native Apache Iceberg client for R. Rather than reaching Iceberg through a
#' query engine such as DuckDB, icebergr talks to it directly, through
#' `iceberg-rust`, and hands you the table itself: its snapshots, its schema as of
#' each of them, its scan plan, and changes that commit new snapshots.
#'
#' @section Getting started:
#' Connect to a catalog with [icebergr_catalog()], open a table with
#' [icebergr_table()], and read it with [icebergr_scan()] and
#' [icebergr_collect()]. See `vignette("getting-started", package = "icebergr")`.
#'
#' @section What is supported:
#' Catalog and namespace management (REST, AWS Glue, `memory`, and a
#' `directory` catalog for local and shared-filesystem warehouses), schema,
#' partition, sort order, reference and file inspection, reads with predicate
#' and projection pushdown, snapshot and branch time travel, Arrow streams out,
#' partitioned appends, deletes, overwrites and upserts that honour the table's
#' write properties, changes to a table's properties, columns, partitioning, sort
#' order and format version (1 to 3), tags, branches and rollbacks, and upkeep:
#' compaction, snapshot expiry and the removal of files that nothing needs.
#' [icebergr_spec_support()] reports the full matrix for your specific build.
#'
#' @section Credentials:
#' Credentials are read from environment variables and are never accepted as
#' function arguments, so they cannot end up in a saved script or an `.Rhistory`
#' file. See `vignette("catalog-configuration", package = "icebergr")`.
#'
#' @section Options:
#' * `icebergr.progress`: a call that takes longer than two seconds in an interactive session
#'   says on one line how many files and rows it has read, and how many rows it has written.
#'   `FALSE` turns that off, and `TRUE` shows it in a script as well.
#' * `icebergr.decimal`: `"character"` reads decimals as text, which is exact; see
#'   [icebergr_collect()].
#' * `icebergr.unsupported`: `"local"` has R evaluate the conditions that Iceberg cannot; see
#'   [icebergr_scan()].
#'
#' @section Trademarks:
#' Apache, Apache Iceberg and Iceberg are trademarks of The Apache Software
#' Foundation. icebergr is a community package and is not affiliated with,
#' sponsored by or endorsed by the ASF.
#'
#' @keywords internal
#' @useDynLib icebergr, .registration = TRUE
#' @importFrom rlang warn
#' @importFrom utils head
"_PACKAGE"
