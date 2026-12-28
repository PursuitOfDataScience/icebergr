# What somebody who reads a bug report asks for first.

#' What a report of a problem should say
#'
#' Shows on one screen which versions are at work, what this build of icebergr has, which
#' settings are in force, and whether HTTPS works on this computer. Paste it into a report at
#' <https://github.com/PursuitOfDataScience/icebergr/issues>.
#'
#' Of the environment variables that icebergr or its connections heed, it shows the names of
#' those that are set, and never what they hold: many are secrets. It opens no connection and
#' sends nothing.
#'
#' @return A list of class `icebergr_sitrep`, which prints as described: the `versions` of
#'   icebergr, `iceberg-rust` and `arrow`, the version of `R`, the `platform`, the `packages`
#'   that icebergr works with, `catalogs` and `storage` of this build, `threads` and
#'   `time_limit` in seconds (`Inf` for none), `https`, which is `NA` if it works and else says
#'   why not, `time_zone`, the names in `variables`, and the `options` that are set.
#'
#' @seealso [icebergr_spec_support()] for what icebergr can do with a table.
#'
#' @examples
#' icebergr_sitrep()
#' @export
icebergr_sitrep <- function() {
  info <- build_info()
  here <- rs_sitrep()
  packages <- c(
    "nanoarrow", "tibble", "vctrs", "rlang", "bit64", "blob", "hms",
    "dplyr", "duckdb", "dbplyr", "targets"
  )
  packages <- packages[vapply(packages, function(p) nzchar(system.file(package = p)), NA)]
  variables <- names(Sys.getenv())
  heeded <- paste0(
    "^(ICEBERGR|AWS)_|^GOOGLE_APPLICATION_CREDENTIALS$|^SSL_CERT_(FILE|DIR)$|",
    "^(HTTP|HTTPS|ALL|NO)_PROXY$"
  )
  set <- options()
  structure(
    list(
      versions = c(
        icebergr = version_of("icebergr"),
        "iceberg-rust" = info$iceberg_rust_version,
        arrow = info$arrow_version
      ),
      R = paste(R.version$major, R.version$minor, sep = "."),
      platform = paste0(utils::osVersion, " (", R.version$platform, ")"),
      packages = vapply(packages, version_of, ""),
      catalogs = info$catalogs,
      storage = info$storage,
      threads = here$threads,
      time_limit = here$time_limit,
      https = here$https,
      time_zone = Sys.timezone(),
      variables = sort(variables[grepl(heeded, variables, ignore.case = TRUE) & nzchar(Sys.getenv(variables))]),
      options = set[startsWith(names(set), "icebergr.")]
    ),
    class = "icebergr_sitrep"
  )
}

#' @noRd
version_of <- function(package) as.character(utils::packageVersion(package))

#' @export
print.icebergr_sitrep <- function(x, ...) {
  cat("<icebergr_sitrep>\n")
  named <- function(x) paste(names(x), x, collapse = ", ")
  cat_field("versions:", named(x$versions))
  cat_field("R:", paste0(x$R, " on ", x$platform))
  cat_field("packages:", named(x$packages))
  cat_field("catalogs:", paste(x$catalogs, collapse = ", "))
  cat_field("storage:", paste(x$storage, collapse = ", "))
  cat_field("threads:", x$threads)
  cat_field("time limit:", if (is.finite(x$time_limit)) paste(x$time_limit, "seconds") else "none")
  cat_field("HTTPS:", if (is.na(x$https)) "works" else x$https)
  cat_field("time zone:", if (is.na(x$time_zone)) "unknown" else x$time_zone)
  cat_field("variables set:", if (length(x$variables)) paste(x$variables, collapse = ", ") else "<none>")
  if (length(x$options)) {
    cat_field("options:", paste(names(x$options), vapply(x$options, rlang::as_label, ""), sep = " = ", collapse = ", "))
  }
  invisible(x)
}
