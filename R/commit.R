# Committing a change to a table, from any of the functions that make one.

# The table after `commit`, a call into Rust that changes `tbl`'s table and returns a
# pointer to the result, or `NULL` if there was nothing to change. It is evaluated here,
# between two looks at the table's metadata directory.
#
# A `memory` catalog lives inside one R process. Two of them on one warehouse would
# each commit the next version of a table, and what one of them did would be missing
# from the table's history, with no message. Nothing can prevent that for certain, so
# this looks for another process's version before the commit and after it. The other
# catalogs commit atomically.
#' @noRd
committed <- function(tbl, commit, call = rlang::caller_env()) {
  guarded <- identical(own(tbl, "catalog")$type, "memory")
  if (guarded) {
    # The catalog's own view, which includes the commits this process made through
    # other handles: only a newer file on disk than that is another process's.
    check_no_newer_metadata(new_icebergr_table(rs_table_reload(ptr_of(tbl)), own(tbl, "catalog")), call = call)
  }
  ptr <- with_progress(commit)
  if (is.null(ptr)) {
    return(NULL)
  }
  out <- new_icebergr_table(ptr, own(tbl, "catalog"))
  if (guarded) check_no_fork(out, call = call)
  out
}

# How many times more to try what another writer's commit was in the way of: as often as
# the table asks for, which iceberg-rust does within a commit too.
#' @noRd
commit_retries <- function(tbl) {
  as.integer(min(commit_setting(tbl, "commit.retry.num-retries", 4), .Machine$integer.max))
}

# A number that the table's properties have for commits, or `default` if they have none.
#' @noRd
commit_setting <- function(tbl, name, default) {
  properties <- rs_table_properties(ptr_of(tbl))
  value <- suppressWarnings(as.numeric(properties$value[match(name, properties$name)]))
  if (is.na(value)) default else max(value, 0)
}

# The local metadata directory and version of a handle's metadata file, or NULL
# when it is not a local `<...>/metadata/<file>` the checks below can list.
#' @noRd
local_metadata <- function(tbl) {
  location <- own(tbl, "metadata_location")
  if (is.null(location) || !is_local_dir(location)) {
    return(NULL)
  }
  location <- local_path(location)
  dir <- dirname(location)
  version <- metadata_file_version(location)
  if (is.na(version) || !dir.exists(dir)) {
    return(NULL)
  }
  list(dir = dir, version = version, file = location)
}

# Refuse a commit when another process has already made a newer version than this
# catalog knows about.
#' @noRd
check_no_newer_metadata <- function(tbl, call = rlang::caller_env()) {
  local <- local_metadata(tbl)
  if (is.null(local)) {
    return(invisible(NULL))
  }
  found <- metadata_files(local$dir)
  if (any(found$versions > local$version)) {
    newest <- max(found$versions)
    abort(
      c(
        paste0(
          "Another writer has committed version ", format(newest, scientific = FALSE),
          " of this table since this catalog loaded version ",
          format(local$version, scientific = FALSE), "."
        ),
        i = "A change made now would fork the table and lose one of the two commits.",
        i = paste(
          "Re-register the table's directory with icebergr_register_table() and",
          "try again, or use a `directory` catalog, which commits atomically."
        )
      ),
      class = "icebergr_concurrent_commit",
      call = call
    )
  }
  invisible(NULL)
}

# After a commit: if another process made the same version at the same time, the
# table has forked, and the user has to hear about it now.
#' @noRd
check_no_fork <- function(tbl, call = rlang::caller_env()) {
  local <- local_metadata(tbl)
  if (is.null(local)) {
    return(invisible(NULL))
  }
  found <- metadata_files(local$dir)
  same <- found$files[found$versions == local$version]
  if (length(same) > 1L) {
    abort(
      c(
        paste0(
          "This change is version ", format(local$version, scientific = FALSE),
          " of the table, and another writer made a version ",
          format(local$version, scientific = FALSE), " at the same time: the table has forked."
        ),
        i = paste0("Files: ", paste(basename(same), collapse = ", "), "."),
        i = paste(
          "Each file holds only its own writer's change. Decide which to keep,",
          "move the other out of the metadata directory, and make its change again.",
          "A `directory` catalog commits atomically and prevents this."
        )
      ),
      class = "icebergr_concurrent_commit",
      call = call
    )
  }
  invisible(NULL)
}
