# A line that says how far a long call has got.

# After how many seconds it shows, and how many each version of it stays at least.
progress_after <- 2
progress_every <- 0.25

#' Evaluate `code`, which calls into Rust, with a line that says how far it has got
#'
#' The line is written by `tick()` in src/rust/src/progress.rs, which also has the counts. Only
#' the outermost of several calls has one.
#' @noRd
with_progress <- function(code) {
  if (!shows_progress()) {
    return(code)
  }
  rs_progress(progress_after, progress_every)
  on.exit(rs_progress(NULL, 0))
  code
}

#' Whether there is somebody to read it
#'
#' Not in a document, where every version of the line would stand below the last, nor in a
#' console that cannot go back to the start of a line.
#' @noRd
shows_progress <- function() {
  wanted <- getOption("icebergr.progress")
  if (!is.null(wanted)) {
    return(isTRUE(wanted))
  }
  # rlang's function is FALSE in documents and tests as well.
  rlang::is_interactive() &&
    !isTRUE(getOption("rstudio.notebook.executing")) &&
    (!requireNamespace("cli", quietly = TRUE) || cli::is_dynamic_tty(stderr()))
}
