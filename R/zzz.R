# Load-time setup: conditional registration of the dplyr methods.
#
# dplyr is not a dependency: it would be a heavy import for the sake of a few
# generics. Instead the methods are registered at load time if and when dplyr is
# present, so `collect(tbl)` works for tidyverse users while
# `icebergr_collect(tbl)` always works.

.onLoad <- function(libname, pkgname) {
  methods <- dplyr_methods()
  for (class in c("icebergr_scan", "icebergr_table")) {
    for (verb in names(methods)) {
      s3_register(paste0("dplyr::", verb), class, methods[[verb]])
    }
    s3_register("pillar::glimpse", class, glimpse_scan)
    # Both for glimpse(), which asks for them.
    s3_register("pillar::tbl_nrow", class, function(x, ...) nrow(x))
    s3_register("pillar::tbl_sum", class, function(x, ...) c(table = "Iceberg"))
  }
  invisible()
}

# The standard s3_register() helper distributed with vctrs and rlang (MIT
# licensed), which exists precisely so that a package can register methods for
# generics it does not depend on.
s3_register <- function(generic, class, method = NULL) {
  stopifnot(is.character(generic), length(generic) == 1L)
  stopifnot(is.character(class), length(class) == 1L)
  # Used when the other package is loaded, by which time a loop has gone on.
  force(method)

  pieces <- strsplit(generic, "::")[[1L]]
  stopifnot(length(pieces) == 2L)
  package <- pieces[[1L]]
  generic <- pieces[[2L]]

  caller <- parent.frame()

  get_method_env <- function() {
    top <- topenv(caller)
    if (isNamespace(top)) asNamespace(environmentName(top)) else caller
  }

  get_method <- function(method) {
    if (is.null(method)) {
      get(paste0(generic, ".", class), envir = get_method_env())
    } else {
      method
    }
  }

  register <- function(...) {
    envir <- asNamespace(package)
    # An older version of the package may not have the generic yet.
    if (exists(generic, envir, inherits = FALSE)) {
      registerS3method(generic, class, get_method(method), envir = envir)
    }
  }

  # Register now if the package is already loaded, and again on any later load,
  # since the generic's package may be attached after us.
  setHook(packageEvent(package, "onLoad"), register)
  if (isNamespaceLoaded(package)) {
    register()
  }
  invisible()
}
