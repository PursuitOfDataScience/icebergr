# Shared helpers.

# Caches the result of the first successful call into the compiled library, so
# the availability check costs nothing after the first use.
the <- new.env(parent = emptyenv())

#' Fail clearly when the compiled Rust library is unusable
#'
#' A package that loaded but cannot reach its own compiled routines is almost
#' always a half-finished source install -- a build that failed after the R code
#' was copied into place. Saying so beats a bare "object not found".
#' @noRd
ensure_rust <- function(call = rlang::caller_env()) {
  if (isTRUE(the$rust_ok)) {
    return(invisible(TRUE))
  }

  info <- tryCatch(rs_build_info(), error = function(e) e)
  if (inherits(info, "error")) {
    abort(
      c(
        "The compiled Rust component of icebergr is not available.",
        i = "The package was loaded, but its native routines could not be called.",
        x = paste("Underlying error:", conditionMessage(info)),
        i = paste(
          "This usually means the source install did not finish. Reinstall with",
          "`install.packages(\"icebergr\", type = \"source\")` and check the build",
          "log for cargo errors."
        ),
        i = "icebergr needs a Rust toolchain: https://rust-lang.org/tools/install/"
      ),
      class = "icebergr_rust_unavailable",
      call = call
    )
  }

  the$rust_ok <- TRUE
  the$build_info <- info
  invisible(TRUE)
}

#' @noRd
build_info <- function() {
  ensure_rust()
  the$build_info
}

#' Split a table's identifier into the levels of its namespace and a name
#'
#' A string is split at its dots, so `"a.b.events"` is the table `"events"` in the
#' namespace `c("a", "b")`. In a vector each element is a level as it stands, the last
#' one the table, which is the way to give a name that has a dot in it. A name with no
#' namespace is an error, since Iceberg tables always live in one.
#' @noRd
parse_identifier <- function(x, arg = "table", call = rlang::caller_env()) {
  if (!is.character(x) || !length(x) || anyNA(x) || !all(nzchar(x))) {
    abort(
      paste0(
        "`", arg, "` must name a table, as \"db.events\" or c(\"db\", \"events\") does, ",
        "without an `NA` or an empty name."
      ),
      call = call
    )
  }

  x <- text_for_rust(x)
  parts <- if (length(x) == 1L) name_levels(x) else as.character(x)
  if (length(parts) < 2L || !all(nzchar(parts))) {
    abort(
      c(
        paste0("Could not read ", encodeString(x, quote = "\""), " as a table identifier."),
        i = "Use \"namespace.table\", for example \"db.events\".",
        i = "Nested namespaces are written \"a.b.table\"."
      ),
      call = call
    )
  }
  check_levels(parts, arg, call)

  list(
    namespace = parts[-length(parts)],
    name = parts[[length(parts)]]
  )
}

#' A table's or namespace's name as one string, for a message
#' @noRd
name_label <- function(levels) {
  paste(unlist(levels, use.names = FALSE), collapse = ".")
}

#' Refuse the names that mean a directory in every path and every address
#' @noRd
check_levels <- function(levels, arg, call) {
  bad <- levels[levels %in% c(".", "..")]
  if (length(bad)) {
    abort(
      paste0("`", arg, "` has the level \"", bad[[1L]], "\", which cannot be a name."),
      call = call
    )
  }
  invisible(NULL)
}

#' Run `code`, which looks for what `x` names
#'
#' If that is not there, and dots were taken to separate its levels, the error says how a
#' name that has a dot in it is given.
#' @param x The name as the user gave it.
#' @param table Whether it is a table's name, or a namespace's.
#' @noRd
looking_for <- function(x, code, table = TRUE) {
  hint <- dots_hint(x, table)
  if (is.null(hint)) {
    return(code)
  }
  tryCatch(code, icebergr_not_found = function(e) {
    e$body <- c(e$body, hint)
    rlang::cnd_signal(e)
  })
}

#' @noRd
dots_hint <- function(x, table = TRUE) {
  if (length(x) != 1L || inherits(x, "AsIs") || length(name_levels(x)) < 2L + table) {
    return(NULL)
  }
  c(i = if (table) {
    paste(
      "Each dot separates two levels. If one is part of a name, give the levels one by one,",
      "as in c(\"db\", \"daily.v2\")."
    )
  } else {
    "Each dot separates two levels. If it is part of the name, put it in I(), as in I(\"a.b\")."
  })
}

#' The levels of a dotted name, those that are empty too
#' @noRd
name_levels <- function(x) {
  # strsplit() leaves out one that is empty at the end.
  strsplit(paste0(x, "."), ".", fixed = TRUE)[[1L]]
}

#' @noRd
check_string <- function(x, arg, allow_null = TRUE, call = rlang::caller_env()) {
  if (is.null(x)) {
    if (allow_null) {
      return(invisible(NULL))
    }
    abort(paste0("`", arg, "` must not be NULL."), call = call)
  }
  if (!is.character(x) || length(x) != 1L || is.na(x)) {
    abort(paste0("`", arg, "` must be a single string."), call = call)
  }
  invisible(NULL)
}

#' @noRd
check_bool <- function(x, arg, call = rlang::caller_env()) {
  if (!is.logical(x) || length(x) != 1L || is.na(x)) {
    abort(paste0("`", arg, "` must be TRUE or FALSE."), call = call)
  }
  invisible(NULL)
}

#' @param max Optional inclusive upper bound, for a count that has to survive
#'   being narrowed to a C `int` on the way into Rust. Without it, `as.integer()`
#'   turns anything past `.Machine$integer.max` into `NA` and the failure
#'   surfaces much later, as "Must not be NA".
#' @noRd
check_count <- function(x, arg, max = NULL, call = rlang::caller_env()) {
  if (is.null(x)) {
    return(invisible(NULL))
  }
  if (!is.numeric(x) || length(x) != 1L || is.na(x) || x < 0 || x != trunc(x)) {
    abort(paste0("`", arg, "` must be a single non-negative whole number, or NULL."), call = call)
  }
  if (!is.null(max) && x > max) {
    abort(
      paste0(
        "`", arg, "` must be at most ", format(max, scientific = FALSE), "."
      ),
      call = call
    )
  }
  invisible(NULL)
}

#' Fail clearly on a handle whose Rust object did not survive the trip
#'
#' An `icebergr_catalog` or `icebergr_table` holds an external pointer. R
#' serialises the pointer's box but never the Rust value behind it, so a handle
#' that has been through `saveRDS()`, restored from `.RData`, or sent to a
#' serialising parallel worker comes back pointing at nothing. Dereferencing it
#' is caught in Rust, but the message describes the mechanism rather than the
#' mistake.
#'
#' `why` is the error of an attempt to reconnect.
#' @noRd
check_live_ptr <- function(x, what, call = rlang::caller_env(), why = NULL) {
  if (ptr_is_dead(x)) {
    abort(
      c(
        paste0("This ", what, " handle is no longer usable."),
        i = paste(
          "Handles hold a pointer into the Rust side, which does not survive",
          "saveRDS(), a restored .RData, or a parallel worker that serialises",
          "its inputs."
        ),
        i = if (!is.null(why)) {
          "Reconnecting it failed, for the reason below."
        } else {
          paste(
            "It cannot reconnect on its own because its catalog was given a",
            "credential through `...`, which is never stored. Open it again",
            "with `icebergr_catalog()`."
          )
        }
      ),
      class = "icebergr_dead_handle",
      parent = why,
      call = call
    )
  }
  invisible(NULL)
}

#' Whether an external pointer no longer points at anything
#' @noRd
ptr_is_dead <- function(x) {
  !inherits(x, "externalptr") || rs_ptr_is_null(x)
}

as_result_tbl <- function(x) {
  tibble::as_tibble(x)
}

#' A filesystem path in the form Iceberg treats as a location
#'
#' Iceberg locations are slash-separated, and `iceberg-rust` parses one by
#' splitting on `/`: it wants the directory to end in `/metadata` and the file to
#' be `<version>-<uuid>.metadata.json`, and it derives the *next* metadata file
#' name the same way when committing. `normalizePath()` on Windows returns
#' `C:\\warehouse\\db\\events\\metadata\\...`, which contains no `/` at all, so a
#' table registered from one read perfectly well and then failed every commit with
#' "Invalid metadata location". Windows file APIs accept forward slashes, so this
#' only changes the separator.
#'
#' Left alone off Windows, where a backslash is a legal character in a file name
#' and rewriting it would corrupt the path. `windows` is an argument so that both
#' branches are testable from either platform.
#' @noRd
as_iceberg_location <- function(path, windows = .Platform$OS.type == "windows") {
  if (windows) gsub("\\", "/", path, fixed = TRUE) else path
}

#' A local path in the absolute, expanded form a table location has to take
#'
#' `iceberg-rust` records a location verbatim, as the root of every file the
#' table's metadata names. So `"~/tables/events"` created a directory literally
#' called `~` under the working directory, and a relative path stored a
#' location that resolved only from wherever R happened to be running: the next
#' session, started elsewhere, could not read the table back. `normalizePath()`
#' alone does neither for a path that does not exist yet, which is every path a
#' new table is created at, so the working directory is joined on by hand.
#' `windows` is an argument so that both branches are testable anywhere.
#' @noRd
absolute_path <- function(path, windows = .Platform$OS.type == "windows") {
  path <- path.expand(path)
  if (!is_absolute(path, windows)) {
    path <- file.path(getwd(), path)
  }
  normalizePath(path, mustWork = FALSE)
}

#' @noRd
is_absolute <- function(path, windows = .Platform$OS.type == "windows") {
  if (windows) grepl("^([A-Za-z]:)?[/\\\\]", path) else startsWith(path, "/")
}

#' The path of a local file, from however it is written
#'
#' Java puts a scheme before one, `file:/dir/file`, and others `file:///dir/file`. On
#' Windows a drive letter follows the slash, or `file://` at once if somebody has pasted
#' the two together.
#' @noRd
local_path <- function(x, windows = .Platform$OS.type == "windows") {
  if (windows) x <- sub("^file://([A-Za-z]:)", "\\1", x, ignore.case = TRUE)
  path <- sub("^file:(//(localhost)?(?=/))?", "", x, perl = TRUE, ignore.case = TRUE)
  if (windows) sub("^/([A-Za-z]:)", "\\1", path) else path
}

#' Whether text without a mark is UTF-8 in this session
#' @noRd
in_utf8_locale <- function() isTRUE(l10n_info()[["UTF-8"]])

#' Which elements of `x` have letters that the locale does not know
#'
#' Text without a mark is in the encoding of the locale. The C locale, in which cron and many
#' batch systems start R, has only ASCII, and there R makes "<c3><a9>" of the two bytes of an
#' accented letter when it converts them.
#' @noRd
unknown_letters <- function(x) {
  if (in_utf8_locale()) {
    return(integer())
  }
  i <- which(Encoding(x) == "unknown" & !is.na(x))
  i[is.na(iconv(x[i], "", "UTF-8"))]
}

#' Which elements of `x` are not text that Rust can take: it has to be UTF-8
#' @noRd
not_text <- function(x) {
  # As it is, too: before R 4.3, enc2utf8() makes "<e9>" of a byte that is no character.
  bad <- Encoding(x) == "bytes" | !validEnc(x) | !validUTF8(enc2utf8(x))
  i <- unknown_letters(x)
  bad[i] <- !validUTF8(x[i])
  which(bad)
}

#' `x` in UTF-8, for which Rust and nanoarrow take every text
#'
#' Letters that the locale does not know are UTF-8 if they can be.
#' @noRd
in_utf8 <- function(x) {
  i <- unknown_letters(x)
  i <- i[validUTF8(x[i])]
  if (length(i)) Encoding(x[i]) <- "UTF-8"
  enc2utf8(x)
}

#' The same, or an error that names what is not text
#' @noRd
text_for_rust <- function(x) {
  bad <- not_text(x)
  if (length(bad)) {
    abort(
      c(
        paste0(encodeString(x[[bad[[1L]]]], quote = "\""), " is not UTF-8, as text in a table is."),
        i = "Convert it first, for example with iconv(x, \"latin1\", \"UTF-8\")."
      ),
      call = user_call()
    )
  }
  in_utf8(x)
}

#' The name that a symbol stands for
#'
#' A symbol is in the encoding of the locale, and R writes a letter that this one does not have
#' as "<U+00E9>".
#' @noRd
symbol_name <- function(e) {
  name <- as.character(e)
  if (in_utf8_locale()) name else rlang::chr_unserialise_unicode(in_utf8(name))
}

#' Is an environment variable set to something meaning "yes"?
#'
#' `as.logical()` alone is not enough: it maps "true", "TRUE" and "T" but
#' returns NA for "1", "yes" and "on", which are exactly what a person setting
#' a flag in a shell profile or a CI file tends to write. Silently reading "1"
#' as "not set" makes a documented escape hatch look broken.
#' @noRd
env_flag <- function(name) {
  value <- tolower(trimws(Sys.getenv(name, unset = "")))
  value %in% c("true", "t", "yes", "y", "on", "1")
}

#' Is `x` a path on this machine, rather than a remote location or a bare name?
#'
#' A warehouse can be a directory, an `s3://` URL, or -- for a REST catalog --
#' a name the server resolves. Only the first can be compared against a local
#' file path. A Windows drive letter is `C:/`, never `C://`, so requiring the
#' double slash does not misread one as a scheme. A `file:` address is a path here too.
#' @noRd
is_local_dir <- function(x) {
  grepl("^file:", x, ignore.case = TRUE) | !grepl("^[A-Za-z][A-Za-z0-9+.-]*://", x)
}

#' Is `path` inside `root`?
#'
#' Both are expected to have been through `normalizePath()` and
#' `as_iceberg_location()` already, so `..` and symlinks are resolved and the
#' separators are forward slashes.
#'
#' The trailing separator is load-bearing: a plain `startsWith()` says
#' `/warehouse-old/x` is inside `/warehouse`, which is exactly the kind of
#' near-miss a confinement check exists to catch. Windows path comparison is
#' case-insensitive, and `windows` is an argument so both branches are testable
#' from either platform.
#' @noRd
is_inside <- function(path, root, windows = .Platform$OS.type == "windows") {
  if (windows) {
    path <- tolower(path)
    root <- tolower(root)
  }
  root <- sub("/+$", "", root)
  identical(path, root) || startsWith(path, paste0(root, "/"))
}

#' The index in `columns` of the column `name` refers to, or NA for none
#'
#' An exact match always wins, even when matching case-insensitively. Iceberg
#' column names are case-sensitive, so a schema may legitimately hold both `id`
#' and `ID` -- Spark will create one -- and `match(tolower(name),
#' tolower(columns))` then returned whichever came first. Asking for `ID` under
#' `case_sensitive = FALSE` therefore read the column called `id`: the wrong
#' column's data for a name that was an exact match for the right one. As a
#' filter it was worse than wrong, it was empty, since `ID > 250` bound to `id`
#' and matched nothing.
#'
#' With no exact match and more than one case-insensitive candidate the name is
#' genuinely ambiguous. There is no defensible pick, and picking silently is how
#' the above happened, so that is an error naming the candidates.
#' @noRd
column_index <- function(name, columns, case_sensitive = TRUE,
                         call = rlang::caller_env()) {
  exact <- match(name, columns)
  if (!is.na(exact)) {
    return(exact)
  }
  if (case_sensitive) {
    return(NA_integer_)
  }

  candidates <- which(tolower(columns) == tolower(name))
  if (!length(candidates)) {
    return(NA_integer_)
  }
  if (length(candidates) > 1L) {
    abort(
      c(
        paste0(
          encodeString(name, quote = "`"), " matches ", length(candidates),
          " columns when case is ignored: ",
          paste(columns[candidates], collapse = ", "), "."
        ),
        i = "Name one of them exactly, or use `case_sensitive = TRUE`."
      ),
      class = "icebergr_ambiguous_column",
      call = call
    )
  }
  candidates[[1L]]
}

#' Snapshot ids are carried as character to survive R's 53-bit numerics
#' @noRd
as_snapshot_id <- function(x, arg = "snapshot_id", call = rlang::caller_env()) {
  if (is.null(x)) {
    return(NULL)
  }
  if (length(x) != 1L || is.na(x)) {
    abort(paste0("`", arg, "` must be a single snapshot id."), call = call)
  }

  if (is.character(x)) {
    return(x)
  }

  # Checked before the numeric branch: bit64::integer64 is a double underneath,
  # so it satisfies is.numeric(), but it holds a 64-bit integer *exactly*. The
  # "too large to be represented exactly" refusal below is simply untrue of it,
  # and icebergr_snapshots() ids past 2^53 are precisely the ones a user is
  # likely to have converted with bit64::as.integer64().
  if (inherits(x, "integer64")) {
    return(format(x, scientific = FALSE))
  }

  if (is.numeric(x)) {
    # A snapshot id is a random 64-bit integer. Anything past 2^53 has already
    # lost precision by the time it gets here, so refuse rather than read the
    # wrong snapshot.
    if (x != trunc(x)) {
      abort(paste0("`", arg, "` must be a whole number."), call = call)
    }
    if (abs(x) > 2^53) {
      abort(
        c(
          paste0("`", arg, "` is too large to be represented exactly as a number."),
          i = paste0("Pass it as a string instead, as in ", arg, " = \"7434046026776969423\"."),
          i = "icebergr_snapshots() returns ids as character for this reason."
        ),
        call = call
      )
    }
    return(format(x, scientific = FALSE))
  }

  abort(paste0("`", arg, "` must be a string or a number."), call = call)
}
