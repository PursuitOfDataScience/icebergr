# For the tests that go through other engines: test-engines.R reads what Spark and
# PyIceberg wrote, and test-engines-read.R has them read what icebergr wrote. Both
# are skipped unless the environment names what they need; see tests/engines.

# The directory that tests/engines/{pyiceberg,spark}_tables.py filled.
engines <- function() {
  dir <- Sys.getenv("ICEBERGR_TEST_ENGINES")
  testthat::skip_if(!nzchar(dir), "ICEBERGR_TEST_ENGINES names no directory of tables")
  dir
}

# A column as text, the way read_back.py writes the same value.
as_engine_text <- function(x) {
  if (is.data.frame(x)) {
    fields <- lapply(x, as_engine_text)
    # R cannot tell a struct that is missing from one that holds nothing but NA.
    missing <- Reduce(`&`, lapply(fields, is.na))
    fields <- Map(function(name, v) paste0(name, ": ", ifelse(is.na(v), "None", v)), names(x), fields)
    return(ifelse(missing, NA, paste0("{", do.call(paste, c(unname(fields), sep = ", ")), "}")))
  }
  if (inherits(x, "blob")) {
    return(vapply(x, function(v) if (is.null(v)) NA_character_ else paste(v, collapse = ""), ""))
  }
  if (is.list(x)) {
    return(vapply(x, function(v) {
      if (is.null(v)) {
        return(NA_character_)
      }
      if (is.data.frame(v) && identical(names(v), c("key", "value"))) {
        # A map. PyIceberg gives an empty one as an empty list.
        if (!nrow(v)) {
          return("[]")
        }
        pairs <- paste0(as_engine_text(v$key), ": ", as_engine_text(v$value))
        return(paste0("{", paste(pairs, collapse = ", "), "}"))
      }
      v <- as_engine_text(v)
      paste0("[", paste(ifelse(is.na(v), "None", v), collapse = ", "), "]")
    }, ""))
  }
  out <- if (inherits(x, "integer64") || is.integer(x) || is.character(x) || is.factor(x)) {
    as.character(x)
  } else if (is.logical(x)) {
    ifelse(x, "TRUE", "FALSE")
  } else if (inherits(x, "Date")) {
    format(x)
  } else if (inherits(x, "POSIXct") || inherits(x, "hms")) {
    # To the nearest microsecond, where %OS6 cuts what follows it: the double closest
    # to a time with microseconds is as often below that time as above it.
    micros <- round(as.numeric(x) * 1e6)
    secs <- micros %/% 1e6
    shape <- if (inherits(x, "hms")) "%H:%M:%S" else "%Y-%m-%dT%H:%M:%S"
    paste0(format(.POSIXct(secs, tz = "UTC"), shape), sprintf(".%06.0f", micros - secs * 1e6))
  } else {
    # As Python writes numbers.
    long <- !is.na(x) & abs(x) >= 1e16
    text <- vapply(as.numeric(x), function(v) format(v, digits = 15, scientific = FALSE), "")
    text[long] <- sprintf("%.15g", as.numeric(x)[long])
    ifelse(is.finite(x) & x == trunc(x) & !long, paste0(text, ".0"), text)
  }
  out[is.na(x) & !is.nan(suppressWarnings(as.numeric(x)))] <- NA_character_
  out
}

# The rows of a table, and in format version 3 also the number that each of them has and
# that of the commit which wrote it last, for expect_engines_agree().
with_row_numbers <- function(tbl) {
  columns <- icebergr_schema(tbl)$name
  if (summary(tbl)$format_version > 2L) {
    columns <- c(columns, "_row_id", "_last_updated_sequence_number")
  }
  icebergr_collect(icebergr_scan(tbl, select = columns), decimal = "character")
}

# Every engine must see exactly `tables`, a list of data frames named by table, in
# the directory catalog at `warehouse`. `skip` names the engines, table by table,
# that cannot read what a table holds, beside those that do not know a type yet.
# The checksums of citations are worked out again too.
expect_engines_agree <- function(warehouse, tables, skip = list()) {
  python <- Sys.getenv("ICEBERGR_TEST_PYTHON")
  testthat::skip_if(!nzchar(python), "ICEBERGR_TEST_PYTHON names no Python")
  script <- testthat::test_path("..", "engines", "read_back.py")
  testthat::skip_if(!file.exists(script), "tests/engines is not in the built package")

  array <- function(x) paste0("[", paste(x, collapse = ","), "]")
  value <- function(x) ifelse(is.na(x), "null", json_string(x))
  catalog <- icebergr_catalog("directory", warehouse = warehouse)
  new_types <- list(
    variant = c("PyIceberg", "Spark"), geometry = c("PyIceberg", "Spark"),
    geography = c("PyIceberg", "Spark", "DuckDB")
  )
  want <- vapply(names(tables), function(name) {
    data <- tables[[name]]
    tbl <- icebergr_table(catalog, name)
    schema <- icebergr_schema(tbl)
    cannot <- unlist(new_types[sub("[(].*$", "", schema$type)])
    cells <- lapply(data, function(x) value(as_engine_text(x)))
    rows <- if (nrow(data)) do.call(paste, c(unname(cells), sep = ","))
    paste0(
      json_string(name), ":{\"columns\":", array(json_string(names(data))),
      ",\"rows\":", array(sprintf("[%s]", rows)),
      ",\"variants\":", array(json_string(schema$name[schema$type == "variant"])),
      ",\"checksum\":", value(rows_checksum(as_lazy_scan(tbl))$checksum),
      ",\"skip\":", array(json_string(as.character(c(skip[[name]], cannot)))), "}"
    )
  }, "")
  file <- withr::local_tempfile(fileext = ".json")
  writeLines(paste0("{", paste(want, collapse = ",\n"), "}"), file, useBytes = TRUE)

  args <- c("-I", script, warehouse, file, Sys.getenv("ICEBERGR_TEST_SPARK_JAR"))
  said <- suppressWarnings(system2(python, shQuote(args[nzchar(args)]), stdout = TRUE, stderr = FALSE))
  testthat::expect(
    is.null(attr(said, "status")),
    paste(c("Another engine disagrees with R.", said), collapse = "\n")
  )
  invisible(said)
}

# `code` hits a bug that is reported upstream as `issue`, and must still do so: the
# test fails once the bug is gone, so that nothing outlives it here.
expect_open_bug <- function(issue, code, regexp) {
  caught <- tryCatch(
    {
      code
      NULL
    },
    error = identity
  )
  if (is.null(caught)) {
    testthat::fail(paste0("iceberg-rust ", issue, " no longer shows here. Lift what works around it."))
  } else {
    testthat::expect_match(conditionMessage(caught), regexp)
  }
}
