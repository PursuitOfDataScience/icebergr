# The values at the edges of what each type holds, in one place, so that a test of all of
# them is a test of every type.

# As R holds them. A vector each, of a type that Iceberg gets from R without being told.
edge_values <- function() {
  days <- function(x) structure(as.numeric(x), class = "Date")
  utc <- function(x) .POSIXct(x, tz = "UTC")
  out <- list(
    boolean = c(TRUE, FALSE, NA),
    int = c(0L, 1L, -1L, .Machine$integer.max, -.Machine$integer.max, NA),
    double = c(
      0, -0, 0.1 + 0.2, -1.5, 2^53 + 2, .Machine$double.xmax, -.Machine$double.xmax, 2^-1074,
      Inf, -Inf, NaN, NA
    ),
    # Escaped, because the tests are read in whatever locale the machine has.
    string = c(
      "", " ", "a", "B", "NA", "NULL", "a\tb\r\nc\"d'e\\f`g{}", "\u00e9", "e\u0301",
      "\u65e5\u672c\u8a9e", "\U0001f600", strrep("x", 70000), NA
    ),
    # Years 1, 9999, 12345 and 45 BC, and the days around 1970.
    date = days(c(0, 1, -1, -719162, 2932896, 3789428, -735702, NA)),
    # The last three as well, to the second: a double has no microseconds left there.
    timestamptz = utc(c(
      0, 1e-6, -1e-6, 0.999999, -0.999999, 1790000000.123456, -62135596800, 253402300799,
      327403987200, NA
    ))
  )
  if (requireNamespace("bit64", quietly = TRUE)) {
    out$long <- bit64::as.integer64(c(
      "0", "1", "-1", "9007199254740993", "9223372036854775807", "-9223372036854775807", NA
    ))
  }
  if (requireNamespace("hms", quietly = TRUE)) {
    out$time <- hms::hms(c(0, 1e-6, 0.123456, 43200, 86399, 86399.999999, NA))
  }
  if (requireNamespace("blob", quietly = TRUE)) {
    out$binary <- blob::blob(raw(0), as.raw(0), as.raw(0:255), as.raw(255), NULL)
  }
  out
}

# Whether two vectors hold the same, down to the sign of a zero and to which kind of
# missing a missing number is.
expect_same <- function(got, want, info = NULL) {
  plain <- function(x) {
    if (is.data.frame(x)) {
      return(lapply(as.list(x), plain))
    }
    if (is.list(x)) {
      return(lapply(unclass(x), plain))
    }
    list(class(x), attr(x, "tzone"), as.vector(unclass(x)))
  }
  attributes_dropped <- function(x) {
    attributes(x) <- attributes(x)["names"]
    x
  }
  testthat::expect_true(
    identical(attributes_dropped(plain(got)), attributes_dropped(plain(want)), num.eq = FALSE),
    info = info
  )
}

# One value of each type, as the default of a column with the name of the type.
default_values <- list(
  int = 7L, long = 8, float = 1.5, double = -0.25, `decimal(9, 2)` = 12.5, boolean = TRUE, string = "new \"one\"",
  date = as.Date("2026-01-02"), time = structure(3600.5, units = "secs", class = c("hms", "difftime")),
  timestamp = as.POSIXct("2026-01-02 03:04:05.25", tz = "UTC"), timestamptz = as.POSIXct("1969-12-31 23:59:59", tz = "UTC"),
  timestamp_ns = as.POSIXct("2026-01-02 03:04:05.25", tz = "UTC"), timestamptz_ns = as.POSIXct("2026-01-02", tz = "UTC"),
  uuid = "00112233-4455-6677-8899-aabbccddeeff", binary = as.raw(c(0, 255)), `fixed[4]` = as.raw(1:4)
)

# Text for R to compare as Iceberg does, which is by its bytes: R goes by the locale. Their
# hexadecimal digits come in the same order. Anything else as it is.
in_byte_order <- function(x) {
  if (!is.character(x)) {
    return(x)
  }
  digits <- vapply(unique(x), function(x) paste(charToRaw(enc2utf8(x)), collapse = ""), "", USE.NAMES = FALSE)
  digits[is.na(unique(x))] <- NA
  digits[match(x, unique(x))]
}
