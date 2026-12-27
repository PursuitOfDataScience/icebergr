# The feature matrix is part of the package's contract: it is how a user finds
# out what is unsupported without discovering it at runtime.

test_that("spec support reports versions, catalogs and features", {
  support <- icebergr_spec_support()

  expect_s3_class(support, "icebergr_spec_support")
  expect_equal(support$spec_versions, c(1L, 2L))
  # Both are read out of Cargo.lock by build.rs, so each is a real version and
  # never the "unknown" it falls back to. A build from git names the release it
  # comes after and the revision, since iceberg-rust's own number is out of date
  # there: main still calls itself 0.10.1.
  expect_match(support$iceberg_rust_version, "^0[.]1[1-9][.][0-9]+([+][0-9a-f]{7})?$")
  expect_match(support$arrow_version, "^[0-9]+[.][0-9]+[.][0-9]+$")
  expect_true(all(c("rest", "memory", "directory") %in% support$catalogs))
  expect_true("local" %in% support$storage)
  expect_s3_class(support$features, "tbl_df")
  expect_setequal(names(support$features), c("feature", "supported", "reason"))
})

test_that("every unsupported or unavailable feature gives a reason", {
  features <- icebergr_spec_support()$features

  # An unsupported feature with no explanation is not much use to anyone.
  needs_reason <- features[!isTRUE_vec(features$supported), ]
  expect_true(all(nzchar(needs_reason$reason)))
  expect_false(any(is.na(needs_reason$reason)))
})

test_that("the things this version deliberately omits are marked unsupported", {
  features <- icebergr_spec_support()$features
  unsupported <- features$feature[isFALSE_vec(features$supported)]

  expect_true("MERGE / upsert" %in% unsupported)
  expect_true("Row-level deletes (write)" %in% unsupported)
  expect_true("Compaction / maintenance" %in% unsupported)
  expect_true("Orphan file removal" %in% unsupported)
  # Not our omission, but upstream's, and worth stating plainly.
  expect_true("Hadoop/filesystem catalog" %in% unsupported)
  expect_true("Row limit pushdown" %in% unsupported)
})

test_that("an upstream gap is not reported as our scope choice", {
  features <- icebergr_spec_support()$features
  reason_for <- function(name) features$reason[features$feature == name]

  # These are the matrix's whole purpose: a user deciding whether to wait for the
  # next icebergr or to reach for another engine needs to know which gap is
  # whose. Overwrite was filed under "Out of scope for icebergr 0.1.0", but
  # iceberg-rust 0.10 has no overwrite or rewrite transaction action at all --
  # fast_append is the only way it can add files -- so waiting on us would not
  # have helped.
  expect_match(reason_for("Overwrite writes"), "iceberg-rust")
  expect_match(reason_for("Compaction / maintenance"), "rewrite action")

  # And the converse: orphan file removal is possible with what upstream has,
  # so that one really is our scope.
  #
  # Matched on "this version of icebergr" rather than on a version number: a
  # reason must name *us* as the owner of the gap without naming a version that
  # cannot update itself.
  expect_match(reason_for("Orphan file removal"), "this version of icebergr")
  expect_false(any(grepl("icebergr [0-9]+\\.[0-9]+", features$reason)))

  # "Not implemented in iceberg-rust" was too blunt for the delete writes: the
  # equality delete *writer* exists, and only the commit path is missing.
  # Someone who found the writer would otherwise conclude we simply had not
  # exposed it.
  expect_match(reason_for("Row-level deletes (write)"), "transaction API")
})

test_that("the core reads and writes are marked supported", {
  features <- icebergr_spec_support()$features
  supported <- features$feature[isTRUE_vec(features$supported)]

  expect_true("Read table (Arrow)" %in% supported)
  expect_true("Predicate pushdown" %in% supported)
  expect_true("Projection pushdown" %in% supported)
  expect_true("Snapshot time travel" %in% supported)
  expect_true("Append writes" %in% supported)
  expect_true("Append to a partitioned table" %in% supported)
  expect_true("Directory catalog" %in% supported)
  expect_true("Snapshot expiry" %in% supported)
  expect_true("Rename, retype or reorder columns" %in% supported)
  expect_true("Partition evolution" %in% supported)
  expect_true("Manage branches and tags" %in% supported)
  expect_true("Rollback" %in% supported)
})

test_that("build-dependent features resolve to TRUE or FALSE, never NA", {
  support <- icebergr_spec_support()
  features <- support$features

  rows <- c(
    glue = "AWS Glue catalog", s3 = "Object storage (S3)",
    gcs = "Google Cloud Storage", azure = "Azure Data Lake Storage"
  )
  for (feature in names(rows)) {
    got <- features$supported[features$feature == rows[[feature]]]
    # These start as NA in the table and must be resolved against the real build.
    expect_false(is.na(got))
    expect_equal(got, feature %in% support$cargo_features)
  }
})

test_that("spec support prints without error", {
  expect_output(print(icebergr_spec_support()), "icebergr_spec_support")
})

test_that("the feature reasons wrap to the terminal, with a floor for narrow ones", {
  # Several reasons run past 140 characters, so they are wrapped rather than left
  # to the terminal to break mid-word. cat_feature() also refuses to wrap below
  # 40 columns, since one word per line is not readable either -- a floor that
  # nothing exercised.
  withr::local_options(width = 200)
  wide <- capture.output(print(icebergr_spec_support()))
  expect_lte(max(nchar(wide)), 200L)
  expect_gt(max(nchar(wide)), 100L)

  withr::local_options(width = 40)
  narrow <- capture.output(print(icebergr_spec_support()))
  expect_lte(max(nchar(narrow)), 40L)

  # Below the floor the output stays as it was at 40 rather than degrading.
  withr::local_options(width = 10)
  pinched <- capture.output(print(icebergr_spec_support()))
  expect_equal(pinched, narrow)
})
