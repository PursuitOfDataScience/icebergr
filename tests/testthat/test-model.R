# Random changes to a table, made to a data frame as well; see helper-model.R.
#
# A failure names the seed, and the changes since. `play_with_a_table(local_directory_catalog(),
# "db.t", seed, steps)` does the same again. ICEBERGR_TEST_MODEL_SEEDS is how many to try, from
# ICEBERGR_TEST_MODEL_FIRST on, and ICEBERGR_TEST_MODEL_STEPS how many changes to make to each.

seeds <- as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_SEEDS", "2"))
first <- as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_FIRST", "1"))
steps <- as.integer(Sys.getenv("ICEBERGR_TEST_MODEL_STEPS", "20"))
for (seed in first - 1L + seq_len(seeds)) {
  test_that(paste("a table and a data frame that the same is done to stay the same, from seed", seed), {
    skip_on_cran()
    skip_if_not_installed("bit64")
    catalog <- if (seed %% 5 == 0) local_catalog() else local_directory_catalog()
    play_with_a_table(catalog, "db.t", seed, steps = steps)
  })
}
