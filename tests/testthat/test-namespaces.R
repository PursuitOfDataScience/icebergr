# Namespace and table management on the in-process memory catalog.

test_that("namespaces carry properties, which can be changed", {
  catalog <- local_catalog()
  icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics", tier = "gold"))
  props <- icebergr_namespace_properties(catalog, "db")
  expect_equal(props$name, c("owner", "tier"))
  icebergr_update_namespace(catalog, "db", set = c(tier = "silver", team = "data"), unset = "owner")
  props <- icebergr_namespace_properties(catalog, "db")
  expect_equal(props$value[match(c("team", "tier"), props$name)], c("data", "silver"))
  expect_false("owner" %in% props$name)
  expect_error(icebergr_update_namespace(catalog, "db", set = c(a = "1"), unset = "a"), "both name")
  expect_error(icebergr_create_namespace(catalog, "db2", properties = c("x")), "fully named")
})

test_that("an empty namespace is dropped, a full one is not", {
  catalog <- local_catalog()
  icebergr_create_namespace(catalog, "db")
  icebergr_create_namespace(catalog, "scratch")
  icebergr_create_table(catalog, "db.t", data.frame(id = 1L))
  expect_error(icebergr_drop_namespace(catalog, "db"), "Tables: t")
  icebergr_drop_namespace(catalog, "scratch")
  expect_equal(icebergr_list_namespaces(catalog), "db")
})

test_that("a memory catalog drops a table by forgetting it", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  icebergr_drop_table(catalog, "db.events")
  expect_false(icebergr_table_exists(catalog, "db.events"))
  # Its files are still there to register again.
  expect_true(file.exists(tbl$metadata_location))
})

test_that("purge deletes a table's files", {
  catalog <- local_namespace()
  tbl <- seed_table(catalog, "db.events", data.frame(id = 1:3L))
  files <- icebergr_files(tbl)$file_path
  icebergr_drop_table(catalog, "db.events", purge = TRUE)
  expect_false(any(file.exists(files)))
})

test_that("tables are renamed within and across namespaces", {
  catalog <- local_namespace()
  icebergr_create_namespace(catalog, "archive")
  seed_table(catalog, "db.draft", data.frame(id = 1:3L))
  icebergr_rename_table(catalog, "db.draft", "db.final")
  expect_equal(icebergr_list_tables(catalog, "db"), "final")
  icebergr_rename_table(catalog, "db.final", "archive.final")
  expect_equal(icebergr_list_tables(catalog, "archive"), "final")
  expect_equal(nrow(icebergr_collect(icebergr_table(catalog, "archive.final"))), 3L)
})
