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

test_that("a name with a dot in it is given level by level", {
  for (catalog in list(local_catalog(), local_directory_catalog())) {
    # "db.daily.v2" is the table "v2" in "db.daily".
    tbl <- icebergr_write(catalog, c("db", "daily.v2"), data.frame(id = 1:3))
    expect_equal(tbl$ident, c("db", "daily.v2"))
    expect_equal(icebergr_list_namespaces(catalog), "db")
    expect_equal(icebergr_list_tables(catalog, "db"), "daily.v2")
    expect_true(icebergr_table_exists(catalog, c("db", "daily.v2")))
    expect_false(icebergr_table_exists(catalog, "db.daily.v2"))
    tbl <- icebergr_append(icebergr_table(catalog, c("db", "daily.v2")), data.frame(id = 4L))
    expect_equal(sort(icebergr_collect(icebergr_reload(tbl))$id), 1:4)
    expect_output(print(tbl), "db.daily.v2", fixed = TRUE)
    expect_equal(nrow(icebergr_check(catalog, c("db", "daily.v2"))), 0L)
    expect_error(
      icebergr_write(catalog, c("db", "daily.v2"), data.frame(id = 1L), mode = "create"),
      "Table db.daily.v2 already exists",
      fixed = TRUE, class = "icebergr_already_exists"
    )

    # The two do not get into each other's way.
    icebergr_create_namespace(catalog, "db.daily")
    icebergr_create_table(catalog, "db.daily.v2", data.frame(x = 1))
    expect_equal(icebergr_schema(icebergr_table(catalog, "db.daily.v2"))$name, "x")
    expect_equal(icebergr_schema(icebergr_table(catalog, c("db", "daily.v2")))$name, "id")
    icebergr_drop_table(catalog, c("db", "daily.v2"), purge = TRUE)
    expect_equal(icebergr_list_tables(catalog, "db"), character())
    expect_equal(icebergr_list_tables(catalog, "db.daily"), "v2")
  }

  catalog <- local_namespace()
  icebergr_create_table(catalog, "db.t", data.frame(id = 1L))
  icebergr_rename_table(catalog, "db.t", c("db", "t.old"))
  expect_equal(icebergr_list_tables(catalog, "db"), "t.old")
  expect_error(icebergr_rename_table(catalog, 1, "db.t"), "`from` must name a table", fixed = TRUE)
  expect_error(icebergr_rename_table(catalog, c("db", "t.old"), "t"), "namespace.table", fixed = TRUE)
})

test_that("a namespace with a dot in its name is one level", {
  for (catalog in list(local_catalog(), local_directory_catalog())) {
    icebergr_create_namespace(catalog, I("a.b"))
    expect_equal(icebergr_list_namespaces(catalog), "a.b")
    expect_equal(icebergr_list_namespaces(catalog, I("a.b")), character())
    tbl <- icebergr_write(catalog, c("a.b", "t"), data.frame(id = 1:3))
    expect_equal(icebergr_list_tables(catalog, I("a.b")), "t")
    # In a vector each element is a level already.
    icebergr_create_namespace(catalog, c("a.b", "c.d"))
    expect_equal(icebergr_list_namespaces(catalog, I("a.b")), "a.b.c.d")
    icebergr_drop_namespace(catalog, c("a.b", "c.d"))
    expect_error(icebergr_drop_namespace(catalog, I("a.b")), "Namespace a.b is not empty", fixed = TRUE)
    # A table brings the namespace it needs.
    icebergr_write(catalog, c("x.y", "z.w", "t"), data.frame(id = 1L))
    expect_setequal(icebergr_list_namespaces(catalog), c("a.b", "x.y"))
    expect_equal(icebergr_list_namespaces(catalog, I("x.y")), "x.y.z.w")
  }
  expect_error(icebergr_create_namespace(catalog, c("a", "..")), "has the level \"..\"", fixed = TRUE)
  expect_error(icebergr_create_namespace(catalog, c("a", "")), "namespace levels", fixed = TRUE)
})

test_that("what is not there is looked for once more with the dots in its name", {
  catalog <- local_namespace()
  one_by_one <- "give the levels one by one, as in c(\"db\", \"daily.v2\")"
  said <- function(code) conditionMessage(expect_error(code, class = "icebergr_not_found"))
  expect_match(said(icebergr_table(catalog, "db.daily.v2")), one_by_one, fixed = TRUE)
  expect_match(said(icebergr_drop_table(catalog, "db.daily.v2")), one_by_one, fixed = TRUE)
  expect_match(said(icebergr_rename_table(catalog, "db.daily.v2", "db.t")), one_by_one, fixed = TRUE)
  expect_match(said(icebergr_check(catalog, "db.daily.v2")), one_by_one, fixed = TRUE)
  expect_match(said(icebergr_create_table(catalog, "db.daily.v2", data.frame(id = 1L))), one_by_one, fixed = TRUE)
  expect_match(
    said(icebergr_write(catalog, "db.daily.v2", data.frame(id = 1L), mode = "append")), one_by_one,
    fixed = TRUE
  )
  expect_match(said(icebergr_list_tables(catalog, "a.b")), "put it in I(), as in I(\"a.b\")", fixed = TRUE)
  expect_match(said(icebergr_namespace_properties(catalog, "a.b")), "put it in I()", fixed = TRUE)
  # Where no dot was taken for a separator there is nothing to say about it.
  for (name in list("db.t", c("db", "daily.v2"), c("db", "daily", "v2"))) {
    expect_no_match(said(icebergr_table(catalog, name)), "dot", fixed = TRUE)
  }
  expect_no_match(said(icebergr_list_tables(catalog, I("a.b"))), "dot", fixed = TRUE)
  expect_no_match(said(icebergr_list_tables(catalog, "a")), "dot", fixed = TRUE)
  # The error is still of the call that the user made.
  err <- expect_error(icebergr_table(catalog, "db.daily.v2"))
  expect_equal(as.character(conditionCall(err)[[1]]), "icebergr_table")
})
