# A model of a table: a data frame that everything is done to which is done to the table, in
# plain R. test-model.R makes changes at random and compares the two after each of them.
#
# The columns of the model are named by their field ids, so that it does not matter what they
# are called by now, or which of them there are. The fields of a struct have a key each for the
# same reason. Beside the columns it has what a table of format
# version 3 says of each row: a number that it keeps, and the commit that changed it last.

# A few values of each type, so that filters and keys often meet one that is there.
model_values <- function(type) {
  switch(sub("[(<].*$", "", type),
    int = ,
    long = c(-3:12, NA),
    float = ,
    double = c(-1.5, -0, 0, 0.5, 2, 1e10, Inf, -Inf, NaN, NA),
    decimal = c(0, 1.25, -3.5, 1000, 12345.67, NA),
    boolean = c(TRUE, FALSE, NA),
    string = c("", "a", "ab", "abc", "b", "\u00e9t\u00e9", "z z/=%", NA),
    date = as.Date("2025-12-30") + c(0:3, 33, -21000, NA),
    timestamptz = as.POSIXct("2025-12-31 23:59:59", tz = "UTC") + c(0, 0.25, 1, 3600, 4e6, -3e9, NA),
    list = list(1:2, integer(), NULL, NA_integer_, 5L),
    struct = struct_values(fields_of(type))
  )
}

# The types of a struct's fields by their names.
fields_of <- function(type) {
  fields <- strsplit(sub("^struct<(.*)>$", "\\1", type), ", ", fixed = TRUE)[[1]]
  stats::setNames(sub("^.*: ", "", fields), sub(": .*$", "", fields))
}

struct_type <- function(types) sprintf("struct<%s>", paste0(names(types), ": ", types, collapse = ", "))

# Three rows, in which each field has two values, and one in which it has none.
struct_values <- function(types) {
  as_frame(Map(function(type, i) {
    values <- switch(type,
      int = ,
      long = 1:3,
      float = ,
      double = c(0.5, -1.5, 2),
      boolean = c(TRUE, FALSE, TRUE),
      string = c("p", "q", "r"),
      date = as.Date("2026-01-01") + 0:2
    )
    values[i %% 3 + 1] <- NA
    values
  }, types, seq_along(types)), 3)
}

model_types <- c(
  i = "int", n = "long", x = "double", f = "float", m = "decimal(9, 2)", g = "string", b = "boolean",
  d = "date", t = "timestamptz", l = "list<int>", s = "struct<a: int, b: string>"
)

# Rows of a column, a vector or a data frame, by number. NA is a row without a value.
rows_of <- function(x, i) if (is.data.frame(x)) x[i, , drop = FALSE] else x[i]

as_frame <- function(columns, n) structure(columns, class = "data.frame", row.names = .set_row_names(n))

random_rows <- function(types, n) {
  as_frame(lapply(types, function(type) {
    values <- model_values(type)
    rows_of(values, sample.int(NROW(values), n, replace = TRUE))
  }), n)
}

stack_rows <- function(a, b) {
  both <- function(x, y) if (is.data.frame(x)) stack_rows(x, y) else c(x, y)
  as_frame(Map(both, a, b), nrow(a) + nrow(b))
}

# The columns `ids` of some rows. One that they do not have is NA, or has its default.
columns_of <- function(rows, ids, types, defaults = list()) {
  columns <- lapply(stats::setNames(nm = ids), function(id) {
    if (id %in% names(rows)) {
      rows[[id]]
    } else if (is.null(defaults[[id]])) {
      rows_of(model_values(types[[id]]), rep(NA_integer_, nrow(rows)))
    } else {
      rep(defaults[[id]], nrow(rows))
    }
  })
  as_frame(c(columns, rows[intersect(names(rows), c("row", "commit"))]), nrow(rows))
}

# Each row as one text.
row_text <- function(data) {
  cells <- lapply(unname(as.list(data)), function(x) {
    # The names of its fields are those of the table's schema, which is compared by itself.
    if (is.data.frame(x)) names(x) <- seq_along(x)
    text <- as_engine_text(x)
    ifelse(is.na(text), "NA", text)
  })
  if (nrow(data)) do.call(paste, c(cells, sep = " | ")) else character()
}

# The same in an order of its own.
row_texts <- function(data) sort(row_text(data), method = "radix")

# The same with the two zeros told apart, as a table does where it is about a change.
exact_text <- function(data) {
  zeros <- lapply(data, function(x) if (is.double(x)) x %in% 0 & 1 / as.numeric(x) < 0 else rep(FALSE, NROW(x)))
  paste(row_text(data), do.call(paste, zeros))
}

# A column for a condition, or a field of one: how it is written, its type, and its values.
random_column <- function(types) {
  types <- types[!grepl("list", types, fixed = TRUE)]
  name <- names(types)[[sample.int(length(types), 1)]]
  type <- types[[name]]
  if (!grepl("struct", type, fixed = TRUE)) {
    return(list(column = rlang::sym(name), type = type, values = model_values(type)))
  }
  fields <- fields_of(type)
  field <- names(fields)[[sample.int(length(fields), 1)]]
  list(
    column = rlang::call2("$", rlang::sym(name), rlang::sym(field)),
    type = fields[[field]], values = model_values(type)[[field]]
  )
}

# A condition on columns, given as their types by name, that Iceberg can evaluate.
random_condition <- function(types, depth = 2) {
  p <- stats::runif(1)
  if (depth > 0 && p < 0.4) {
    a <- random_condition(types, depth - 1)
    b <- random_condition(types, depth - 1)
    return(if (p < 0.12) {
      rlang::expr(!(!!a))
    } else if (p < 0.22) {
      rlang::expr(!!a & !!b)
    } else if (p < 0.32) {
      rlang::expr(!!a | !!b)
    } else if (p < 0.36) {
      rlang::expr(xor(!!a, !!b))
    } else {
      rlang::expr((!!a) %in% TRUE)
    })
  }
  one <- random_column(types)
  column <- one$column
  type <- one$type
  values <- one$values[!is.na(one$values)]
  pick <- function(n = 1) values[sample.int(length(values), min(n, length(values)))]
  chance <- function(p) stats::runif(1) < p
  if (chance(0.1)) {
    return(rlang::expr(is.na(!!column)))
  }
  if (type == "boolean") {
    return(if (pick()) column else rlang::expr(!(!!column)))
  }
  if (type %in% c("float", "double") && chance(0.2)) {
    return(rlang::call2(sample(c("is.nan", "is.finite", "is.infinite"), 1), column))
  }
  if (type == "string" && chance(0.4)) {
    start <- sample(c("a", "ab", "\u00e9", "z z"), 1)
    return(if (chance(0.5)) {
      rlang::expr(startsWith(!!column, !!start))
    } else {
      rlang::expr(grepl(!!paste0("^", start), !!column))
    })
  }
  if (chance(0.25)) {
    # With NA in the set, and NaN, now and then.
    set <- if (chance(0.3)) sample(one$values, min(4, length(one$values))) else pick(sample(1:3, 1))
    return(if (chance(0.7)) rlang::expr((!!column) %in% !!set) else rlang::expr((!!column) %notin% !!set))
  }
  # Text is compared as bytes in the table, and by the rules of a language in R.
  if (type != "string" && chance(0.15)) {
    ends <- rep(sort(pick(2)), length.out = 2)
    return(rlang::expr(between(!!column, !!ends[1], !!ends[2])))
  }
  how <- if (type == "string") c("==", "!=") else c("==", "!=", "<", "<=", ">", ">=")
  rlang::call2(sample(how, 1), column, pick())
}

# A condition that only R can evaluate.
condition_for_r <- function(types) {
  one <- random_column(types)
  # A `long` is an integer64, which bit64 compares with a double in its own way.
  numbers <- types[types %in% c("int", "float", "double", "decimal(9, 2)")]
  other <- if (length(numbers) && one$type != "long") random_column(numbers)
  switch(sub("[(].*$", "", one$type),
    string = rlang::expr(nchar(!!one$column) > 1L),
    boolean = rlang::expr(is.na(!!one$column) | !!one$column),
    date = rlang::expr(format(!!one$column, "%d") > "15"),
    timestamptz = rlang::expr(format(!!one$column, "%S") == "59"),
    if (is.null(other)) rlang::expr(abs(!!one$column) > 1L) else rlang::expr(!!one$column >= !!other$column)
  )
}

# What a row's partition is told apart by, for those transforms that R can do as well.
partition_text <- function(field, x) {
  width <- as.numeric(gsub("[^0-9]", "", field$transform))
  value <- switch(sub("\\[.*$", "", field$transform),
    identity = x,
    truncate = if (is.character(x)) substr(x, 1, width) else floor(x / width),
    year = format(x, "%Y", tz = "UTC"),
    month = format(x, "%Y-%m", tz = "UTC"),
    day = format(x, "%Y-%m-%d", tz = "UTC"),
    void = rep(NA, length(x))
  )
  if (!is.null(value)) ifelse(is.na(value) & !is.nan(value), "NA", as_engine_text(value))
}

# Change a table and its model `steps` times, and compare them each time. What was done is said
# if they differ. Returns the table and its rows, for another engine to read, and the type of
# each column that it ever had, by field id.
play_with_a_table <- function(catalog, name, seed, steps) {
  withr::local_seed(seed)
  did <- paste("seed", seed)
  chance <- function(p) stats::runif(1) < p
  one_of <- function(x) x[[sample.int(length(x), 1)]]

  columns <- model_types[c("i", sample(setdiff(names(model_types), "i"), sample(2:6, 1)))]
  version <- sample(1:3, 1)
  fields <- function(columns) {
    time <- sprintf("%s(%s)", sample(c("year", "month", "day"), 1), names(columns)[columns %in% c("date", "timestamptz")][1])
    text <- sprintf(c("truncate(2, %s)", "%s"), names(columns)[columns == "string"][1])
    other <- names(columns)[columns %in% c("boolean", "decimal(9, 2)", "double", "long", "date")]
    all <- c("i", "bucket(3, i)", "truncate(5, i)", time, text, other)
    all[!grepl("NA", all) & !grepl("(", all, fixed = TRUE) | grepl("(", all, fixed = TRUE) & !grepl("NA)", all, fixed = TRUE)]
  }
  # How the files and the lists of them are written makes no difference to the rows.
  maybe <- function(property, ...) if (chance(0.3)) stats::setNames(sample(c(...), 1), property)
  properties <- c(
    # So that a compaction makes a file for each row, several files, or one.
    "write.target-file-size-bytes" = sample(c("500", "3000", "6000", "500000"), 1),
    maybe("commit.manifest.min-count-to-merge", "2", "3", "5"),
    maybe("commit.manifest.target-size-bytes", "1", "9000", "20000"),
    maybe("write.metadata.metrics.default", "none", "counts", "truncate(2)", "full"),
    maybe("write.parquet.row-group-size-bytes", "1", "300"),
    maybe("write.parquet.page-row-limit", "1", "3")
  )
  tryCatch(icebergr_create_namespace(catalog, sub("[.].*$", "", name)), icebergr_already_exists = identity)
  # Made for rows with every value, since a list with nothing in it has no type.
  tbl <- icebergr_create_table(catalog, name, random_rows(columns, 100),
    types = columns[c("i", intersect(names(columns), c("n", "f", "m")))], format_version = version,
    partition_by = if (chance(0.6)) sample(fields(columns), sample(1:2, 1)),
    sort_by = if (chance(0.3)) "i", properties = properties
  )
  now <- function() {
    schema <- icebergr_schema(tbl)
    list(ids = as.character(schema$field_id), names = schema$name)
  }
  at <- now()
  types <- stats::setNames(unname(columns), at$ids)
  # What columns have in rows from before them, and in data that does not have them.
  initial <- written <- list()
  # A row that the table has not numbered has NA there. For the commit, Inf is the next one.
  unnumbered <- function(rows, commit) {
    n <- nrow(rows)
    as_frame(c(rows, list(row = rep(NA_real_, n), commit = rep(commit, n))), n)
  }
  # The keys of a struct's fields by the names that they have now, and their types by those keys.
  struct <- names(types)[grepl("struct", types)]
  inside <- c(a = "first", b = "second")
  inside_types <- c(first = "int", second = "string")
  with_fields <- function(rows, names) {
    for (id in intersect(struct, base::names(rows))) base::names(rows[[id]]) <- names
    rows
  }
  # The columns `ids` of some rows, as the table has them now, by name.
  named <- function(rows, ids = now()$ids) {
    schema <- now()
    stats::setNames(with_fields(rows[ids], names(inside)), schema$names[match(ids, schema$ids)])
  }
  # Rows from before with the columns that there are now.
  as_now <- function(rows) {
    rows <- columns_of(rows, now()$ids, types, initial)
    for (id in intersect(struct, names(rows))) {
      n <- nrow(rows)
      if (!all(names(rows[[id]]) %in% names(inside_types))) names(rows[[id]]) <- inside
      rows[[id]] <- columns_of(as_frame(as.list(rows[[id]]), n), unname(inside), inside_types)
    }
    rows
  }
  heads <- list(main = unnumbered(as_now(as_frame(list(), 0)), NA_real_))
  states <- list()
  side <- NULL

  type_of <- function() stats::setNames(types[now()$ids], now()$names)
  random_data <- function(n = sample(0:12, 1)) {
    unnumbered(with_fields(stats::setNames(random_rows(type_of(), n), now()$ids), unname(inside)), Inf)
  }
  # One of the fields comes, goes, or gets another name or a wider type.
  change_fields <- function(column) {
    path <- function(field) paste0(column, ".", field)
    field <- one_of(names(inside))
    how <- sample(c("add", "add", if (length(inside) > 1) "drop", "rename", "widen"), 1)
    free <- setdiff(c("a", "b", "c", "d"), names(inside))
    if (how == "add" && length(free)) {
      # Now and then with the name of one that is gone, and another type.
      new <- one_of(free)
      type <- one_of(c("int", "float", "string", "boolean", "date"))
      did <<- paste0(did, " (add ", path(new), ", ", type, ")")
      tbl <<- icebergr_update_schema(tbl,
        add = random_rows(stats::setNames(type, new), 1), types = stats::setNames(type, new), parent = column
      )
      key <- paste0("key", length(inside_types))
      inside_types[[key]] <<- type
      inside[[new]] <<- key
    } else if (how == "drop") {
      did <<- paste0(did, " (drop ", path(field), ")")
      tbl <<- icebergr_update_schema(tbl, drop = path(field))
      inside <<- inside[names(inside) != field]
    } else if (how == "rename" && length(free)) {
      new <- one_of(free)
      did <<- paste0(did, " (", path(field), " is ", new, " now)")
      tbl <<- icebergr_update_schema(tbl, rename = stats::setNames(path(field), path(new)))
      names(inside)[names(inside) == field] <<- new
    } else if (how == "widen" && inside_types[[inside[[field]]]] %in% c("int", "float")) {
      to <- c(int = "long", float = "double")[[inside_types[[inside[[field]]]]]]
      did <<- paste0(did, " (", path(field), " as ", to, ")")
      tbl <<- icebergr_update_schema(tbl, types = stats::setNames(to, path(field)))
      inside_types[[inside[[field]]]] <<- to
    }
    types[[struct]] <<- struct_type(stats::setNames(inside_types[inside], names(inside)))
    testthat::expect_equal(with(icebergr_schema(tbl), type[field_id == struct]), types[[struct]], info = did)
  }
  plain <- function(ids) ids[!grepl("<", types[ids])]
  random_default <- function(id) {
    values <- model_values(types[[id]])
    values <- values[!is.na(values) & (!is.numeric(values) | is.finite(values))]
    values[sample.int(length(values), 1)]
  }
  # Data that says nothing about some columns, which their defaults are for, and what the table
  # is to make of it.
  with_defaults <- function(data) {
    silent <- intersect(now()$ids, names(written))
    silent <- silent[stats::runif(length(silent)) < 0.5]
    if (length(silent) == length(now()$ids)) silent <- silent[-1L]
    if (length(silent)) did <<- paste0(did, " (without column ", paste(silent, collapse = ", "), ")")
    for (id in silent) data[[id]] <- rep(written[[id]], nrow(data))
    said <- setdiff(now()$ids, silent)
    list(rows = data, given = named(data, said))
  }
  # What dplyr has, and R from version 4.6 on.
  between <- function(x, left, right) x >= left & x <= right
  `%notin%` <- function(x, table) !(x %in% table)
  matches <- function(rows, where) which(rlang::eval_tidy(where, named(rows)))
  # A branch to change, as an argument has it, and as the model does.
  where_to <- function() if (!is.null(side) && chance(0.5)) side
  of <- function(branch) if (is.null(branch)) "main" else branch
  # What the change says that it did, and the table after it.
  counts <- NULL
  quietly <- function(code) {
    counts <<- NULL
    withCallingHandlers(code,
      icebergr_rows_changed = function(m) {
        counts <<- m
        rlang::cnd_muffle(m)
      },
      icebergr_no_rows = function(w) rlang::cnd_muffle(w)
    )
  }
  says <- function(...) {
    want <- list(...)
    if (is.null(counts)) counts <<- stats::setNames(rep(list(0), length(want)), names(want))
    testthat::expect_equal(unclass(counts)[names(want)], want, info = did)
  }

  do <- list(
    append = function() {
      branch <- where_to()
      data <- with_defaults(random_data())
      tbl <<- quietly(icebergr_append(tbl, data$given, branch = branch))
      heads[[of(branch)]] <<- stack_rows(heads[[of(branch)]], data$rows)
    },
    delete = function() {
      branch <- where_to()
      where <- if (chance(0.05)) TRUE else random_condition(type_of())
      did <<- paste0(did, " (", rlang::expr_text(where), ")")
      rows <- heads[[of(branch)]]
      gone <- if (isTRUE(where)) seq_len(nrow(rows)) else matches(rows, where)
      tbl <<- quietly(icebergr_delete(tbl, !!where, branch = branch))
      says(deleted = as.numeric(length(gone)))
      heads[[of(branch)]] <<- rows[setdiff(seq_len(nrow(rows)), gone), , drop = FALSE]
    },
    overwrite = function() {
      branch <- where_to()
      rows <- heads[[of(branch)]]
      data <- with_defaults(random_data())
      where <- if (chance(0.8)) random_condition(type_of())
      did <<- paste0(did, " (", rlang::expr_text(where), ")")
      gone <- if (is.null(where)) seq_len(nrow(rows)) else matches(rows, where)
      tbl <<- quietly(icebergr_overwrite(tbl, data$given, where = !!where, branch = branch))
      says(deleted = as.numeric(length(gone)), added = as.numeric(nrow(data$rows)))
      heads[[of(branch)]] <<- stack_rows(rows[setdiff(seq_len(nrow(rows)), gone), , drop = FALSE], data$rows)
    },
    dynamic = function() {
      branch <- where_to()
      rows <- heads[[of(branch)]]
      data <- random_data(sample(1:4, 1))
      partitions <- icebergr_partitions(tbl)
      fields <- split(partitions, seq_len(nrow(partitions)))
      part <- function(rows) {
        lapply(fields, function(field) partition_text(field, rows[[as.character(field$source_id)]]))
      }
      if (all(partitions$transform == "void") || any(lengths(part(data)) == 0)) {
        return(did <<- paste(did, "(not here)"))
      }
      tbl <<- tryCatch(
        quietly(icebergr_overwrite(tbl, named(data), partitions = "dynamic", branch = branch)),
        icebergr_error = function(e) {
          testthat::expect_match(conditionMessage(e), "before it was partitioned as it is now", info = did)
          did <<- paste(did, "(refused)")
          NULL
        }
      ) %||% return(tbl)
      stays <- !do.call(paste, c(part(rows), sep = "\r")) %in% do.call(paste, c(part(data), sep = "\r"))
      says(deleted = as.numeric(sum(!stays)), added = as.numeric(nrow(data)))
      heads[[of(branch)]] <<- stack_rows(rows[stays, , drop = FALSE], data)
    },
    upsert = function() {
      branch <- where_to()
      rows <- heads[[of(branch)]]
      schema <- now()
      ids <- plain(schema$ids)
      by <- if (chance(0.5) && "1" %in% ids) "1" else sample(ids, min(length(ids), sample(1:2, 1)))
      # Some rows that are there, as they are and with another value in one column.
      known <- rows[sample.int(nrow(rows), min(nrow(rows), sample(0:6, 1))), , drop = FALSE]
      other <- one_of(schema$ids)
      changed <- known[seq_len(nrow(known)) %% 2 == 0, , drop = FALSE]
      changed[[other]] <- random_data(nrow(changed))[[other]]
      data <- stack_rows(stack_rows(random_data(), changed), known)
      # In R a struct that is missing is one with nothing in it, which is another value.
      empty <- lapply(data[grepl("struct", types[names(data)])], function(x) rowSums(!is.na(x)) == 0)
      data <- data[!Reduce(`|`, empty, logical(nrow(data))), , drop = FALSE]
      key <- function(rows) do.call(paste, c(unname(lapply(rows[by], as_engine_text)), sep = "\r"))
      complete <- Reduce(`&`, lapply(data[by], function(x) !is.na(x)))
      data <- data[complete, , drop = FALSE]
      data <- data[!duplicated(key(data)), , drop = FALSE]
      update <- chance(0.8)
      insert <- !update || chance(0.8)
      # Columns that the data does not say anything about.
      silent <- setdiff(schema$ids, by)
      silent <- silent[stats::runif(length(silent)) < if (chance(0.4)) 0.4 else 0]
      given <- data[setdiff(schema$ids, silent)]
      column <- function(ids) schema$names[match(ids, schema$ids)]
      did <<- paste0(
        did, " (by ", paste(column(by), collapse = ", "), if (!update) ", no update", if (!insert) ", no insert",
        if (length(silent)) paste0(", without ", paste(column(silent), collapse = ", ")), ")"
      )
      upserted <- tryCatch(
        quietly(icebergr_upsert(tbl, named(given, names(given)),
          by = column(by), update = update, insert = insert, branch = branch
        )),
        icebergr_error = function(e) {
          testthat::expect_match(conditionMessage(e), "the table has more than one row with", ignore.case = TRUE, info = did)
          testthat::expect_true(any(duplicated(key(rows)) & key(rows) %in% key(data)), info = did)
          NULL
        }
      )
      if (is.null(upserted) || !nrow(data)) {
        return()
      }
      tbl <<- upserted
      at <- match(key(data), key(rows))
      there <- !is.na(at)
      # A row that takes the place of one is that one, and has not changed if all is the same.
      one <- there & !key(data) %in% key(rows)[duplicated(key(rows))]
      same <- one & exact_text(data[names(given)]) == exact_text(rows[at, names(given), drop = FALSE])
      data$row <- ifelse(one, rows$row[at], NA_real_)
      data$commit <- ifelse(same, rows$commit[at], Inf)
      says(added = as.numeric(if (insert) sum(!there) else 0))
      testthat::expect_equal(counts$unchanged, if (update) sum(same) else 0, info = did)
      testthat::expect_equal(counts$updated, if (update) sum(there & !same) else 0, info = did)
      testthat::expect_equal(counts$left_out, if (!update) sum(there) else if (!insert) sum(!there) else 0, info = did)
      if (length(silent)) data[silent] <- rows_of(rows[silent], at)
      for (id in intersect(silent, names(written))) data[[id]][!there] <- written[[id]]
      if (update) rows <- rows[!key(rows) %in% key(data), , drop = FALSE]
      heads[[of(branch)]] <<- stack_rows(rows, data[if (update && insert) TRUE else there == update, , drop = FALSE])
    },
    compact = function() {
      branch <- where_to()
      at <- with(icebergr_refs(tbl), snapshot_id[name == of(branch)])
      there <- if (length(at)) icebergr_files(tbl, at)$file_path
      p <- stats::runif(1)
      where <- if (p < 0.3) random_condition(type_of())
      files <- if (p > 0.5) there[stats::runif(length(there)) < 0.7]
      did <<- paste0(did, " (", if (is.null(files)) rlang::expr_text(where) else paste(length(files), "files"), ")")
      said <- NULL
      after <- withCallingHandlers(
        icebergr_compact(tbl, where = !!where, files = files, dry_run = FALSE, branch = branch),
        icebergr_compacted = function(m) {
          said <<- m
          rlang::cnd_muffle(m)
        }
      )
      if (!is.null(files)) testthat::expect_equal(said$files, length(files), info = did)
      now_there <- if (length(at)) with(icebergr_refs(after), icebergr_files(after, snapshot_id[name == of(branch)]))$file_path
      testthat::expect_length(setdiff(there, now_there), said$files)
      testthat::expect_length(setdiff(now_there, there), said$new_files)
      tbl <<- after
    },
    columns = function() {
      schema <- now()
      new <- setdiff(names(model_types), c(schema$names, "i", "l", "s"))
      new <- new[sample.int(length(new), min(length(new), 1))]
      # A `void` field, which version 1 keeps of one that was dropped, does not need its column.
      used <- c(with(icebergr_partitions(tbl), source_name[transform != "void"]), icebergr_sort_order(tbl)$source_name)
      # A column that a condition can be about stays.
      last <- schema$names[schema$ids %in% plain(schema$ids)]
      free <- setdiff(schema$names, c(used, if (length(last) == 1) last))
      field <- if (length(intersect(struct, schema$ids))) rep("field", 3)
      change <- sample(c("add", "drop", "rename", "widen", field, if (version == 3) c("add", "default")), 1)
      did <<- paste0(did, " (", change, ")")
      if (change == "field") {
        change_fields(schema$names[schema$ids == struct])
      } else if (change == "add" && length(new)) {
        types[["new"]] <<- model_types[[new]]
        default <- if (version == 3 && chance(0.7)) random_default("new")
        if (!is.null(default)) did <<- paste0(did, " (", new, " = ", as_engine_text(default), ")")
        tbl <<- tryCatch(
          icebergr_update_schema(tbl,
            add = random_rows(model_types[new], 1), types = model_types[intersect(new, c("n", "f", "m"))],
            default = if (!is.null(default)) stats::setNames(list(default), new)
          ),
          icebergr_error = function(e) {
            # The column of that name was renamed, and what it partitioned was not.
            testthat::expect_match(conditionMessage(e), "is the name of a partition field", info = did)
            tbl
          }
        )
        for (id in setdiff(now()$ids, schema$ids)) {
          types[[id]] <<- model_types[[new]]
          initial[[id]] <<- written[[id]] <<- default
        }
      } else if (change == "default") {
        id <- one_of(plain(schema$ids))
        default <- if (chance(0.8)) random_default(id)
        value <- stats::setNames(list(if (is.null(default)) NA else default), schema$names[schema$ids == id])
        did <<- paste0(did, " (", names(value), " = ", as_engine_text(value[[1L]]), ")")
        tbl <<- icebergr_update_schema(tbl, default = value)
        written[[id]] <<- default
      } else if (change == "drop" && length(free) && length(schema$names) > 2) {
        tbl <<- icebergr_update_schema(tbl, drop = one_of(free))
      } else if (change == "rename") {
        old <- one_of(schema$names)
        renamed <- paste0("c", nrow(icebergr_snapshots(tbl)), "_", old)
        renamed <- utils::tail(make.unique(c(schema$names, renamed), "_"), 1)
        tbl <<- icebergr_update_schema(tbl, rename = stats::setNames(old, renamed))
      } else if (change == "widen") {
        can <- schema$ids[types[schema$ids] %in% c("int", "float")]
        if (length(can)) {
          id <- one_of(can)
          to <- c(int = "long", float = "double")[[types[[id]]]]
          tbl <<- icebergr_update_schema(tbl, types = stats::setNames(to, schema$names[schema$ids == id]))
          types[[id]] <<- to
        }
      }
      heads <<- lapply(heads, as_now)
    },
    partitions = function() {
      there <- icebergr_partitions(tbl)
      there <- there$name[there$transform != "void"]
      add <- setdiff(fields(type_of()[names(type_of()) %in% names(model_types)]), if (!"i" %in% now()$names) c("i", "bucket(3, i)", "truncate(5, i)"))
      add <- if (length(add) && chance(0.7)) sample(add, 1)
      drop <- if (length(there) && chance(0.6)) sample(there, 1)
      did <<- paste0(did, " (add ", add, ", drop ", drop, ")")
      tbl <<- tryCatch(icebergr_update_partitions(tbl, add = add, drop = drop), icebergr_error = function(e) {
        # The same field again, or one that another is told apart from by its name, which can be
        # that of a column with another name by now.
        testthat::expect_match(conditionMessage(e), "already|more than one|cannot both be called", info = did)
        tbl
      })
    },
    rollback = function() {
      if (length(states)) {
        id <- one_of(names(states))
        tbl <<- icebergr_rollback(tbl, id, any = TRUE)
        heads$main <<- as_now(states[[id]]$rows)
      }
    },
    branch = function() {
      if (is.null(side) && length(states)) {
        side <<- "side"
        tbl <<- icebergr_create_branch(tbl, side)
        heads[[side]] <<- heads$main
      } else if (!is.null(side)) {
        published <- tryCatch(icebergr_fast_forward(tbl, "main", to = side), icebergr_concurrent_commit = function(e) NULL)
        did <<- paste(did, if (is.null(published)) "(dropped)" else "(published)")
        if (!is.null(published)) {
          tbl <<- published
          heads$main <<- heads[[side]]
        }
        tbl <<- icebergr_drop_ref(tbl, side)
        heads[[side]] <<- NULL
        side <<- NULL
      }
    },
    expire = function() {
      files <- chance(0.5)
      did <<- paste(did, if (files) "(and their files)")
      tbl <<- withCallingHandlers(
        icebergr_expire_snapshots(tbl, older_than = Sys.time() + 1, retain_last = 2, delete_files = files),
        icebergr_files_deleted = function(m) rlang::cnd_muffle(m)
      )
      states <<- states[icebergr_snapshots(tbl)$snapshot_id]
    },
    sweep = function() {
      # Nobody else is writing to this table.
      withCallingHandlers(
        found <- icebergr_remove_orphans(tbl, older_than = Sys.time() + 60, dry_run = FALSE, force = TRUE),
        icebergr_files_deleted = function(m) rlang::cnd_muffle(m)
      )
      testthat::expect_true(all(found$deleted), info = did)
    },
    upgrade = function() {
      if (version < 3) version <<- one_of(c(version + 1, 3))
      did <<- paste0(did, " (", version, ")")
      tbl <<- icebergr_upgrade_format(tbl, version)
    }
  )
  often <- c(append = 6, delete = 5, overwrite = 3, dynamic = 3, upsert = 5, compact = 3, columns = 3, partitions = 2, rollback = 1, branch = 2, expire = 0.6, sweep = 0.4, upgrade = 0.3)
  # What a table was partitioned by, and columns that it has lost, stay with it.
  if (chance(0.3)) often[c("columns", "partitions")] <- c(9, 7)

  agrees <- function(scan, rows, names, what) {
    got <- icebergr_collect(scan)
    testthat::expect_equal(names(got), names, info = paste(did, what))
    testthat::expect_equal(row_texts(got), row_texts(rows[seq_along(names)]), info = paste(did, what))
  }
  # The rows of a state with their numbers and commits, which are none before version 3.
  agrees_exactly <- function(id, rows, names, what) {
    got <- numbered(icebergr_scan(tbl, snapshot_id = id, select = c(names, "_row_id", "_last_updated_sequence_number")))
    testthat::expect_equal(row_texts(got), row_texts(list_frame(row_text(rows[seq_along(names)]), rows)), info = paste(did, what))
  }
  list_frame <- function(text, rows) data.frame(text = text, row = as.numeric(rows$row), commit = as.numeric(rows$commit))
  numbered <- function(scan) {
    got <- icebergr_collect(scan)
    n <- length(got)
    list_frame(row_text(got[seq_len(n - 2L)]), stats::setNames(got[c(n - 1L, n)], c("row", "commit")))
  }
  # Every number that a row ever had. None is given twice.
  seen <- numeric()
  # What a commit made of the rows of a branch: those that had a number still have it, and the
  # others get one.
  number_rows <- function(rows, head, commit) {
    what <- paste(did, head, "by number")
    names <- now()$names
    got <- numbered(icebergr_scan(tbl, ref = head, select = c(names, "_row_id", "_last_updated_sequence_number")))
    testthat::expect_false(anyNA(got), info = what)
    testthat::expect_equal(anyDuplicated(got$row), 0L, info = what)
    rows$commit[rows$commit %in% Inf] <- commit
    want <- list_frame(row_text(rows[seq_along(names)]), rows)
    new <- is.na(want$row)
    at <- match(want$row[!new], got$row)
    testthat::expect_equal(got[at, ], want[!new, ], ignore_attr = "row.names", info = what)
    got <- got[setdiff(seq_len(nrow(got)), at), ]
    testthat::expect_false(any(got$row %in% seen), info = what)
    got <- got[order(got$text, got$commit, method = "radix"), ]
    # Those from before version 3 have the commit of their file, whichever it was.
    to <- which(new)[order(want$text[new], !is.na(want$commit[new]), method = "radix")]
    testthat::expect_equal(got$text, want$text[to], info = what)
    known <- !is.na(want$commit[to])
    testthat::expect_equal(got$commit[known], want$commit[to][known], info = what)
    testthat::expect_true(all(got$commit <= commit), info = what)
    rows$row[to] <- got$row
    rows$commit[to] <- got$commit
    seen <<- union(seen, got$row)
    rows
  }
  for (step in seq_len(steps)) {
    what <- sample(names(often), 1, prob = often)
    did <- paste0(did, "\n", what)
    do[[what]]()
    history <- icebergr_snapshots(tbl)
    snapshots <- history$snapshot_id
    before <- history$total_records[match(history$parent_snapshot_id, snapshots)]
    before[is.na(history$parent_snapshot_id)] <- 0
    known <- !is.na(before)
    testthat::expect_equal(
      with(history, total_records - added_records + deleted_records)[known], before[known],
      info = did
    )
    names <- now()$names
    for (head in names(heads)) {
      agrees(icebergr_scan(tbl, ref = if (head != "main") head), heads[[head]], names, head)
      snapshot <- with(icebergr_refs(tbl), snapshot_id[name == head])
      if (length(snapshot) && is.null(states[[snapshot]])) {
        heads[[head]] <- if (version == 3) {
          number_rows(heads[[head]], head, history$sequence_number[snapshots == snapshot])
        } else {
          unnumbered(heads[[head]][setdiff(names(heads[[head]]), c("row", "commit"))], NA_real_)
        }
        states[[snapshot]] <- list(rows = heads[[head]], names = names)
      }
    }
    where <- random_condition(type_of())
    agrees(
      icebergr_scan(tbl, filter = !!where), heads$main[matches(heads$main, where), , drop = FALSE],
      names, rlang::expr_text(where)
    )
    where <- rlang::expr(!!condition_for_r(type_of()) & !!where)
    in_r <- withCallingHandlers(
      icebergr_scan(tbl, filter = !!where, unsupported = "local"),
      icebergr_filter_in_r = function(m) rlang::cnd_muffle(m)
    )
    agrees(in_r, heads$main[matches(heads$main, where), , drop = FALSE], names, rlang::expr_text(where))
    testthat::expect_equal(icebergr_count(tbl), nrow(heads$main), info = did)
    testthat::expect_setequal(as.character(names(states)), snapshots)
    if (length(states)) {
      id <- one_of(names(states))
      agrees_exactly(id, states[[id]]$rows, states[[id]]$names, "an earlier state")
      expect_incremental(tbl, after = one_of(names(states)), to = id, info = did)
    }
  }
  for (id in names(states)) {
    agrees_exactly(id, states[[id]]$rows, states[[id]]$names, "an earlier state at the end")
  }
  testthat::expect_equal(summary(tbl)$total_records %|NA|% 0, nrow(heads$main), info = did)
  testthat::expect_equal(icebergr_check(tbl)$problem, character(), info = did)
  agrees(icebergr_scan(icebergr_table(catalog, name)), heads$main, now()$names, "opened again")
  invisible(list(tbl = tbl, rows = named(heads$main), types = types, did = did))
}

`%||%` <- function(x, y) if (is.null(x)) y else x
`%|NA|%` <- function(x, y) if (is.na(x)) y else x
