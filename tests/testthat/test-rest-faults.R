# A REST catalog that misbehaves: one that redirects somewhere else, loses an
# answer, or lets its tokens expire. The mock in test-rest-mock.R always answers,
# and always truthfully, which is why it never saw any of this.

skip_if_not_installed("webfakes")
skip_on_cran()

base_url <- function(web) sub("/$", "", web$url())

# A server that writes down every request that reaches it, body and all, and
# answers like a catalog with one namespace. /seen returns the list.
local_witness <- function(env = parent.frame()) {
  app <- webfakes::new_app()
  app$locals$seen <- character()
  app$get("/seen", function(req, res) res$send_json(as.list(app$locals$seen)))
  app$use(webfakes::mw_raw(type = "*/*"))
  app$all(webfakes::new_regexp(".*"), function(req, res) {
    body <- if (length(req$raw)) rawToChar(req$raw) else ""
    headers <- paste(names(req$headers), unlist(req$headers), sep = ": ", collapse = "; ")
    app$locals$seen <- c(app$locals$seen, paste(req$method, req$path, headers, body))
    answer <- if (grepl("oauth", req$path)) {
      list(access_token = "T", token_type = "bearer")
    } else if (grepl("config", req$path)) {
      list(defaults = structure(list(), names = character()), overrides = structure(list(), names = character()))
    } else {
      list(namespaces = list(list("db")))
    }
    res$send_json(answer, auto_unbox = TRUE)
  })
  local_web(app, env)
}

requests_seen <- function(web) {
  con <- url(web$url("/seen"))
  on.exit(close(con))
  paste(readLines(con, warn = FALSE), collapse = "\n")
}

# A server that answers everything with a redirect to `to`.
local_redirect <- function(code, to, env = parent.frame()) {
  app <- webfakes::new_app()
  app$locals$code <- code
  app$locals$to <- to
  app$all(webfakes::new_regexp(".*"), function(req, res) {
    res$set_status(app$locals$code)
    res$set_header("Location", paste0(app$locals$to, req$path))
    res$send("")
  })
  local_web(app, env)
}

test_that("a redirect to another address never carries a credential there", {
  for (code in c(301L, 302L, 307L, 308L)) {
    witness <- local_witness()
    redirect <- local_redirect(code, base_url(witness))
    # An API key travels in a header, a client secret in the token request's body.
    expect_error(
      # It also warns that a header given here can end up in a script's history.
      icebergr_list_namespaces(suppressWarnings(icebergr_catalog(
        "rest",
        uri = base_url(redirect), "header.X-Api-Key" = "KEY-abc"
      ))),
      "refused to follow a redirect to another address",
      info = code
    )
    withr::with_envvar(c(ICEBERGR_REST_CREDENTIAL = "id:SECRET-abc"), {
      err <- expect_error(
        icebergr_list_namespaces(icebergr_catalog("rest", uri = base_url(redirect))),
        "refused to follow a redirect to another address"
      )
    })
    expect_no_match(conditionMessage(err), "SECRET-abc", fixed = TRUE)
    expect_equal(requests_seen(witness), "[]", info = code)
  }
})

test_that("a redirect on the same address is followed, but not forever", {
  app <- webfakes::new_app()
  app$get("/v1/config", function(req, res) {
    res$set_type("application/json")$send('{"defaults":{},"overrides":{}}')
  })
  app$get("/v1/namespaces", function(req, res) res$redirect("/moved/namespaces", 307L))
  app$get("/moved/namespaces", function(req, res) {
    res$set_type("application/json")$send('{"namespaces":[["db"]]}')
  })
  app$get("/v1/namespaces/db/tables", function(req, res) res$redirect("/v1/namespaces/db/tables", 307L))
  web <- local_web(app)
  catalog <- icebergr_catalog("rest", uri = base_url(web))
  expect_equal(icebergr_list_namespaces(catalog), "db")
  expect_error(icebergr_list_tables(catalog, "db"), "too many redirects")
})

# A catalog that wants a token with every request, and whose tokens live for `life`
# seconds. It says so with `stated`, which is JSON.
local_token_catalog <- function(life, stated = life, env = parent.frame()) {
  app <- webfakes::new_app()
  app$locals$life <- life
  app$locals$stated <- if (is.null(stated)) "" else paste0(', "expires_in": ', stated)
  app$locals$issued <- numeric()
  app$get("/issued", function(req, res) res$send(as.character(length(app$locals$issued))))
  app$post("/v1/oauth/tokens", function(req, res) {
    app$locals$issued <- c(app$locals$issued, as.numeric(Sys.time()))
    res$set_type("application/json")$send(paste0(
      '{"access_token": "T', length(app$locals$issued), '", "token_type": "bearer"', app$locals$stated, "}"
    ))
  })
  app$get("/v1/config", function(req, res) {
    res$set_type("application/json")$send('{"defaults": {}, "overrides": {}}')
  })
  app$get("/v1/namespaces", function(req, res) {
    token <- suppressWarnings(as.integer(sub("^Bearer T", "", req$get_header("Authorization"))))
    issued <- app$locals$issued[token]
    good <- length(issued) == 1L && !is.na(issued) && as.numeric(Sys.time()) - issued < app$locals$life
    if (!good) res$set_status(401L)
    res$set_type("application/json")$send(if (good) {
      '{"namespaces": [["db"]]}'
    } else {
      '{"error": {"message": "expired", "type": "NotAuthorizedException", "code": 401}}'
    })
  })
  local_web(app, env)
}

tokens_issued <- function(web) {
  con <- url(web$url("/issued"))
  on.exit(close(con))
  as.integer(readLines(con, warn = FALSE))
}

test_that("a token is replaced before it expires", {
  withr::local_envvar(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = "id:SECRET-abc")
  # Some servers send the number of seconds as text.
  for (stated in c("2", '"2"')) {
    web <- local_token_catalog(2, stated)
    catalog <- icebergr_catalog("rest", uri = base_url(web))
    expect_equal(icebergr_list_namespaces(catalog), "db")
    expect_equal(icebergr_list_namespaces(catalog), "db")
    expect_equal(tokens_issued(web), 1L)
    Sys.sleep(2.1)
    expect_equal(icebergr_list_namespaces(catalog), "db")
    expect_equal(tokens_issued(web), 2L)
  }
  # One that does not say is asked again after a few minutes, and not each time.
  web <- local_token_catalog(3600, NULL)
  catalog <- icebergr_catalog("rest", uri = base_url(web))
  expect_equal(icebergr_list_namespaces(catalog), "db")
  expect_equal(tokens_issued(web), 1L)
})

test_that("an expired token that is the user's own is an error that says what to do", {
  withr::local_envvar(ICEBERGR_REST_TOKEN = "T7", ICEBERGR_REST_CREDENTIAL = NA)
  web <- local_token_catalog(1)
  err <- expect_error(
    icebergr_list_namespaces(icebergr_catalog("rest", uri = base_url(web))),
    "the server answered 401 Unauthorized: expired",
    class = "icebergr_http_error"
  )
  expect_equal(err$status, 401L)
  expect_match(conditionMessage(err), "ICEBERGR_REST_TOKEN", fixed = TRUE)
  expect_equal(tokens_issued(web), 0L)
})

test_that("a token endpoint that refuses, or is none, is named", {
  app <- webfakes::new_app()
  app$post("/v1/oauth/tokens", function(req, res) {
    res$set_status(401L)$set_type("application/json")$send(
      '{"error": "invalid_client", "error_description": "no such client"}'
    )
  })
  app$post("/page", function(req, res) res$send("<html></html>"))
  app$post("/empty", function(req, res) res$set_type("application/json")$send("{}"))
  web <- local_web(app)
  withr::local_envvar(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = "id:SECRET-abc")
  connect <- function(...) icebergr_catalog("rest", uri = base_url(web), ...)
  err <- expect_error(connect(), "no such client (invalid_client)", fixed = TRUE)
  expect_match(conditionMessage(err), "Could not get a token from|could not get a token from")
  expect_equal(err$status, 401L)
  # The advice about a token that expired is for the catalog's own 401.
  expect_no_match(conditionMessage(err), "ICEBERGR_REST_TOKEN", fixed = TRUE)
  expect_error(connect(`oauth2-server-uri` = web$url("/page")), "may not be a token endpoint")
  expect_error(connect(`oauth2-server-uri` = web$url("/empty")), "has no access_token")
})

test_that("a credential does not follow a server that moves it to plain http", {
  app <- webfakes::new_app()
  app$post("/v1/oauth/tokens", function(req, res) {
    res$set_type("application/json")$send('{"access_token": "T1", "expires_in": 60}')
  })
  app$get("/v1/config", function(req, res) {
    res$set_type("application/json")$send(
      '{"defaults": {}, "overrides": {"uri": "http://catalog.invalid/iceberg"}}'
    )
  })
  web <- local_web(app)
  namespaces <- function() icebergr_list_namespaces(icebergr_catalog("rest", uri = base_url(web)))
  secrets <- list(
    c(ICEBERGR_REST_TOKEN = "SECRET-abc", ICEBERGR_REST_CREDENTIAL = NA),
    c(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = "id:SECRET-abc")
  )
  for (secret in secrets) {
    withr::with_envvar(secret, {
      err <- expect_error(namespaces(), "http://catalog.invalid (uri)", fixed = TRUE)
      expect_match(conditionMessage(err), "unencrypted", fixed = TRUE)
      expect_no_match(conditionMessage(err), "SECRET-abc", fixed = TRUE)
      # The user can allow it, and then it is only an address that does not exist.
      withr::with_envvar(c(ICEBERGR_ALLOW_INSECURE_CREDENTIALS = "true"), {
        err <- expect_error(namespaces())
        expect_no_match(conditionMessage(err), "unencrypted", fixed = TRUE)
      })
    })
  }
  # Nothing is at stake without a credential.
  withr::with_envvar(c(ICEBERGR_REST_TOKEN = NA, ICEBERGR_REST_CREDENTIAL = NA), {
    err <- expect_error(namespaces())
    expect_no_match(conditionMessage(err), "unencrypted", fixed = TRUE)
  })
})
