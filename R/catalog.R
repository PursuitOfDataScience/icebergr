# Catalog connections.
#
# Credentials are read from the environment and never taken as arguments. An
# argument holding a bearer token ends up in the script that called it, in
# .Rhistory, and in any knitr cache of the chunk that ran it; an environment
# variable does not.

# Environment variable -> Iceberg catalog property.
credential_vars <- c(
  ICEBERGR_REST_TOKEN = "token",
  ICEBERGR_REST_CREDENTIAL = "credential",
  ICEBERGR_REST_OAUTH2_SERVER_URI = "oauth2-server-uri",
  ICEBERGR_REST_SCOPE = "scope",
  ICEBERGR_S3_ACCESS_KEY_ID = "s3.access-key-id",
  ICEBERGR_S3_SECRET_ACCESS_KEY = "s3.secret-access-key",
  ICEBERGR_S3_SESSION_TOKEN = "s3.session-token",
  ICEBERGR_S3_REGION = "s3.region",
  ICEBERGR_S3_ENDPOINT = "s3.endpoint",
  ICEBERGR_GCS_CREDENTIALS_JSON = "gcs.credentials-json",
  ICEBERGR_GCS_TOKEN = "gcs.oauth2.token",
  ICEBERGR_GCS_PROJECT_ID = "gcs.project-id",
  ICEBERGR_ADLS_ACCOUNT_NAME = "adls.account-name",
  ICEBERGR_ADLS_ACCOUNT_KEY = "adls.account-key",
  ICEBERGR_ADLS_SAS_TOKEN = "adls.sas-token",
  ICEBERGR_ADLS_CONNECTION_STRING = "adls.connection-string",
  ICEBERGR_ADLS_CLIENT_SECRET = "adls.client-secret"
)

# Standard AWS variables, consulted when the icebergr-specific ones are unset so
# that an already-configured AWS environment simply works.
aws_fallbacks <- c(
  AWS_ACCESS_KEY_ID = "s3.access-key-id",
  AWS_SECRET_ACCESS_KEY = "s3.secret-access-key",
  AWS_SESSION_TOKEN = "s3.session-token",
  AWS_REGION = "s3.region",
  AWS_DEFAULT_REGION = "s3.region"
)

# Property names that should never be typed into a script.
secret_props <- c(
  "token", "credential", "s3.access-key-id", "s3.secret-access-key",
  "s3.session-token", "gcs.oauth2.token", "gcs.credentials-json",
  "adls.sas-token", "adls.connection-string", "adls.account-key",
  "adls.client-secret"
)

# Whether a property carries a credential.
#
# iceberg-rust's REST client also sends every `header.<name>` property as an
# HTTP header, so `header.Authorization` is a bearer token by another route, and
# one that neither the warning below nor the cleartext check used to see, since
# neither list named it. Header names are case-insensitive.
#' @noRd
is_secret_prop <- function(keys) {
  keys %in% secret_props |
    grepl(
      "^header[.](authorization|proxy-authorization|cookie|x-api-key)$",
      keys,
      ignore.case = TRUE
    )
}

# Does this connection actually address object storage?
#
# `storage = "s3"` says so outright, Glue implies it, and an `s3://` warehouse
# is the "auto" case. A REST catalog whose warehouse is a *name* rather than a
# location cannot be classified from here, which is what `storage = "s3"` is
# for.
#' @noRd
uses_object_storage <- function(type, storage, warehouse) {
  if (identical(storage, "s3")) {
    return(TRUE)
  }
  if (identical(storage, "local")) {
    return(FALSE)
  }
  if (identical(type, "glue")) {
    return(TRUE)
  }
  !is.null(warehouse) && grepl("^s3a?://", warehouse, ignore.case = TRUE)
}

# The ICEBERGR_* variables are an explicit instruction and are always honoured.
# The ambient AWS_* ones are not: they are whatever the machine happens to have
# configured, and forwarding them to a catalog that is not object storage hands
# the user's keys to a party with no use for them. Worse, a third-party REST
# catalog controls the table `location` and can answer with its own
# `s3.endpoint`, so the client would then sign SigV4 requests to a
# server-nominated host using those keys. Scoped to the connections that can
# actually need them.
#' @noRd
properties_from_env <- function(type = "rest", storage = "auto", warehouse = NULL) {
  out <- list()

  for (var in names(credential_vars)) {
    value <- Sys.getenv(var, unset = "")
    if (nzchar(value)) out[[credential_vars[[var]]]] <- value
  }

  if (uses_object_storage(type, storage, warehouse)) {
    for (var in names(aws_fallbacks)) {
      prop <- aws_fallbacks[[var]]
      if (!is.null(out[[prop]])) next
      value <- Sys.getenv(var, unset = "")
      if (nzchar(value)) out[[prop]] <- value
    }
  }

  out
}

# A catalog property value as the string iceberg-rust parses.
#
# Properties are strings on the Rust side, and as.character() spells two common
# kinds of R value in a way it does not read: a whole number of 1e5 or more in
# scientific notation (`"1e+05"`, which no integer parser accepts) and a logical
# in capitals (`"TRUE"`, where Iceberg's own properties say `"true"`).
#' @noRd
property_value <- function(value) {
  if (is.logical(value)) {
    return(if (value) "true" else "false")
  }
  if (is.numeric(value) && !inherits(value, "integer64")) {
    return(format(value, scientific = FALSE, trim = TRUE, digits = 15))
  }
  as.character(value)
}

# The host part of a URI, with any userinfo and port removed.
#' @noRd
uri_host <- function(x) {
  authority <- sub("[/?#].*$", "", sub("^[^:]*://", "", x))
  authority <- sub("^.*@", "", authority)
  sub(":[0-9]+$", "", authority)
}

# A URI that would carry a credential in the clear.
#
# No scheme at all is not this function's business -- iceberg-rust will reject
# it -- and loopback over http is the ordinary development case.
#' @noRd
sends_in_cleartext <- function(x) {
  if (is.null(x) || !nzchar(x) || !grepl("://", x, fixed = TRUE)) {
    return(FALSE)
  }
  scheme <- tolower(sub("://.*$", "", x))
  if (scheme %in% c("https", "wss")) {
    return(FALSE)
  }
  # Lowercased, because a host name is case-insensitive and `http://LOCALHOST`
  # was refused as though it left the machine; and the whole of 127.0.0.0/8,
  # which is loopback, not only 127.0.0.1.
  host <- tolower(uri_host(x))
  loopback <- host %in% c("localhost", "::1", "[::1]", "0.0.0.0") ||
    grepl("^127[.][0-9]+[.][0-9]+[.][0-9]+$", host)
  !loopback
}

# Refuse to put a credential on the wire unencrypted.
#
# `properties_from_env()` has already loaded whatever the environment holds, so
# by this point a bearer token is one `block_on` away from an `Authorization`
# header. Over `http://` that header, and the OAuth2 exchange's
# `client_id:client_secret` body, are readable by anything on the path. An error
# rather than a warning, because a warning does not stop the request; the escape
# hatch is one environment variable, and loopback is exempt already.
#' @noRd
check_credential_transport <- function(props, call = rlang::caller_env()) {
  supplied <- names(props)[is_secret_prop(names(props))]
  if (!length(supplied)) {
    return(invisible(NULL))
  }
  if (env_flag("ICEBERGR_ALLOW_INSECURE_CREDENTIALS")) {
    return(invisible(NULL))
  }

  endpoints <- c(
    uri = props[["uri"]],
    `oauth2-server-uri` = props[["oauth2-server-uri"]],
    # A non-loopback http:// S3 endpoint carries the request signature and any
    # session token in the clear, exactly as an http:// catalog would.
    `s3.endpoint` = props[["s3.endpoint"]]
  )
  bad <- endpoints[vapply(endpoints, sends_in_cleartext, logical(1))]
  if (!length(bad)) {
    return(invisible(NULL))
  }

  abort(
    c(
      paste0(
        "Refusing to send a credential to ",
        encodeString(unname(bad)[[1]]), " over an unencrypted connection."
      ),
      i = paste0(
        "These credential properties are set: ",
        paste(sort(supplied), collapse = ", "), "."
      ),
      i = "Use an https:// endpoint, or unset the credential.",
      i = paste0(
        "To proceed anyway, set ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true. ",
        "A loopback address needs no exemption."
      )
    ),
    call = call
  )
}

#' Connect to an Iceberg catalog
#'
#' Builds a catalog handle. For `type = "rest"` and `type = "glue"` this does
#' **not** contact the server: `iceberg-rust` opens the connection lazily, on the
#' first operation that needs it. So a mistyped `uri`, an unreachable host or a
#' missing credential all return a handle here and fail later, at
#' [icebergr_list_namespaces()] or [icebergr_table()], which can look like a
#' fault in those functions rather than in the connection.
#'
#' To find out straight away, ask the catalog something:
#' `icebergr_list_namespaces(catalog)` is the cheapest round trip.
#'
#' `type = "memory"` and `type = "directory"` are the exceptions, and are checked
#' here: their `warehouse` has to be an existing directory, because there is no
#' server to ask later.
#'
#' @param type Catalog type:
#'   \describe{
#'     \item{`"rest"`}{An Iceberg REST catalog (Polaris, Lakekeeper, Unity,
#'       Nessie, S3 Tables, Glue's REST endpoint and others).}
#'     \item{`"directory"`}{A local warehouse directory that *is* the catalog:
#'       namespaces are directories and every table under it is found by its
#'       path, so nothing has to be registered, in this session or the next. It
#'       uses the layout Spark's `HadoopCatalog` writes, so DuckDB's
#'       `iceberg_scan()` and Spark read the same tables, and its commits are
#'       atomic, so several processes can append to one table safely. The right
#'       choice for local and shared-filesystem (HPC) warehouses.}
#'     \item{`"memory"`}{`iceberg-rust`'s in-process catalog over a warehouse
#'       directory. It keeps its table registry in memory, so tables have to be
#'       re-registered with [icebergr_register_table()] in each session, and two
#'       processes appending to one table can each commit the same version; see
#'       [icebergr_append()].}
#'     \item{`"glue"`}{AWS Glue.}
#'   }
#' @param uri Catalog URI. Required for `type = "rest"`, ignored otherwise.
#' @param warehouse Warehouse location. A directory for `type = "memory"` and
#'   `type = "directory"`; for REST catalogs, the warehouse name or location the
#'   server expects.
#' @param ... Further catalog properties, passed through to `iceberg-rust` as
#'   name-value pairs. Use this for non-secret configuration such as
#'   `"s3.path-style-access"` or `"prefix"`. `TRUE` and `FALSE` are sent as
#'   `"true"` and `"false"`, and a number is written out in full rather than in
#'   scientific notation. A property `iceberg-rust` does not know is ignored
#'   without a word, so check the spelling against its documentation.
#' @param storage Storage backend. `"auto"` follows each file's location, so a
#'   table on a local path is read from disk and one in `s3://`, `gs://` or
#'   `abfss://` from that object store, whatever the catalog. `"local"` forces
#'   the local filesystem and `"s3"` forces S3 for every path. Object storage
#'   needs a build with that backend: the r-universe binaries have S3, Google
#'   Cloud Storage and Azure; see [icebergr_spec_support()].
#' @param name A label for the connection, used in error messages.
#'
#' @section Credentials:
#' Credentials are read from environment variables, never from arguments:
#'
#' \describe{
#'   \item{`ICEBERGR_REST_TOKEN`}{Bearer token for a REST catalog.}
#'   \item{`ICEBERGR_REST_CREDENTIAL`}{OAuth2 client credential.}
#'   \item{`ICEBERGR_REST_OAUTH2_SERVER_URI`}{OAuth2 token endpoint.}
#'   \item{`ICEBERGR_REST_SCOPE`}{OAuth2 scope.}
#'   \item{`ICEBERGR_S3_ACCESS_KEY_ID`, `ICEBERGR_S3_SECRET_ACCESS_KEY`,
#'     `ICEBERGR_S3_SESSION_TOKEN`}{S3 credentials. `ICEBERGR_S3_REGION` and
#'     `ICEBERGR_S3_ENDPOINT` set the region and a non-AWS endpoint.}
#'   \item{`ICEBERGR_GCS_CREDENTIALS_JSON`, `ICEBERGR_GCS_TOKEN`,
#'     `ICEBERGR_GCS_PROJECT_ID`}{Google Cloud Storage credentials.}
#'   \item{`ICEBERGR_ADLS_ACCOUNT_NAME`, `ICEBERGR_ADLS_ACCOUNT_KEY`,
#'     `ICEBERGR_ADLS_SAS_TOKEN`, `ICEBERGR_ADLS_CONNECTION_STRING`,
#'     `ICEBERGR_ADLS_CLIENT_SECRET`}{Azure Data Lake Storage credentials.}
#' }
#'
#' The standard `AWS_*` variables are a fallback for the `ICEBERGR_S3_*` ones,
#' but only for a connection that addresses object storage: `storage = "s3"`,
#' `type = "glue"`, or an `s3://` `warehouse`. They are *not* forwarded to a
#' catalog that has no object storage in sight, because a third-party REST
#' catalog controls each table's `location` and may answer with its own
#' `s3.endpoint`, at which point ambient keys would sign requests to a host it
#' chose. Set `storage = "s3"` if a REST catalog identified by name needs them.
#'
#' A credential is never sent over an unencrypted connection: an `http://`
#' `uri`, OAuth2 endpoint or `s3.endpoint` is an error whenever any credential
#' property is populated. An `Authorization`, `Proxy-Authorization`, `Cookie` or `X-Api-Key`
#' header passed as a `header.` property counts as one. A loopback address is
#' exempt, since developing against a local catalog is ordinary, and
#' `ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true` overrides the check.
#'
#' Catalog properties are never printed, logged or included in error messages,
#' and `user:password@` in a `uri` is redacted when a catalog is printed. A
#' credential property passed through `...` anyway is accepted but warned about,
#' since a script is the one place it should not be.
#'
#' @return An `icebergr_catalog` object. It remembers how it was made, minus any
#'   credential, so a catalog or table handle restored with `readRDS()` or sent
#'   to a parallel worker reconnects on first use, reading credentials from that
#'   session's environment.
#'
#' @examples
#' # A local warehouse needs no catalog server and no credentials.
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("directory", warehouse = warehouse)
#' catalog
#'
#' \dontrun{
#' # A REST catalog. The token comes from the environment, not from here.
#' Sys.setenv(ICEBERGR_REST_TOKEN = "...")
#' catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
#' }
#' @export
icebergr_catalog <- function(type = c("rest", "memory", "directory", "glue"),
                             uri = NULL,
                             warehouse = NULL,
                             ...,
                             storage = c("auto", "local", "s3"),
                             name = "icebergr") {
  ensure_rust()

  type <- match.arg(type)
  storage <- match.arg(storage)
  check_string(uri, "uri")
  check_string(warehouse, "warehouse")
  check_string(name, "name", allow_null = FALSE)

  extra <- list(...)
  if (length(extra) && (is.null(names(extra)) || any(!nzchar(names(extra))))) {
    abort("All catalog properties passed through `...` must be named.")
  }
  # Otherwise the last one silently wins.
  repeated <- unique(names(extra)[duplicated(names(extra))])
  if (length(repeated)) {
    abort(paste0(
      "Catalog propert", if (length(repeated) > 1L) "ies " else "y ",
      paste(encodeString(repeated, quote = "\""), collapse = ", "),
      " passed through `...` more than once."
    ))
  }

  # Blank counts as absent. `uri = Sys.getenv("MY_CATALOG")` returns "" when the
  # variable is unset, which is the common way to arrive here empty-handed, and
  # it deserves the same answer as a missing argument rather than an error from
  # inside iceberg-rust.
  if (type == "rest" && (is.null(uri) || !nzchar(trimws(uri)))) {
    abort(c(
      "`uri` is required for a REST catalog.",
      i = "For example: icebergr_catalog(\"rest\", uri = \"https://catalog.example.com\")"
    ))
  }

  if (type %in% c("memory", "directory")) {
    if (is.null(warehouse)) {
      abort(c(
        paste0("`warehouse` is required for a ", type, " catalog."),
        i = "It is the directory the table data lives in."
      ))
    }
    # Slash-separated, because this becomes the root of every table location
    # Iceberg writes into the table's own metadata. On Windows normalizePath()
    # returns backslashes, which iceberg-rust then joins its own "/" onto, giving
    # a mixed "C:\warehouse/db/events" that happens to parse here and is a poor
    # thing to hand another engine reading the same warehouse.
    warehouse <- as_iceberg_location(normalizePath(warehouse, mustWork = FALSE))
    if (!dir.exists(warehouse)) {
      abort(paste0(
        "The warehouse directory does not exist: ",
        encodeString(warehouse, quote = "\"")
      ))
    }
  }

  props <- properties_from_env(type, storage, warehouse)
  if (!is.null(uri)) props[["uri"]] <- uri
  if (!is.null(warehouse)) props[["warehouse"]] <- warehouse

  # What a restored handle needs to reconnect: everything but a credential.
  # A credential passed through `...` is warned about below and makes the
  # catalog impossible to revive, rather than writing it into the recipe.
  public <- list()
  revivable <- TRUE

  for (key in names(extra)) {
    value <- extra[[key]]
    if (length(value) != 1L || is.na(value)) {
      abort(paste0("Catalog property `", key, "` must be a single non-missing value."))
    }
    if (is_secret_prop(key)) {
      env_var <- names(credential_vars)[match(key, credential_vars)]
      warn(c(
        paste0("Passing ", encodeString(key, quote = "\""), " as an argument risks leaking it."),
        i = "It will be visible in your script, your .Rhistory and any knitr cache.",
        # Only the keys in `credential_vars` have a variable of their own, so
        # "set it in the environment" was advice the rest could not follow.
        i = if (!is.na(env_var)) {
          paste0("Set the ", env_var, " environment variable instead.")
        } else if (grepl("^header[.]authorization$", key, ignore.case = TRUE)) {
          "For a bearer token, set the ICEBERGR_REST_TOKEN environment variable instead."
        } else {
          "If it has to come through `...`, read it with Sys.getenv() rather than typing it."
        }
      ))
    }
    props[[key]] <- property_value(value)
    if (is_secret_prop(key)) {
      revivable <- FALSE
    } else {
      public[[key]] <- props[[key]]
    }
  }

  # After `...`, so that a credential passed there is covered too.
  check_credential_transport(props)

  # A catalog with no properties at all is legitimate (a REST catalog whose
  # server is configured elsewhere). names() and unlist() both give NULL for an
  # empty list, and Rust wants a character vector, so normalise here.
  ptr <- rs_catalog_connect(
    kind = type,
    name = name,
    storage = storage,
    keys = as.character(names(props)),
    values = as.character(unlist(props, use.names = FALSE))
  )

  structure(
    list(
      ptr = ptr, type = type, name = name, uri = uri, warehouse = warehouse,
      recipe = if (revivable) {
        list(
          type = type, uri = uri, warehouse = warehouse, props = public,
          storage = storage, name = name
        )
      }
    ),
    class = "icebergr_catalog"
  )
}

# Rebuild a catalog whose pointer did not survive serialisation.
#
# Credentials come from this session's environment, as they did when the
# catalog was first made; nothing secret was ever stored in the recipe.
#' @noRd
revive_catalog <- function(x, call = rlang::caller_env()) {
  recipe <- x$recipe
  if (is.null(recipe)) {
    return(NULL)
  }
  args <- c(
    list(type = recipe$type, uri = recipe$uri, warehouse = recipe$warehouse),
    recipe$props,
    list(storage = recipe$storage, name = recipe$name)
  )
  tryCatch(do.call(icebergr_catalog, args), error = function(e) NULL)
}

#' @noRd
check_catalog <- function(x, call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_catalog")) {
    abort("`catalog` must be an object created by `icebergr_catalog()`.", call = call)
  }
  check_live_ptr(x$ptr, "catalog", call = call)
  invisible(NULL)
}

# The catalog to use: `x` itself, or a reconnected copy when its pointer did
# not survive `saveRDS()`, a restored `.RData` or a parallel worker.
#' @noRd
live_catalog <- function(x, call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_catalog")) {
    abort("`catalog` must be an object created by `icebergr_catalog()`.", call = call)
  }
  if (ptr_is_dead(x$ptr)) {
    revived <- revive_catalog(x, call = call)
    if (!is.null(revived)) {
      return(revived)
    }
  }
  check_live_ptr(x$ptr, "catalog", call = call, revivable = !is.null(x$recipe))
  x
}

#' @noRd
as_namespace <- function(x, arg = "namespace", allow_null = FALSE,
                         call = rlang::caller_env()) {
  # character(0) means the same as NULL: no levels were named. Letting it past
  # here produced an empty level vector that nothing downstream can use --
  # icebergr_create_namespace() reached `seq_len(-1L)` and reported "argument
  # must be coercible to non-negative integer", which names neither the argument
  # nor the mistake.
  if (is.null(x) || !length(x)) {
    if (allow_null) {
      return(character())
    }
    abort(paste0("`", arg, "` is required."), call = call)
  }
  if (!is.character(x) || anyNA(x) || !all(nzchar(x))) {
    abort(paste0("`", arg, "` must be a character vector of namespace levels."), call = call)
  }
  # "a.b" and c("a", "b") mean the same thing. unlist() of an empty list is
  # NULL rather than character(), which Rust would refuse.
  levels <- as.character(unlist(strsplit(x, ".", fixed = TRUE), use.names = FALSE))

  # A doubled separator splits to an empty level, and an empty level is not
  # something a catalog can address: "a..b" would otherwise create the three
  # levels c("a", "", "b"), which lists back as "a." and can never be named
  # again -- parse_identifier() reads "a..b.events" as c("a", "b"). Dropped
  # rather than rejected, for exactly that consistency.
  levels <- levels[nzchar(levels)]

  if (!length(levels) && length(x)) {
    abort(
      paste0(
        "`", arg, "` has no namespace levels: ",
        encodeString(paste(x, collapse = ", "), quote = "\""), "."
      ),
      call = call
    )
  }
  levels
}

#' List namespaces in a catalog
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param parent Optional parent namespace, to list only its children. Accepts
#'   `"a.b"` or `c("a", "b")`.
#'
#' @return A character vector of namespaces, dot-separated when nested.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_list_namespaces(catalog)
#' @export
icebergr_list_namespaces <- function(catalog, parent = NULL) {
  catalog <- live_catalog(catalog)
  rs_list_namespaces(catalog$ptr, as_namespace(parent, "parent", allow_null = TRUE))
}

#' List tables in a namespace
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param namespace The namespace to list. Accepts `"db"` or `c("a", "b")`.
#'
#' @return A character vector of table names, without the namespace prefix.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' # A namespace has to exist before it can hold tables.
#' icebergr_create_namespace(catalog, "db")
#' icebergr_list_tables(catalog, "db")
#' @export
icebergr_list_tables <- function(catalog, namespace) {
  catalog <- live_catalog(catalog)
  rs_list_tables(catalog$ptr, as_namespace(namespace))
}

# `user:password@host` in a URI is a credential, and `uri` is a property like
# any other -- so printing it verbatim contradicted the line below and put the
# password one `saveRDS()` or knitr cache away.
#' @noRd
redact_userinfo <- function(x) {
  sub("^([A-Za-z][A-Za-z0-9+.-]*://)[^/@]*@", "\\1<redacted>@", x)
}

#' @export
print.icebergr_catalog <- function(x, ...) {
  cat("<icebergr_catalog>\n")
  cat("  type:      ", x$type, "\n", sep = "")
  cat("  name:      ", x$name, "\n", sep = "")
  if (!is.null(x$uri)) cat("  uri:       ", redact_userinfo(x$uri), "\n", sep = "")
  if (!is.null(x$warehouse)) cat("  warehouse: ", x$warehouse, "\n", sep = "")
  # Properties are deliberately not shown: they routinely hold credentials.
  invisible(x)
}
