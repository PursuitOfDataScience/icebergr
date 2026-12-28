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
  "token", "credential", "rest.access-key-id", "rest.secret-access-key",
  "rest.session-token", "s3.access-key-id", "s3.secret-access-key",
  "s3.session-token", "s3.sse.key", "gcs.oauth2.token", "gcs.credentials-json",
  "adls.sas-token", "adls.connection-string", "adls.account-key",
  "adls.client-secret", "aws_access_key_id", "aws_secret_access_key",
  "aws_session_token"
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
# The ambient AWS_* ones are whatever the machine happens to have configured, so
# they become properties only of a connection that is to object storage by itself.
# Among the properties of any other they would keep icebergr from asking the
# catalog for keys, and would sign requests to whatever `s3.endpoint` the catalog
# answers with. Where a catalog gives no key, the client for the storage finds them
# by itself; src/rust/src/credentials.rs says at which addresses it may.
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
    return(format(value, scientific = FALSE, trim = TRUE, digits = 15, decimal.mark = "."))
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
# Only plain http is this function's business: anything that is not a URL is for
# iceberg-rust to reject, and loopback is the ordinary development case.
#' @noRd
sends_in_cleartext <- function(x) {
  if (is.null(x) || !grepl("^http://", x, ignore.case = TRUE)) {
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

# The properties that a request may be sent to. There are several beside `uri`:
# `s3.endpoint`, `gcs.service.host`, `adls.authority-host`. So every property is
# looked at, but for a header, which can hold any text, and the warehouse, which is
# a name or a location. Whoever sends a request passes over blanks around an address.
#' @noRd
address_props <- function(props) {
  keys <- names(props)
  addresses <- props[!(startsWith(tolower(keys), "header.") | keys == "warehouse")]
  lapply(addresses, trimws, whitespace = "[[:space:][:cntrl:]]")
}

# The credentials that must neither travel unencrypted nor go to an address that a
# server chose, or NULL if the user has said that they may go anywhere.
#' @noRd
guarded_props <- function(props) {
  if (env_flag("ICEBERGR_ALLOW_INSECURE_CREDENTIALS")) {
    return(NULL)
  }
  as.character(names(props)[is_secret_prop(names(props))])
}

# Refuse to put a credential on the wire unencrypted.
#
# `properties_from_env()` has already loaded whatever the environment holds, so
# by this point a bearer token is one `block_on` away from an `Authorization`
# header. Over `http://` that header, and the OAuth2 exchange's
# `client_id:client_secret` body, are readable by anything on the path. An error
# rather than a warning, because a warning does not stop the request; the escape
# hatch is one environment variable, and loopback is exempt already. A server can
# name other addresses later, which src/rust/src/auth.rs and storage.rs check.
#' @noRd
check_credential_transport <- function(props, call = rlang::caller_env()) {
  supplied <- guarded_props(props)
  addresses <- address_props(props)
  bad <- names(addresses)[vapply(addresses, sends_in_cleartext, logical(1))]
  if (!length(supplied) || !length(bad)) {
    return(invisible(NULL))
  }

  abort(
    c(
      paste0(
        "Refusing to send a credential to ",
        encodeString(redact_userinfo(props[[bad[[1L]]]])), " over an unencrypted connection."
      ),
      i = paste0("That is the address in the property `", bad[[1L]], "`."),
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

# Refuse a user name or password inside an address.
#
# An address is an ordinary property, so the password was written to disk by
# saveRDS() and shown by str(), whatever print() left out.
#' @noRd
check_no_userinfo <- function(props, call = rlang::caller_env()) {
  addresses <- address_props(props)
  bad <- names(addresses)[grepl("^https?://[^/?#]*@", addresses, ignore.case = TRUE)]
  if (!length(bad)) {
    return(invisible(NULL))
  }
  abort(
    c(
      paste0("`", bad[[1L]], "` has a user name or password in it."),
      i = "It would be saved with the catalog, and shown with it.",
      i = paste0(
        "For OAuth2, set the ICEBERGR_REST_CREDENTIAL environment variable to ",
        "\"client-id:client-secret\"."
      ),
      i = paste0(
        "For HTTP basic authentication, pass `header.Authorization`: \"Basic \" and ",
        "\"user:password\" in base64, read from an environment variable with Sys.getenv()."
      )
    ),
    call = call
  )
}

# Azure's connection string as the properties it stands for.
#
# iceberg-rust knows `adls.connection-string` and refuses it, so without this the
# variable for it is of no use. A property that is given outright wins.
#' @noRd
expand_connection_string <- function(props, call = rlang::caller_env()) {
  string <- props[["adls.connection-string"]]
  if (is.null(string)) {
    return(props)
  }
  props[["adls.connection-string"]] <- NULL
  parts <- trimws(strsplit(string, ";", fixed = TRUE)[[1L]])
  parts <- parts[nzchar(parts)]
  # A key is base64, so a value can have `=` in it.
  values <- trimws(sub("^[^=]*=", "", parts))
  names(values) <- tolower(trimws(sub("=.*$", "", parts)))

  # Azure is reached over https whatever this says, so ask for what is meant.
  plain <- identical(tolower(unname(values["defaultendpointsprotocol"])), "http") ||
    any(grepl("^http://", values, ignore.case = TRUE)) || "usedevelopmentstorage" %in% names(values)
  if (plain) {
    abort(
      c(
        "The Azure connection string is for plain http, and icebergr reaches Azure over https only.",
        i = "Copy the string from the Azure portal, with `DefaultEndpointsProtocol=https`.",
        i = "An emulator on this computer cannot be reached."
      ),
      call = call
    )
  }

  known <- c(
    accountname = "adls.account-name", accountkey = "adls.account-key",
    sharedaccesssignature = "adls.sas-token"
  )
  found <- values[intersect(names(known), names(values))]
  if (!any(c("accountkey", "sharedaccesssignature") %in% names(found))) {
    abort(
      "The Azure connection string has neither an `AccountKey` nor a `SharedAccessSignature`.",
      call = call
    )
  }
  names(found) <- known[names(found)]
  utils::modifyList(as.list(found), props)
}

#' Connect to an Iceberg catalog
#'
#' Builds a catalog handle. For `type = "rest"` this asks the server for its
#' configuration, so a mistyped `uri`, an unreachable host or a credential that is
#' refused is an error here. For `type = "glue"` nothing is asked until the first
#' operation that needs it, so a mistake shows there, at [icebergr_table()] for
#' example. For `type = "memory"` and `type = "directory"` the `warehouse` has to be
#' an existing directory.
#'
#' [icebergr_first_connection] helps with a catalog that others run: what to ask them for, the
#' addresses of the products, and what to do about certificates and proxies.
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
#' @param uri The address of the catalog. Required for `type = "rest"`, ignored otherwise.
#' @param warehouse Warehouse location. A local directory for `type = "memory"` and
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
#'   \item{`ICEBERGR_REST_TOKEN`}{Bearer token for a REST catalog. Such a token often
#'     expires after an hour or so, and icebergr cannot renew it.}
#'   \item{`ICEBERGR_REST_CREDENTIAL`}{OAuth2 client credential, `client-id:secret`.
#'     icebergr exchanges it for tokens and renews them, so a session can go on for as
#'     long as it likes. `ICEBERGR_REST_TOKEN` wins if both are set.}
#'   \item{`ICEBERGR_REST_OAUTH2_SERVER_URI`}{OAuth2 token endpoint, if it is not
#'     the catalog's own.}
#'   \item{`ICEBERGR_REST_SCOPE`}{OAuth2 scope.}
#'   \item{`ICEBERGR_S3_ACCESS_KEY_ID`, `ICEBERGR_S3_SECRET_ACCESS_KEY`,
#'     `ICEBERGR_S3_SESSION_TOKEN`}{S3 credentials. `ICEBERGR_S3_REGION` and
#'     `ICEBERGR_S3_ENDPOINT` set the region and a non-AWS endpoint.}
#'   \item{`ICEBERGR_GCS_CREDENTIALS_JSON`, `ICEBERGR_GCS_TOKEN`,
#'     `ICEBERGR_GCS_PROJECT_ID`}{Google Cloud Storage credentials.}
#'   \item{`ICEBERGR_ADLS_ACCOUNT_NAME`, `ICEBERGR_ADLS_ACCOUNT_KEY`,
#'     `ICEBERGR_ADLS_SAS_TOKEN`, `ICEBERGR_ADLS_CONNECTION_STRING`,
#'     `ICEBERGR_ADLS_CLIENT_SECRET`}{Azure Data Lake Storage credentials. The
#'     connection string stands for the first three.}
#' }
#'
#' The standard `AWS_*` variables are a fallback for the `ICEBERGR_S3_*` ones if the
#' connection is to object storage by itself: with `storage = "s3"`, `type = "glue"` or an
#' `s3://` `warehouse`. The next section is about any other.
#'
#' A credential is never sent over an unencrypted connection. An `http://` address
#' in any property, `uri` and `s3.endpoint` among them, is an error whenever a
#' credential property is populated, and so is one that the server's configuration
#' names later. An `Authorization`, `Proxy-Authorization`, `Cookie` or `X-Api-Key`
#' header passed as a `header.` property counts as a credential. A loopback address
#' is exempt, since developing against a local catalog is ordinary, and
#' `ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true` overrides the check. A redirect is
#' followed only on the same scheme, host and port.
#'
#' Catalog properties are never printed, logged or included in error messages, and
#' an address with `user:password@` in it is refused, because the address is saved
#' with the catalog. A credential property passed through `...` anyway is accepted
#' but warned about, since a script is the one place it should not be.
#'
#' @section Keys to the storage:
#' Most REST catalogs hand out keys to the storage, each for one table and for an hour or so.
#' icebergr asks for them, uses them for the files of that table, and asks for the next ones
#' before they end. If you have given a key to the storage yourself, in one of the variables
#' above, that one is used and the catalog is not asked. The property
#' `` `header.X-Iceberg-Access-Delegation` `` has the last word: `"vended-credentials"` asks,
#' and `""` does not, for a catalog that answers the question with an error.
#'
#' Without a key from the catalog or from you, icebergr looks where the tools of AWS, Google
#' and Azure look: in the `AWS_*` variables, in profiles, for the role of a virtual machine, or
#' for the account that `gcloud` or `az` is signed in with. What it finds goes to Amazon,
#' Google and Microsoft only. A catalog can say that a table is at any address, such as an
#' S3-compatible store of its own. For that one, name the address in `ICEBERGR_S3_ENDPOINT`, or
#' give a key in `ICEBERGR_S3_ACCESS_KEY_ID` and `ICEBERGR_S3_SECRET_ACCESS_KEY`.
#'
#' @section AWS's REST catalogs:
#' Glue and S3 Tables can be reached with `type = "rest"`, at
#' `https://glue.REGION.amazonaws.com/iceberg` with the number of the account as the
#' `warehouse`, and at `https://s3tables.REGION.amazonaws.com/iceberg` with the ARN of the
#' table bucket. Each request is signed with your AWS key (SigV4), which is looked for where
#' AWS's own tools look, so `AWS_PROFILE` and the role of a virtual machine work. This takes a
#' build with the feature `s3`, which the r-universe binaries have. A token in
#' `ICEBERGR_REST_TOKEN` is not sent there, unless `rest.auth.type` is `"oauth2"`.
#'
#' These properties are for signing elsewhere, or otherwise:
#'
#' * `rest.sigv4-enabled`: `TRUE` for a catalog behind AWS's API gateway.
#' * `rest.signing-region` and `rest.signing-name`: what to sign for, if the address does not
#'   tell. The name is `"execute-api"` unless it is given.
#' * `rest.access-key-id`, `rest.secret-access-key` and `rest.session-token`: another key than
#'   the one that would be found.
#' * `client.assume-role.arn`: a role to take with that key.
#'
#' @section Slow connections and lost answers:
#' A request to object storage has 30 seconds, and files are sent in pieces of 8 MiB.
#' For a connection that sends less than 300 kB per second, pass
#' `` `opendal.io-timeout-ms` `` with more milliseconds.
#'
#' A REST catalog that says that it is busy is asked again, five times at most and within half
#' a minute; `` `rest.client.max-retries` `` is for another number. A change is repeated only
#' if the server says that it did nothing. See [icebergr_errors] for what happens when the
#' answer to a change is lost.
#'
#' @return An `icebergr_catalog` object. It remembers how it was made, minus any
#'   credential, so a catalog or table handle restored with `readRDS()` or sent
#'   to a parallel worker reconnects on first use, reading credentials from that
#'   session's environment. A table then reads the same snapshot as before, for as long as
#'   the table has it.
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
#'
#' # AWS Glue, with the AWS key that this computer has.
#' catalog <- icebergr_catalog(
#'   "rest",
#'   uri = "https://glue.us-east-1.amazonaws.com/iceberg",
#'   warehouse = "123456789012"
#' )
#' }
#' @export
icebergr_catalog <- function(type = c("rest", "memory", "directory", "glue"),
                             uri = NULL,
                             warehouse = NULL,
                             ...,
                             storage = c("auto", "local", "s3"),
                             name = "icebergr") {
  ensure_rust()

  type <- rlang::arg_match(type)
  storage <- rlang::arg_match(storage)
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

  if (!is.null(uri)) uri <- trimws(uri)
  # Blank counts as absent. `uri = Sys.getenv("MY_CATALOG")` returns "" when the
  # variable is unset, which is the common way to arrive here empty-handed, and
  # it deserves the same answer as a missing argument rather than an error from
  # inside iceberg-rust.
  if (type == "rest" && (is.null(uri) || !nzchar(uri))) {
    abort(c(
      "`uri` is required for a REST catalog.",
      i = "For example: icebergr_catalog(\"rest\", uri = \"https://catalog.example.com\")"
    ))
  }
  if (type == "rest" && !grepl("^https?://[^/]", uri, ignore.case = TRUE)) {
    abort(c(
      paste0("`uri` must be an address on the web, and ", encodeString(uri, quote = "\""), " is not."),
      i = "It begins with \"https://\", as in \"https://catalog.example.com\"."
    ))
  }

  if (type %in% c("memory", "directory")) {
    if (is.null(warehouse)) {
      abort(c(
        paste0("`warehouse` is required for a ", type, " catalog."),
        i = "It is the directory the table data lives in."
      ))
    }
    if (!is_local_dir(warehouse)) {
      abort(c(
        paste0(
          "A ", type, " catalog keeps its tables in a local directory, which ",
          encodeString(warehouse, quote = "\""), " is not."
        ),
        i = "Tables in object storage are reached through a \"rest\" or \"glue\" catalog."
      ))
    }
    # Slash-separated, because this becomes the root of every table location
    # Iceberg writes into the table's own metadata. On Windows normalizePath()
    # returns backslashes, which iceberg-rust then joins its own "/" onto, giving
    # a mixed "C:\warehouse/db/events" that happens to parse here and is a poor
    # thing to hand another engine reading the same warehouse.
    warehouse <- as_iceberg_location(normalizePath(local_path(warehouse), mustWork = FALSE))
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
  check_no_userinfo(props)
  props <- expand_connection_string(props)
  check_credential_transport(props)

  # A catalog with no properties at all is legitimate (a REST catalog whose
  # server is configured elsewhere). names() and unlist() both give NULL for an
  # empty list, and Rust wants a character vector, so normalise here.
  ptr <- rs_catalog_connect(
    kind = type,
    name = name,
    storage = storage,
    keys = as.character(names(props)),
    values = as.character(unlist(props, use.names = FALSE)),
    guarded = guarded_props(props)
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
revive_catalog <- function(x) {
  recipe <- x$recipe
  args <- c(
    list(type = recipe$type, uri = recipe$uri, warehouse = recipe$warehouse),
    recipe$props,
    list(storage = recipe$storage, name = recipe$name)
  )
  # By its name: an error shows the call, and would show the whole function.
  do.call("icebergr_catalog", args)
}

# The catalog to use: `x` itself, or a reconnected copy when its pointer did
# not survive `saveRDS()`, a restored `.RData` or a parallel worker.
#' @noRd
live_catalog <- function(x, call = rlang::caller_env()) {
  if (!inherits(x, "icebergr_catalog")) {
    abort("`catalog` must be an object created by `icebergr_catalog()`.", call = call)
  }
  if (!ptr_is_dead(x$ptr)) {
    return(x)
  }
  if (is.null(x$recipe)) {
    check_live_ptr(x$ptr, "catalog", call = call)
  }
  tryCatch(revive_catalog(x), error = function(e) {
    check_live_ptr(x$ptr, "catalog", call = call, why = e)
  })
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
    abort(
      paste0("`", arg, "` must be a character vector of namespace levels, without an `NA` or an empty name."),
      call = call
    )
  }
  x <- text_for_rust(x)
  # "a.b" and c("a", "b") mean the same thing. In a vector, and in I("a.b"), a dot is
  # part of the name.
  if (length(x) > 1L || inherits(x, "AsIs")) {
    levels <- as.character(x)
  } else {
    levels <- name_levels(x)
    # An empty level is nothing that a catalog can address.
    if (!all(nzchar(levels))) {
      abort(
        c(
          paste0("`", arg, "` has an empty level: ", encodeString(x, quote = "\""), "."),
          i = "A dot separates the levels of a namespace, as in \"a.b\"."
        ),
        call = call
      )
    }
  }
  check_levels(levels, arg, call)
  levels
}

#' List namespaces in a catalog
#'
#' @param catalog An `icebergr_catalog` from [icebergr_catalog()].
#' @param parent Optional parent namespace, to list only its children. Accepts
#'   `"a.b"` or `c("a", "b")`.
#'
#' @return A character vector of namespaces, dot-separated when nested. One whose own name
#'   has a dot in it looks the same; see [icebergr_create_namespace()] for how to name it.
#'
#' @examples
#' warehouse <- tempfile("warehouse")
#' dir.create(warehouse)
#' catalog <- icebergr_catalog("memory", warehouse = warehouse)
#' icebergr_list_namespaces(catalog)
#' @export
icebergr_list_namespaces <- function(catalog, parent = NULL) {
  catalog <- live_catalog(catalog)
  levels <- as_namespace(parent, "parent", allow_null = TRUE)
  looking_for(parent, rs_list_namespaces(catalog$ptr, levels), table = FALSE)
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
  levels <- as_namespace(namespace)
  looking_for(namespace, rs_list_tables(catalog$ptr, levels), table = FALSE)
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
