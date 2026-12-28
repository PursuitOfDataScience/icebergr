# The help page for whoever connects to a catalog that others run. The errors of a
# first connection refer to it, in src/rust/src/errors.rs.

#' Connecting to a company's catalog for the first time
#'
#' @description
#' What to ask for, where each product has its catalog, how to get past a proxy, and what the
#' usual errors mean. Tables on a disk of your own need none of this: open them with
#' `icebergr_catalog("directory", warehouse = )`.
#'
#' @section What to ask for:
#' Whoever runs the catalog can tell you four things:
#'
#' 1. **Its address**, for `uri`. It often has a path, as in
#'    `https://catalog.example.com/api/catalog`, and never ends in `/v1/config`.
#' 2. **The name of the catalog or the warehouse in it**, for `warehouse`.
#' 3. **A token, or a client id with its secret**. They go into environment variables and not
#'    into a script. A line in the file `~/.Renviron` sets one for each session from the next
#'    on: `ICEBERGR_REST_TOKEN=...`, or `ICEBERGR_REST_CREDENTIAL=client-id:client-secret`.
#' 4. **Whether it hands out keys to the storage**, where the files of the tables are. Most
#'    catalogs do. For one that does not, you need a key of your own; see below.
#'
#' If the files are in S3, Google Cloud Storage or Azure, icebergr has to be built with support
#' for them, as the r-universe binaries are. `icebergr_spec_support()$storage` shows what yours
#' has.
#'
#' @section Addresses by product:
#' These are from the products' own pages, as of December 2026. In an address, `HOST` and any
#' other word in capitals stand for your own.
#'
#' \describe{
#'   \item{Apache Polaris}{`https://HOST/api/catalog`, with the catalog's name as the
#'     `warehouse`. Set `ICEBERGR_REST_CREDENTIAL`, and `ICEBERGR_REST_SCOPE` to
#'     `PRINCIPAL_ROLE:ALL`. Snowflake's Open Catalog is a Polaris, at
#'     `https://ACCOUNT.snowflakecomputing.com/polaris/api/catalog`.}
#'   \item{Databricks Unity Catalog}{`https://WORKSPACE/api/2.1/unity-catalog/iceberg-rest`,
#'     with the catalog's name in Unity as the `warehouse`. Set `ICEBERGR_REST_TOKEN` to a
#'     personal access token. For an OAuth client, set `ICEBERGR_REST_CREDENTIAL`,
#'     `ICEBERGR_REST_SCOPE` to `all-apis` and `ICEBERGR_REST_OAUTH2_SERVER_URI` to
#'     `https://WORKSPACE/oidc/v1/token`. An administrator has to turn on external data access,
#'     and to grant you `EXTERNAL USE SCHEMA`.}
#'   \item{AWS Glue}{`https://glue.REGION.amazonaws.com/iceberg`, with the number of the AWS
#'     account as the `warehouse`. Requests are signed with your AWS key; see
#'     [icebergr_catalog()].}
#'   \item{Amazon S3 Tables}{`https://s3tables.REGION.amazonaws.com/iceberg`, with
#'     `arn:aws:s3tables:REGION:ACCOUNT:bucket/NAME` as the `warehouse`, and signed as well.}
#'   \item{Google Cloud}{`https://biglake.googleapis.com/iceberg/v1/restcatalog`, with
#'     `gs://BUCKET` or `bl://projects/PROJECT/catalogs/CATALOG` as the `warehouse` and the
#'     property `` `header.x-goog-user-project` = "PROJECT" ``. Set `ICEBERGR_REST_TOKEN` to
#'     what `gcloud auth print-access-token` prints, which is good for an hour.}
#'   \item{Lakekeeper}{`https://HOST/catalog`, with the warehouse's name as the `warehouse`.
#'     Set `ICEBERGR_REST_CREDENTIAL`, and `ICEBERGR_REST_OAUTH2_SERVER_URI` to the token
#'     endpoint of the identity provider.}
#'   \item{Nessie}{`https://HOST/iceberg`, or `https://HOST/iceberg/BRANCH` for another branch
#'     than the default. It needs no `warehouse`.}
#'   \item{Apache Gravitino}{`http://HOST:9001/iceberg` unless it is set up otherwise, with the
#'     catalog's name as the `warehouse`, or none for the default one.}
#'   \item{Cloudflare R2}{The address and the `warehouse` that the bucket's settings show. Set
#'     `ICEBERGR_REST_TOKEN` to an API token that may use the catalog and the storage.}
#' }
#'
#' @section Keys to the storage:
#' icebergr asks the catalog for keys with each table, and for new ones before those end, so
#' a large table can take longer to read or to write than a key lasts. A catalog that cannot
#' give any may answer such a question with an error. The property
#' `` `header.X-Iceberg-Access-Delegation` = "" `` stops asking.
#'
#' Without keys from the catalog, icebergr uses yours: those in the environment variables of
#' [icebergr_catalog()], or else what the command line tools of AWS, Google or Azure are signed
#' in with on this computer.
#'
#' @section Certificates and proxies:
#' icebergr trusts the certificate authorities that the operating system trusts. Many companies
#' have an authority of their own, which Windows and macOS usually know there. On Linux, a file
#' with it can be named in the environment variable `SSL_CERT_FILE`. That file takes the place
#' of the system's, so it needs the usual authorities as well:
#'
#' ```
#' cat /etc/ssl/certs/ca-certificates.crt company.pem > ~/authorities.pem
#' export SSL_CERT_FILE=~/authorities.pem
#' ```
#'
#' On Fedora and Red Hat the usual ones are in `/etc/pki/tls/certs/ca-bundle.crt`.
#'
#' A proxy is named in `HTTPS_PROXY`, as in `http://proxy.example.com:8080`, with
#' `name:password@` before the host if it asks who you are. Hosts that are reached without it
#' go into `NO_PROXY`, with commas between them. The settings of Windows and macOS for proxies
#' are not looked at. All of these are read when a catalog is opened.
#'
#' @section What the usual errors mean:
#' \describe{
#'   \item{`404 Not Found`, or an answer that cannot be read}{The address is that of something
#'     else, such as the product's web page. Compare it with the list above.}
#'   \item{`401 Unauthorized`}{There is no token, or it has expired, or it is for another
#'     server. `Sys.getenv("ICEBERGR_REST_TOKEN")` shows if R has it: `~/.Renviron` is read
#'     only when R starts.}
#'   \item{`403 Forbidden`}{The server knows you and does not let you do this. Ask for the role
#'     or the privilege. From the storage, the same means that the key is good and that the
#'     bucket is closed to it.}
#'   \item{`invalid peer certificate`}{The server or a proxy has a certificate from an authority
#'     that this computer does not know; see above.}
#'   \item{`dns error`, or a connection that times out}{The server is out of reach from here.
#'     Turn on the VPN, or name the proxy.}
#'   \item{`failed to load signing credential`}{The catalog works, and there is no key to the
#'     storage; see above.}
#' }
#'
#' @section How long it waits:
#' A catalog that says that it is busy is asked again, five times at most, within half a
#' minute. The property `rest.client.max-retries` is for another number. A request to the
#' storage has 30 seconds (`opendal.io-timeout-ms`, in milliseconds), and a step of the work
#' 300 (`ICEBERGR_TIMEOUT_SECONDS`, an environment variable).
#'
#' @seealso [icebergr_catalog()] for every variable, and [icebergr_errors] for the classes of
#'   errors.
#'
#' @examples
#' \dontrun{
#' # Polaris, for example. These lines are in ~/.Renviron:
#' #   ICEBERGR_REST_CREDENTIAL=client-id:client-secret
#' #   ICEBERGR_REST_SCOPE=PRINCIPAL_ROLE:ALL
#' catalog <- icebergr_catalog(
#'   "rest",
#'   uri = "https://polaris.example.com/api/catalog",
#'   warehouse = "analytics"
#' )
#'
#' # Does the catalog answer, and what is there?
#' icebergr_list_namespaces(catalog)
#' icebergr_list_tables(catalog, "sales")
#'
#' # Does the storage answer as well?
#' head(icebergr_table(catalog, "sales.orders"))
#' }
#' @name icebergr_first_connection
NULL
