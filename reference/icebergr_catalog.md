# Connect to an Iceberg catalog

Builds a catalog handle. For `type = "rest"` this asks the server for
its configuration, so a mistyped `uri`, an unreachable host or a
credential that is refused is an error here. For `type = "glue"` nothing
is asked until the first operation that needs it, so a mistake shows
there, at
[`icebergr_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_table.md)
for example. For `type = "memory"` and `type = "directory"` the
`warehouse` has to be an existing directory.

## Usage

``` r
icebergr_catalog(
  type = c("rest", "memory", "directory", "glue"),
  uri = NULL,
  warehouse = NULL,
  ...,
  storage = c("auto", "local", "s3"),
  name = "icebergr"
)
```

## Arguments

- type:

  Catalog type:

  `"rest"`

  :   An Iceberg REST catalog (Polaris, Lakekeeper, Unity, Nessie, S3
      Tables, Glue's REST endpoint and others).

  `"directory"`

  :   A local warehouse directory that *is* the catalog: namespaces are
      directories and every table under it is found by its path, so
      nothing has to be registered, in this session or the next. It uses
      the layout Spark's `HadoopCatalog` writes, so DuckDB's
      `iceberg_scan()` and Spark read the same tables, and its commits
      are atomic, so several processes can append to one table safely.
      The right choice for local and shared-filesystem (HPC) warehouses.

  `"memory"`

  :   `iceberg-rust`'s in-process catalog over a warehouse directory. It
      keeps its table registry in memory, so tables have to be
      re-registered with
      [`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md)
      in each session, and two processes appending to one table can each
      commit the same version; see
      [`icebergr_append()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_append.md).

  `"glue"`

  :   AWS Glue.

- uri:

  Catalog URI. Required for `type = "rest"`, ignored otherwise.

- warehouse:

  Warehouse location. A local directory for `type = "memory"` and
  `type = "directory"`; for REST catalogs, the warehouse name or
  location the server expects.

- ...:

  Further catalog properties, passed through to `iceberg-rust` as
  name-value pairs. Use this for non-secret configuration such as
  `"s3.path-style-access"` or `"prefix"`. `TRUE` and `FALSE` are sent as
  `"true"` and `"false"`, and a number is written out in full rather
  than in scientific notation. A property `iceberg-rust` does not know
  is ignored without a word, so check the spelling against its
  documentation.

- storage:

  Storage backend. `"auto"` follows each file's location, so a table on
  a local path is read from disk and one in `s3://`, `gs://` or
  `abfss://` from that object store, whatever the catalog. `"local"`
  forces the local filesystem and `"s3"` forces S3 for every path.
  Object storage needs a build with that backend: the r-universe
  binaries have S3, Google Cloud Storage and Azure; see
  [`icebergr_spec_support()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_spec_support.md).

- name:

  A label for the connection, used in error messages.

## Value

An `icebergr_catalog` object. It remembers how it was made, minus any
credential, so a catalog or table handle restored with
[`readRDS()`](https://rdrr.io/r/base/readRDS.html) or sent to a parallel
worker reconnects on first use, reading credentials from that session's
environment.

## Credentials

Credentials are read from environment variables, never from arguments:

- `ICEBERGR_REST_TOKEN`:

  Bearer token for a REST catalog. Such a token often expires after an
  hour or so, and icebergr cannot renew it.

- `ICEBERGR_REST_CREDENTIAL`:

  OAuth2 client credential, `client-id:secret`. icebergr exchanges it
  for tokens and renews them, so a session can go on for as long as it
  likes. `ICEBERGR_REST_TOKEN` wins if both are set.

- `ICEBERGR_REST_OAUTH2_SERVER_URI`:

  OAuth2 token endpoint, if it is not the catalog's own.

- `ICEBERGR_REST_SCOPE`:

  OAuth2 scope.

- `ICEBERGR_S3_ACCESS_KEY_ID`, `ICEBERGR_S3_SECRET_ACCESS_KEY`,
  `ICEBERGR_S3_SESSION_TOKEN`:

  S3 credentials. `ICEBERGR_S3_REGION` and `ICEBERGR_S3_ENDPOINT` set
  the region and a non-AWS endpoint.

- `ICEBERGR_GCS_CREDENTIALS_JSON`, `ICEBERGR_GCS_TOKEN`,
  `ICEBERGR_GCS_PROJECT_ID`:

  Google Cloud Storage credentials.

- `ICEBERGR_ADLS_ACCOUNT_NAME`, `ICEBERGR_ADLS_ACCOUNT_KEY`,
  `ICEBERGR_ADLS_SAS_TOKEN`, `ICEBERGR_ADLS_CONNECTION_STRING`,
  `ICEBERGR_ADLS_CLIENT_SECRET`:

  Azure Data Lake Storage credentials. The connection string stands for
  the first three.

The standard `AWS_*` variables are a fallback for the `ICEBERGR_S3_*`
ones, but only for a connection that addresses object storage:
`storage = "s3"`, `type = "glue"`, or an `s3://` `warehouse`. They are
*not* forwarded to a catalog that has no object storage in sight,
because a third-party REST catalog controls each table's `location` and
may answer with its own `s3.endpoint`, at which point ambient keys would
sign requests to a host it chose. Set `storage = "s3"` if a REST catalog
identified by name needs them.

A credential is never sent over an unencrypted connection. An `http://`
address in any property, `uri` and `s3.endpoint` among them, is an error
whenever a credential property is populated, and so is one that the
server's configuration names later. An `Authorization`,
`Proxy-Authorization`, `Cookie` or `X-Api-Key` header passed as a
`header.` property counts as a credential. A loopback address is exempt,
since developing against a local catalog is ordinary, and
`ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true` overrides the check. A
redirect is followed only on the same scheme, host and port.

Catalog properties are never printed, logged or included in error
messages, and an address with `user:password@` in it is refused, because
the address is saved with the catalog. A credential property passed
through `...` anyway is accepted but warned about, since a script is the
one place it should not be.

## Slow connections and lost answers

A request to object storage has 30 seconds, and files are sent in pieces
of 8 MiB. For a connection that sends less than 300 kB per second, pass
`` `opendal.io-timeout-ms` `` with more milliseconds, and see
[icebergr_errors](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md)
for what happens when the answer to a change is lost.

## Examples

``` r
# A local warehouse needs no catalog server and no credentials.
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
catalog
#> <icebergr_catalog>
#>   type:      directory
#>   name:      icebergr
#>   warehouse: /tmp/RtmpDrhVbU/warehouse29eb55d2fc09

if (FALSE) { # \dontrun{
# A REST catalog. The token comes from the environment, not from here.
Sys.setenv(ICEBERGR_REST_TOKEN = "...")
catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
} # }
```
