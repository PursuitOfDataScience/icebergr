# Catalog configuration

Connection recipes for the catalogs `icebergr` supports, how credentials
are handled, and what to do when a connection does not work. Code in
this vignette is shown but not run.

``` r

library(icebergr)
```

### Credentials are never arguments

`icebergr` reads credentials from environment variables and provides no
argument to pass one. This is deliberate. A token passed as an argument
ends up in the script that called it, in `.Rhistory`, in any knitr cache
of the chunk that ran it, and in the
[`traceback()`](https://rdrr.io/r/base/traceback.html) of any error
raised nearby.

| Variable | Iceberg property | Used for |
|----|----|----|
| `ICEBERGR_REST_TOKEN` | `token` | Bearer token for a REST catalog |
| `ICEBERGR_REST_CREDENTIAL` | `credential` | OAuth2 client credential |
| `ICEBERGR_REST_OAUTH2_SERVER_URI` | `oauth2-server-uri` | OAuth2 token endpoint |
| `ICEBERGR_REST_SCOPE` | `scope` | OAuth2 scope |
| `ICEBERGR_S3_ACCESS_KEY_ID` | `s3.access-key-id` | Object storage access key |
| `ICEBERGR_S3_SECRET_ACCESS_KEY` | `s3.secret-access-key` | Object storage secret |
| `ICEBERGR_S3_SESSION_TOKEN` | `s3.session-token` | Temporary session token |
| `ICEBERGR_S3_REGION` | `s3.region` | Object storage region |
| `ICEBERGR_S3_ENDPOINT` | `s3.endpoint` | Custom or S3-compatible endpoint |

An environment that is already set up for AWS, Google Cloud or Azure
works without further setup: where neither the catalog nor you give a
key to the storage, `icebergr` looks where the tools of these companies
look, such as in `AWS_ACCESS_KEY_ID`, `AWS_PROFILE` or the account that
`gcloud` is signed in with. What it finds there goes **only to Amazon,
Google and Microsoft**. A catalog decides where its tables are, and can
name a server of its own. To use your key there too, name that address
yourself, in `ICEBERGR_S3_ENDPOINT`.

Nothing goes out unencrypted, either. Whenever any credential property
is populated, an `http://` `uri` or OAuth2 endpoint is an error rather
than a request carrying `Authorization: Bearer …` in the clear. A
loopback address is exempt, since developing against a catalog on your
own machine is ordinary, and `ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true`
overrides the check for the case where you know the network is trusted.

Set them outside your scripts: in `~/.Renviron`, in your shell profile,
or from your platform’s secret manager.

    # ~/.Renviron
    ICEBERGR_REST_TOKEN=eyJhbGciOi...
    ICEBERGR_S3_REGION=us-east-1

Two guarantees worth relying on:

- [`print()`](https://rdrr.io/r/base/print.html) on a catalog never
  shows its properties.
- Errors raised while connecting list property *keys* only, never
  values.

You can still pass a credential through `...` if you must, but
`icebergr` warns when you do, because it is nearly always a mistake.

### Iceberg REST catalog

The common case: Polaris, Lakekeeper, Nessie, Unity Catalog, AWS Glue,
or a REST catalog of your own.
[`?icebergr_first_connection`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
has the address of each product, what to ask whoever runs it, and what
to do about a company’s certificates and proxies.

``` r

Sys.setenv(ICEBERGR_REST_TOKEN = "...") # better: set this in ~/.Renviron

catalog <- icebergr_catalog(
  "rest",
  uri = "https://catalog.example.com/api/catalog",
  warehouse = "analytics"
)

icebergr_list_namespaces(catalog)
icebergr_list_tables(catalog, "analytics")
```

`warehouse` is whatever the server expects to identify the warehouse,
often a name rather than a path.

#### With OAuth2 client credentials

``` r

Sys.setenv(
  ICEBERGR_REST_CREDENTIAL = "client_id:client_secret",
  ICEBERGR_REST_OAUTH2_SERVER_URI = "https://auth.example.com/oauth/token",
  ICEBERGR_REST_SCOPE = "catalog"
)

catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
```

`icebergr` exchanges the credential for a token and asks for the next
one before the last one ends, so a session can go on for as long as it
likes. A token of your own in `ICEBERGR_REST_TOKEN` cannot be renewed
that way.

#### AWS Glue and S3 Tables

Both have a REST catalog at an address of AWS’s. Requests to it are
signed with your AWS key, which is found as the AWS command line finds
it, so there is nothing else to set:

``` r

# Glue, with the number of the AWS account
catalog <- icebergr_catalog(
  "rest",
  uri = "https://glue.us-east-1.amazonaws.com/iceberg",
  warehouse = "123456789012"
)

# S3 Tables, with the ARN of the table bucket
catalog <- icebergr_catalog(
  "rest",
  uri = "https://s3tables.us-east-1.amazonaws.com/iceberg",
  warehouse = "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics"
)
```

Signing takes the `s3` feature, which the r-universe binaries have. For
somebody else’s catalog behind AWS’s API gateway, ask for it:

``` r

catalog <- icebergr_catalog(
  "rest",
  uri = "https://abc123.execute-api.us-east-1.amazonaws.com/iceberg",
  `rest.sigv4-enabled` = TRUE
)
```

#### Keys to the storage

Most catalogs hand out keys to the storage, each for one table and for
an hour or so. `icebergr` asks for them by itself and renews them while
it reads or writes, so a REST catalog usually needs nothing more than
its `uri`, its `warehouse` and your token. If you set a key of your own,
such as `ICEBERGR_S3_ACCESS_KEY_ID`, it uses that one and does not ask.

A catalog can also give an account only a part of a table: some of the
rows, or columns that are masked. `icebergr` cannot apply such a rule
yet, so it refuses to read the table instead of showing what the account
may not see. The error has the class `icebergr_restricted`.

#### Extra, non-secret properties

Anything `iceberg-rust` accepts can be passed through `...`. Its REST
client reads a URL `prefix`, OAuth2’s `audience` and `resource`, and
sends each `header.<name>` property as an HTTP header:

``` r

catalog <- icebergr_catalog(
  "rest",
  uri = "https://catalog.example.com",
  prefix = "analytics",
  `header.x-goog-user-project` = "my-project"
)
```

A property it does not know is ignored without a word, so check the
spelling.

Storage follows each table’s location (`storage = "auto"`, the default):
a table whose files are on a local or mounted path is read from disk,
and one in object storage from that store.

### Object storage

Tables in S3, Google Cloud Storage and Azure Data Lake Storage need an
object storage backend compiled into the package. The **r-universe
binaries have all three**, for Windows, macOS and Linux, with no Rust
toolchain needed:

``` r

install.packages("icebergr", repos = c(
  "https://pursuitofdatascience.r-universe.dev",
  "https://cloud.r-project.org"
))
```

The CRAN package is built without them, because each pulls in a large
dependency tree that does not fit CRAN’s size budget for vendored
sources. From source, choose them with `ICEBERGR_CARGO_FEATURES` (`s3`,
`gcs`, `azure`, `glue`); that build needs network access:

``` sh
ICEBERGR_CARGO_FEATURES=s3,gcs,azure R CMD INSTALL --preclean .
```

Check what your build has:

``` r

icebergr_spec_support()$storage
```

A table in a store your build lacks fails at the first file it needs,
with a message naming the location and the build that has it.

The keys below are for a catalog that hands out none, and for a computer
on which the tools of AWS, Google or Azure are not signed in.

#### S3

``` r

Sys.setenv(
  ICEBERGR_S3_ACCESS_KEY_ID = "...",
  ICEBERGR_S3_SECRET_ACCESS_KEY = "...",
  ICEBERGR_S3_REGION = "us-east-1"
)

catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
```

#### Google Cloud Storage and Azure

``` r

Sys.setenv(ICEBERGR_GCS_CREDENTIALS_JSON = "...") # or ICEBERGR_GCS_TOKEN
Sys.setenv(
  ICEBERGR_ADLS_ACCOUNT_NAME = "myaccount",
  ICEBERGR_ADLS_ACCOUNT_KEY = "..." # or ICEBERGR_ADLS_SAS_TOKEN
)
catalog <- icebergr_catalog("rest", uri = "https://catalog.example.com")
```

#### S3-compatible storage (MinIO, R2, Ceph)

``` r

Sys.setenv(
  ICEBERGR_S3_ENDPOINT = "https://minio.internal:9000",
  ICEBERGR_S3_ACCESS_KEY_ID = "...",
  ICEBERGR_S3_SECRET_ACCESS_KEY = "..."
)

catalog <- icebergr_catalog(
  "rest",
  uri = "https://catalog.internal/api/catalog",
  `s3.path-style-access` = TRUE
)
```

Most S3-compatible services need path-style access.

### AWS Glue through its own API

`type = "rest"` reaches Glue as well, with less to install; see above.
`type = "glue"` uses the API that older Glue clients use. It needs the
`glue` Cargo feature, which implies `s3`:

``` sh
ICEBERGR_CARGO_FEATURES=glue R CMD INSTALL --preclean .
```

``` r

catalog <- icebergr_catalog(
  "glue",
  warehouse = "s3://my-bucket/warehouse",
  region_name = "us-east-1"
)

icebergr_list_namespaces(catalog)
```

Glue uses the AWS SDK’s own credential chain, so instance roles, IRSA,
SSO profiles and `AWS_PROFILE` all work as they do elsewhere.
`region_name` is the property the Glue client reads for its region;
without it, the SDK’s usual sources decide, such as `AWS_REGION` or the
profile.

If the feature is not compiled in, the error says so and how to get it,
rather than failing at link time.

### Local warehouses

For local files, a warehouse on a mounted or shared filesystem, or an
HPC cluster’s project space, use a `directory` catalog. It needs no
server and no credentials, and keeps no registry: the warehouse
directory *is* the catalog.

``` r

catalog <- icebergr_catalog("directory", warehouse = "/data/warehouse")

icebergr_create_namespace(catalog, "db")
tbl <- icebergr_write(catalog, "db.events", data.frame(id = 1:3))
```

Next session, the same call finds the same tables:

``` r

catalog <- icebergr_catalog("directory", warehouse = "/data/warehouse")
icebergr_list_tables(catalog, "db")
tbl <- icebergr_table(catalog, "db.events")
```

It writes the layout Spark’s `HadoopCatalog` writes,
`<table>/metadata/v<N>.metadata.json` beside a `version-hint.text`, so
`duckdb`’s `iceberg_scan('/data/warehouse/db/events')` and Spark read
the same tables. It also opens tables the `memory` catalog wrote. And
because each commit is an exclusive create of the next metadata file,
several processes can write to one table at once, on a local disk, NFS
or GPFS: one wins each version and the others retry on top of it. That
is what makes it the right catalog for a Slurm array or a PSOCK cluster
writing to one table.

A table’s directory is its identity here, so `location` cannot be
chosen, dropping a table needs `purge = TRUE`, and renaming is refused,
since its metadata records every file by absolute path.

The in-process `memory` catalog is `iceberg-rust`’s, and keeps its
registry in memory. Tables on disk are re-attached each session with
[`icebergr_register_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_register_table.md),
given the table’s directory:

``` r

catalog <- icebergr_catalog("memory", warehouse = "/data/warehouse")
icebergr_create_namespace(catalog, "db")
tbl <- icebergr_register_table(catalog, "db.events", "/data/warehouse/db/events")
```

The newest metadata file is chosen by its version number. The file has
to be inside the catalog’s own warehouse. That is `confine = TRUE`, the
default, and it matters because a metadata file names absolute paths for
its `location`, its manifests and every data file, so registering one
from a shared drive or an issue attachment reads whatever its author
nominated, and with object storage compiled in can make an outbound
request from a catalog you opened offline. `confine = "strict"` looks at
those paths too: it registers a table only if its location, its
manifests and every file they name are in the warehouse. For a file you
trust, `confine = FALSE` lifts the restriction.

### Handles in saved objects and parallel workers

A catalog or table handle holds a pointer into the Rust side, which does
not survive [`saveRDS()`](https://rdrr.io/r/base/readRDS.html), a
restored `.RData` or a worker that serialises its inputs. Each handle
also remembers how it was made, minus any credential, so on first use
after that it reconnects, reading credentials from that session’s
environment. A `memory`-catalog table re-registers the metadata file it
was reading, so it reads the same snapshot; any other catalog is asked
for the table by name. A catalog given a credential through `...` stores
no recipe and says so instead.

### Performance notes

- **Push filters down.** `filter` and `select` are the difference
  between reading a table and reading the part of it you want. Confirm
  with
  [`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md).

- **`limit` is pushed down too.** Without a filter it opens only the
  files that have the first rows, and reads only the pages of them that
  do.

- **Batches fit most tables as they are.** They have 8,192 rows, or
  1,024 where rows are large. With
  [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md),
  set `batch_size` to what your function handles best.

- **Give it the cores that you have.** Files are read and decoded by 2
  threads, because a package may not take more by itself. Set another
  number before the first call, up to 64:

  ``` r

  Sys.setenv(ICEBERGR_WORKER_THREADS = "8")
  library(icebergr)
  ```

  Making R’s vectors stays the work of one thread, so what this gains
  depends on where the rows go. With 8 threads instead of 2, on 2
  million rows in 10 columns, an Arrow stream took less than half the
  time (2.2 times faster), and
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  was 1.3 times faster. On a machine that others use as well, take the
  number that you were given, for example
  `Sys.getenv("SLURM_CPUS_PER_TASK")`.

- **Parallelise with a PSOCK cluster, not with `fork`.** `icebergr`
  drives an async runtime whose worker threads do not survive `fork()`,
  and R’s
  [`parallel::mclapply()`](https://rdrr.io/r/parallel/mclapply.html)
  forks. Once you have made any `icebergr` call in the parent, a forked
  child’s calls into `icebergr` fail with an error that says so. Use
  [`parallel::makeCluster()`](https://rdrr.io/r/parallel/makeCluster.html),
  which starts fresh R processes, and open the catalog inside each
  worker:

  ``` r

  cl <- parallel::makeCluster(4)
  parallel::clusterEvalQ(cl, library(icebergr))
  parallel::parLapply(cl, shards, function(shard) {
    catalog <- icebergr_catalog("directory", warehouse = "/data/warehouse")
    tbl <- icebergr_table(catalog, "db.events")
    icebergr_collect(icebergr_scan(tbl, filter = day == shard))
  })
  ```

  A handle sent to a worker reconnects there on first use, but opening
  the catalog in the worker says what happens most plainly.

- **Reads stream.** Batches are pulled one at a time rather than
  collected up front, so memory stays bounded by batch size, not table
  size, until
  [`icebergr_collect()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_collect.md)
  materialises the result into a tibble, which is necessarily all of it.
  To process a table larger than memory, use
  [`icebergr_scan_batches()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_batches.md),
  which hands `fun` one batch at a time, or pass the scan to Arrow or
  DuckDB with
  [`nanoarrow::as_nanoarrow_array_stream()`](https://arrow.apache.org/nanoarrow/latest/r/reference/as_nanoarrow_array_stream.html).

### Troubleshooting

**`Could not connect to the REST catalog`, with a list of property
keys.** The keys tell you what the catalog was given. A missing `token`
usually means the environment variable is not visible to R: check
`Sys.getenv("ICEBERGR_REST_TOKEN")`, and remember that `~/.Renviron` is
read only at startup.

**`icebergr_catalog("glue")` succeeded but the next call failed.**
Building a Glue handle asks AWS nothing, so a wrong region or missing
credentials show at the first operation.
`icebergr_list_namespaces(catalog)` is the cheapest way to find out.

**`the server answered 401 Unauthorized`, some time into a session.**
The token in `ICEBERGR_REST_TOKEN` has expired. Set a new one, then make
the catalog again and open its tables again. With
`ICEBERGR_REST_CREDENTIAL`, `icebergr` does all of this itself.

**`Whether the change was made is not known`.** The server, or something
in front of it, stopped answering in the middle of a change, and the
table does not show it yet. Look again a little later with
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md),
and repeat the change only if it is still missing.
[`?icebergr_errors`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_errors.md)
has the details, and the classes with which a script can tell this from
an ordinary failure.

**An append to object storage ends in a timeout.** A file is sent in
pieces of 8 MiB, and each has 30 seconds to arrive. On a slower
connection, pass `` `opendal.io-timeout-ms` = 120000 `` to
[`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).
Each step of an append, which can be a row group of 128 MB, has 300
seconds as well: set `ICEBERGR_TIMEOUT_SECONDS` to more, or to `0` for
no limit.

**`404 Not Found`, or an answer that cannot be read, right at the
start.** The `uri` is the address of something else, such as the
product’s web page.
[`?icebergr_first_connection`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
has the paths that the products use.

**`invalid peer certificate`.** `icebergr` trusts the certificate
authorities that the operating system trusts, and not those that only R
has.
[`?icebergr_first_connection`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_first_connection.md)
shows how to add your company’s on Linux, and how to name a proxy.

**`failed to load signing credential`.** The catalog works and gave no
key to the storage, and there is none on this computer. Set one of the
variables above, or sign in with the tools of AWS, Google or Azure.

**`is not available in this build of icebergr`.** An optional Cargo
feature is missing. The message names the feature and gives the install
command.

**`The compiled Rust component of icebergr is not available.`** The
package loaded but its native routines did not. This is a half-finished
source install; reinstall and read the build log for cargo errors.

**Reads succeed, writes fail with a permissions error.** Iceberg commits
write both data files and new metadata. Write access to the table’s
`metadata/` prefix is required, not just to `data/`.

**A table shows fewer rows than expected.** Reading a merge-on-read
table is supported: `iceberg-rust` applies positional and equality
deletes during the scan, so rows another engine deleted will correctly
be absent. If the count still looks wrong, check whether you are reading
an older snapshot ([`print()`](https://rdrr.io/r/base/print.html) on a
table shows which one) and whether a filter is pruning more than you
meant, with
[`icebergr_scan_plan()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_scan_plan.md).

**`The rows that this is about ... have changed since the table was opened`.**
Another writer was faster, or an earlier change of your own was not
assigned: every function that changes a table returns a new handle, as
in `tbl <- icebergr_delete(tbl, ...)`.
[`icebergr_reload()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_reload.md)
has the table as it is now, and `conflict = "retry"` makes the change to
that by itself.

**`Another writer has committed version N of this table`.** Two
processes changed it through their own `memory` catalogs, which cannot
see each other. Re-register the table’s directory and make the change
again, or switch to a `directory` catalog, which commits atomically
across processes.

**`this process was forked from one that had already used icebergr`.**
The async runtime’s worker threads do not survive a `fork()`, which is
what [`parallel::mclapply()`](https://rdrr.io/r/parallel/mclapply.html)
does, so a forked child cannot complete a call once the parent has
started the runtime. It refuses at once rather than waiting forever on
threads that did not come across. Forking *before* any `icebergr` call
is fine, since each child then starts its own runtime, but once the
parent has connected, use
[`parallel::makeCluster()`](https://rdrr.io/r/parallel/makeCluster.html)
instead and open the catalog inside each worker. See *Performance notes*
above.

**`more than N partitions at once`.** An append opens one file per
partition it writes to, and a high-cardinality partition spec over
unsorted data can ask for thousands. Append in smaller pieces, or raise
`max_partitions` if that many is intended.

## References
