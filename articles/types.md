# Types: The R, Arrow and Iceberg Correspondence

Data crosses between R and Iceberg over the Arrow C stream interface
(The Apache Software Foundation 2026b): `iceberg-rust` writes Arrow
arrays, `nanoarrow` (Dunnington and Arrow 2026) reads the same memory,
and nothing is serialised in between. Two type systems still have to be
reconciled at each end, and this vignette is about where that
reconciliation is exact and where it is not.

``` r

warehouse <- file.path(tempdir(), "icebergr-types")
dir.create(warehouse, showWarnings = FALSE)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "t")
```

### What survives unchanged

``` r

plain <- data.frame(
  i = 1L,
  d = 1.5,
  s = "text",
  b = TRUE,
  day = as.Date("2026-07-01"),
  ts = as.POSIXct("2026-07-01 09:00:00", tz = "UTC")
)

tbl <- icebergr_create_table(catalog, "t.plain", plain)
icebergr_schema(tbl)[, c("name", "type")]
#> # A tibble: 6 × 2
#>   name  type       
#>   <chr> <chr>      
#> 1 i     int        
#> 2 d     double     
#> 3 s     string     
#> 4 b     boolean    
#> 5 day   date       
#> 6 ts    timestamptz
```

`integer`, `double`, `character`, `logical`, `Date` and `POSIXct` map
onto `int`, `double`, `string`, `boolean`, `date` and `timestamptz`, and
come back as themselves:

``` r

tbl <- icebergr_append(tbl, plain)
back <- icebergr_collect(tbl)
vapply(back, function(x) class(x)[[1]], character(1))
#>           i           d           s           b         day          ts 
#>   "integer"   "numeric" "character"   "logical"      "Date"   "POSIXct"
identical(back$s, plain$s)
#> [1] TRUE
identical(back$day, plain$day)
#> [1] TRUE
```

A `POSIXct` is normalised to UTC: the instant is preserved, to the
microsecond, the printed time zone is not. That is Iceberg’s
`timestamptz` semantics, not a lossy conversion. A `POSIXlt`, which a
tibble keeps as it is, is written as the same instant.

`NA` is a missing value in the table, and `NaN` is not. Both come back
as they were:

``` r

gaps <- icebergr_write(catalog, "t.gaps", data.frame(x = c(1.5, NaN, NA)))
icebergr_collect(gaps)$x
#> [1] 1.5 NaN  NA
icebergr_count(icebergr_scan(gaps, filter = is.nan(x)))
#> [1] 1
```

### What does not fit is refused

An append gives each value to the table as it is. Where the column’s
type cannot hold it, the append is refused before anything is written,
and the error names the value:

``` r

counts <- icebergr_write(catalog, "t.counts", data.frame(n = 1:3))
icebergr_append(counts, data.frame(n = c(4, 5.5)))
#> Error in `icebergr_append()`:
#> ! Column "n" is int in the table, which cannot hold 5.5 exactly (row 2).
#> ℹ Round or convert the values first, or give `cast = "lossy"` to have what does not fit cut off.
```

A whole number is one whatever R calls it, so `data.frame(n = c(4, 5))`
goes in. `cast = "lossy"` accepts the rest too, cut off or rounded to
what the type holds:

``` r

counts <- icebergr_append(counts, data.frame(n = c(4, 5.5)), cast = "lossy")
icebergr_collect(counts)$n
#> [1] 1 2 3 4 5
```

### Types R has no word for

Some Iceberg types have no R equivalent, so a data frame cannot imply
them. `types` in
[`icebergr_create_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_create_table.md)
names them, and the R side takes the natural representation:

| Iceberg | R, writing | R, reading |
|:---|:---|:---|
| `uuid` | character | character, canonical lower case |
| `decimal(P, S)` | character or double | double, or exact character |
| `fixed[L]`, `binary` | `blob` | `blob` |
| `time` | `hms` | `hms` |
| `float` | double, rounded to the nearest `float` | double |

``` r

exact <- icebergr_create_table(
  catalog, "t.exact",
  data.frame(id = character(), amount = character()),
  types = c(id = "uuid", amount = "decimal(38, 2)")
)
exact <- icebergr_append(exact, data.frame(
  id = "F79C3E09-677C-4BBD-A479-3F349CB785E7",
  amount = "12345678901234567890.12"
))
icebergr_collect(exact, decimal = "character")
#> # A tibble: 1 × 2
#>   id                                   amount                 
#>   <chr>                                <chr>                  
#> 1 f79c3e09-677c-4bbd-a479-3f349cb785e7 12345678901234567890.12
```

A uuid is parsed when written, so a malformed one refuses the append and
names its row, and it reads back in canonical form. A decimal reads as a
double by default, which holds about 15 significant digits; the first
time that rounds a column in a session, a message says so, and
`decimal = "character"` (or `options(icebergr.decimal = "character")`)
returns it exactly.

``` r

bytes <- icebergr_create_table(
  catalog, "t.bytes",
  tibble::tibble(hash = blob::blob(), at = hms::hms()),
  types = c(hash = "fixed[4]")
)
bytes <- icebergr_append(bytes, tibble::tibble(
  hash = blob::as_blob(list(as.raw(c(1, 2, 3, 4)))),
  at = hms::hms(hours = 9, minutes = 30)
))
icebergr_collect(bytes)
#> # A tibble: 1 × 2
#>        hash at    
#>      <blob> <time>
#> 1 <raw 4 B> 09:30
```

A raw vector is a filter value for a `fixed` or `binary` column
(`filter = hash == !!as.raw(1:4)`). A `difftime` that is not an `hms` is
a duration, which Iceberg has no type for, and is refused with that
explanation.

### The four that need care

#### `factor` comes back as `character`

``` r

fac_tbl <- icebergr_create_table(
  catalog, "t.fac",
  data.frame(g = factor("a", levels = c("a", "b")))
)
fac_tbl <- icebergr_append(fac_tbl, data.frame(g = factor(c("a", "b", "a"))))
str(icebergr_collect(fac_tbl)$g)
#>  chr [1:3] "a" "b" "a"
```

Iceberg has no dictionary type, so the levels, and the order of an
ordered factor, have nowhere to live. Restore them in R with
[`factor()`](https://rdrr.io/r/base/factor.html) and your own level
order. That is the honest outcome, because a round trip that invented a
level order would be worse.

#### `long` needs `bit64`

Iceberg’s `long` is 64-bit. An R double holds 53 bits of mantissa, so a
value past $`2^{53}`$ cannot survive as a `numeric`. With `bit64`
installed it comes back exact, at any depth: in a `struct`, a `list` or
a `map`.

``` r

big <- bit64::as.integer64("9007199254740993") # 2^53 + 1
long_tbl <- icebergr_create_table(catalog, "t.long", data.frame(n = big))
long_tbl <- icebergr_append(long_tbl, data.frame(n = big))

got <- icebergr_collect(long_tbl)$n
class(got)
#> [1] "integer64"
as.character(got)
#> [1] "9007199254740993"
```

``` r

identical(as.character(got), "9007199254740993")
#> [1] TRUE
```

Without `bit64`, Arrow’s `int64` narrows to a `double` and that value
reads back as 9007199254740992. The package does not error on this,
since it is Arrow’s documented fallback, so if you handle 64-bit keys,
put `bit64` in your own `Imports`.

#### `timestamp_ns` loses sub-microsecond precision

A nanosecond timestamp, a format version 3 type, is written, read and
filtered like any other, but a `POSIXct` is a double of *seconds*, so
the bottom digits cannot be represented. `nanoarrow` warns on every such
read: the warning triggers on the nanosecond count exceeding $`2^{53}`$,
which any present-day instant does, so it appears even when nothing was
actually lost. An Arrow stream has every digit, in and out.

#### Snapshot ids are `character`

Not a column type, but the same arithmetic. See
[`vignette("time-travel")`](https://pursuitofdatascience.github.io/icebergr/articles/time-travel.md).

### Nested types

`struct` arrives as a data frame column, which is the natural R shape
for it:

``` r

nested <- data.frame(id = 1L)
nested$geo <- data.frame(lat = 41.79, lon = -87.6)

nest_tbl <- icebergr_create_table(catalog, "t.nested", nested)
icebergr_schema(nest_tbl)[, c("name", "type")]
#> # A tibble: 2 × 2
#>   name  type                            
#>   <chr> <chr>                           
#> 1 id    int                             
#> 2 geo   struct<lat: double, lon: double>
```

``` r

nest_tbl <- icebergr_append(nest_tbl, nested)
got <- icebergr_collect(nest_tbl)
class(got$geo)
#> [1] "data.frame"
got$geo$lat
#> [1] 41.79
```

A `list` column holds one vector for each row, or `NULL`, all of one
type, and comes back as a
[`vctrs::list_of`](https://vctrs.r-lib.org/reference/list_of.html):

``` r

films <- data.frame(id = 1:3)
films$tags <- list(c("a", "b"), character(), NULL)

films_tbl <- icebergr_write(catalog, "t.films", films)
icebergr_schema(films_tbl)[, c("name", "type")]
#> # A tibble: 2 × 2
#>   name  type        
#>   <chr> <chr>       
#> 1 id    int         
#> 2 tags  list<string>
icebergr_collect(films_tbl)$tags
#> <list_of<character>[3]>
#> [[1]]
#> [1] "a" "b"
#> 
#> [[2]]
#> character(0)
#> 
#> [[3]]
#> NULL
```

The type is found from the values, so a list of nothing but `NULL` has
none. Say what it would hold:
`vctrs::list_of(NULL, .ptype = character())`.

That nesting survives a columnar layout at all because of Dremel’s
repetition and definition levels (Melnik et al. 2010), which is how
Parquet stores a repeated or optional field one column at a time.

A filter can name a field of a struct as R does, and Iceberg skips files
for it. A field is not read without the others of its column, so
`select` takes the whole struct:

``` r

icebergr_collect(icebergr_scan(nest_tbl, filter = geo$lat > 41, select = "geo"))
#> # A tibble: 1 × 1
#>   geo$lat  $lon
#>     <dbl> <dbl>
#> 1    41.8 -87.6
```

A `map` is a list of data frames in R, one for each row, with the
columns `key` and `value`. A data frame cannot say that a list column is
a map, so create the table from an Arrow schema. Keys are never missing:

``` r

library(nanoarrow)
scores <- icebergr_create_table(catalog, "t.scores", na_struct(list(
  id = na_int32(),
  score = na_map(na_string(nullable = FALSE), na_double())
)))

two <- data.frame(id = 1:2)
two$score <- list(
  data.frame(key = c("maths", "art"), value = c(9.5, 7)),
  data.frame(key = "art", value = 8)
)
scores <- icebergr_append(scores, two)
icebergr_collect(scores)$score[[1]]
#>     key value
#> 1 maths   9.5
#> 2   art   7.0
```

### The types of format version 3

Version 3 of the format has types for what the others cannot say. A
table takes them if it is made with `format_version = 3`, or after
`icebergr_upgrade_format(tbl, 3)`.

#### Values of any shape

A `variant` column is for data in which each row looks different, such
as what an event has to tell. In R it is JSON text, both ways:

``` r

events <- data.frame(id = 1:3, told = c('{"page": "home", "ms": 12}', '[1, 2.5, "x"]', NA))
events_tbl <- icebergr_write(catalog, "t.events", events,
  types = c(told = "variant"), format_version = 3
)
icebergr_collect(events_tbl)$told
#> [1] "{\"ms\":12,\"page\":\"home\"}" "[1,2.5,\"x\"]"                
#> [3] NA
```

`jsonlite::toJSON(x, auto_unbox = TRUE)` makes such text of a value in
R, and
[`jsonlite::fromJSON()`](https://rdrr.io/pkg/jsonlite/man/fromJSON.html)
a value of the text. In the table it is no text: engines find a field in
it without reading the rest, and
[`icebergr_to_duckdb()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_to_duckdb.md)
hands it to DuckDB as its own `VARIANT`.

A variant can hold more than JSON has words for. A date, a time or bytes
that another engine wrote arrive as text in quotes, and so do `NaN` and
infinite numbers. A number that is neither a 64-bit integer nor exactly
a double is kept to its last digit, up to 38 of them.

#### Places

A `geometry` or `geography` column has points, lines and areas, as
well-known binary. The type names their coordinates,
`geometry(OGC:CRS84)` for longitude and latitude if it says nothing
else. In R such a column is a `blob`, which sf and wk turn into their
own:

``` r

places <- icebergr_write(catalog, "t.places",
  tibble::tibble(name = cities$name, place = blob::as_blob(unclass(sf::st_as_binary(cities$geometry)))),
  types = c(place = "geometry"), format_version = 3
)
got <- icebergr_collect(places)
sf::st_sf(name = got$name, geometry = sf::st_as_sfc(got$place, crs = "OGC:CRS84"))
wk::wkb(unclass(got$place), crs = "OGC:CRS84")
```

Iceberg believes what a type says about coordinates, so transform them
first where yours are others: `sf::st_transform(cities, "OGC:CRS84")`.

#### A column without values

`unknown` is for a column that is known by name only. It is `NA` in
every row until `types` gives it a type:

``` r

later <- icebergr_write(catalog, "t.later", data.frame(id = 1:2, score = NA),
  types = c(score = "unknown"), format_version = 3
)
later <- icebergr_update_schema(later, types = c(score = "double"))
later <- icebergr_append(later, data.frame(id = 3L, score = 9.5))
icebergr_collect(later)$score
#> [1]  NA  NA 9.5
```

### Reading the schema rather than guessing it

[`icebergr_schema()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_schema.md)
reports Iceberg’s own types, with the field ids that make schema
evolution possible in the format:

``` r

icebergr_schema(nest_tbl)
#> # A tibble: 2 × 8
#>   field_id name  type    required identifier doc   initial_default write_default
#>      <int> <chr> <chr>   <lgl>    <lgl>      <chr> <chr>           <chr>        
#> 1        1 id    int     FALSE    FALSE      NA    NA              NA           
#> 2        2 geo   struct… FALSE    FALSE      NA    NA              NA
```

Field ids, not names, are what a manifest refers to. That is why Iceberg
can rename a column without rewriting data, and why the Hive convention
could not (The Apache Software Foundation 2026a; Thusoo et al. 2009).

### Why the bridge is an Arrow bridge

Handing R a pointer to Arrow memory that Rust allocated, with no copy
and no serialisation, is the concrete benefit of the composable-systems
design (Pedreira et al. 2023): the interchange format is the contract,
so neither side needs to know the other’s internals. The R half is
`nanoarrow` (Dunnington and Arrow 2026); the binding itself is `extendr`
(The extendr authors 2026); and the type correspondence above is the
whole of what this package has to get right at the boundary.

## References

Dunnington, Dewey, and Apache Arrow. 2026. *Nanoarrow: Interface to the
’Nanoarrow’ ’c’ Library*.
<https://arrow.apache.org/nanoarrow/latest/r/>.

Melnik, Sergey, Andrey Gubarev, Jing Jing Long, et al. 2010. “Dremel:
Interactive Analysis of Web-Scale Datasets.” *Proceedings of the VLDB
Endowment* 3 (1-2): 330–39. <https://doi.org/10.14778/1920841.1920886>.

Pedreira, Pedro, Orri Erling, Konstantinos Karanasos, et al. 2023. “The
Composable Data Management System Manifesto.” *Proceedings of the VLDB
Endowment* 16 (10): 2679–85. <https://doi.org/10.14778/3603581.3603604>.

The Apache Software Foundation. 2026a. *Apache Iceberg Table Spec*.
Apache Iceberg documentation. <https://iceberg.apache.org/spec/>.

The Apache Software Foundation. 2026b. *The Arrow C Data Interface and C
Stream Interface*. Apache Arrow documentation.
<https://arrow.apache.org/docs/format/CDataInterface.html>.

The extendr authors. 2026. *Extendr: A Safe and User-Friendly R
Extension Interface Using Rust*. <https://extendr.rs/>.

Thusoo, Ashish, Joydeep Sen Sarma, Namit Jain, et al. 2009. “Hive: A
Warehousing Solution over a Map-Reduce Framework.” *Proceedings of the
VLDB Endowment* 2 (2): 1626–29.
<https://doi.org/10.14778/1687553.1687609>.
