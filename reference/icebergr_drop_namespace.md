# Drop a namespace

Drop a namespace

## Usage

``` r
icebergr_drop_namespace(catalog, namespace)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- namespace:

  The namespace to drop. Accepts `"db"`, `"a.b"` or `c("a", "b")`.

## Value

`catalog`, invisibly.

## Details

Only an empty namespace can be dropped: drop its tables with
[`icebergr_drop_table()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_drop_table.md)
and its child namespaces first. A non-empty one is an error that names
what is still in it.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("directory", warehouse = warehouse)
icebergr_create_namespace(catalog, "scratch")
icebergr_drop_namespace(catalog, "scratch")
icebergr_list_namespaces(catalog)
#> character(0)
```
