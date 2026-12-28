# The properties of a namespace

The properties of a namespace

## Usage

``` r
icebergr_namespace_properties(catalog, namespace)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- namespace:

  The namespace. Accepts `"db"`, `"a.b"` or `c("a", "b")`.

## Value

A tibble of `name` and `value`, ordered by name.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
icebergr_namespace_properties(catalog, "db")
#> # A tibble: 1 × 2
#>   name  value    
#>   <chr> <chr>    
#> 1 owner analytics
```
