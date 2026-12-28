# Create a namespace

Create a namespace

## Usage

``` r
icebergr_create_namespace(catalog, namespace, properties = NULL)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- namespace:

  The namespace to create: `"db"`, or `"a.b"` or `c("a", "b")` for `b`
  in `a`. A name that has a dot in it is one of a vector of several, or
  stands in [`I()`](https://rdrr.io/r/base/AsIs.html): `I("a.b")`.

- properties:

  Optional named character vector of namespace properties, such as
  `c(owner = "analytics")`. A `directory` catalog stores none.

## Value

`catalog`, invisibly.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
icebergr_list_namespaces(catalog)
#> [1] "db"
icebergr_namespace_properties(catalog, "db")
#> # A tibble: 1 × 2
#>   name  value    
#>   <chr> <chr>    
#> 1 owner analytics
```
