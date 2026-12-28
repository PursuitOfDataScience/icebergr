# Set and remove namespace properties

Set and remove namespace properties

## Usage

``` r
icebergr_update_namespace(catalog, namespace, set = NULL, unset = NULL)
```

## Arguments

- catalog:

  An `icebergr_catalog` from
  [`icebergr_catalog()`](https://pursuitofdatascience.github.io/icebergr/reference/icebergr_catalog.md).

- namespace:

  The namespace. Accepts `"db"`, `"a.b"` or `c("a", "b")`.

- set:

  A named character vector of properties to set.

- unset:

  A character vector of property names to remove.

## Value

`catalog`, invisibly.

## Examples

``` r
warehouse <- tempfile("warehouse")
dir.create(warehouse)
catalog <- icebergr_catalog("memory", warehouse = warehouse)
icebergr_create_namespace(catalog, "db", properties = c(owner = "analytics"))
icebergr_update_namespace(catalog, "db", set = c(team = "data"), unset = "owner")
icebergr_namespace_properties(catalog, "db")
#> # A tibble: 1 × 2
#>   name  value
#>   <chr> <chr>
#> 1 team  data 
```
