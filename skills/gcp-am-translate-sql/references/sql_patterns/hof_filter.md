---
pattern_id: "PAT-DBX-BQ-HOF-001"
title: "Databricks Higher-Order Functions: filter() and Lambda Expressions to BigQuery"
source_dialect: "Databricks Spark SQL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "filter(expr: ARRAY<T>, func: T -> BOOLEAN): ARRAY<T>"
  - "filter(expr: ARRAY<T>, func: (T, INT) -> BOOLEAN): ARRAY<T>"
triggers:
  - "filter("
  - "FILTER("
covers: "filter() only. transform(), aggregate(), exists(), forall() and zip_with() are NOT covered by this card."
complexity: "MEDIUM"
---

# Higher-order functions: `filter` and lambda expressions

BigQuery GoogleSQL has no lambda syntax (`x -> ...`) and no `filter()` array
function. Rewrite every array `filter()` call as a correlated `ARRAY(SELECT ...
FROM UNNEST(...))` subquery.

This card covers `filter()` only. Databricks' other higher-order functions
(`transform()`, `aggregate()`, `exists()`, `forall()`, `zip_with()`) need
different BigQuery constructs, and the templates below do not generalize to
them. Do not derive a rewrite for those functions from this card.

The aggregate `FILTER` clause is a different construct. `COUNT(*) FILTER (WHERE
cond)` is an aggregate modifier, not the array function, and BigQuery rejects
it. Never apply the `UNNEST` template to it. Rewrite it as `COUNTIF(cond)`, or
as `AGG(IF(cond, expr, NULL))` for other aggregates.

## Rewrite templates

### One-argument filter

```sql
-- Databricks Spark SQL:
filter(<arr_expr>, <x> -> <predicate>)

-- BigQuery GoogleSQL:
IF(<arr_expr> IS NULL, NULL, ARRAY(
  SELECT _elem
  FROM UNNEST(<arr_expr>) AS _elem WITH OFFSET _off
  WHERE <predicate_with__elem_substituted>
  ORDER BY _off
))
```

### Two-argument indexed filter

```sql
-- Databricks Spark SQL:
filter(<arr_expr>, (<x>, <i>) -> <predicate>)

-- BigQuery GoogleSQL:
IF(<arr_expr> IS NULL, NULL, ARRAY(
  SELECT _elem
  FROM UNNEST(<arr_expr>) AS _elem WITH OFFSET _off
  WHERE <predicate_with__elem_and__off_substituted>
  ORDER BY _off
))
```

## Edge cases the templates handle

Each case below lists what Databricks does, what goes wrong with a naive
`ARRAY(SELECT ... FROM UNNEST(...))` rewrite, and which part of the template
fixes it. Keep every part of the template when translating.

1.  NULL input array. Databricks returns `NULL`. A naive rewrite returns `[]`,
    because `UNNEST(NULL)` yields zero rows and `ARRAY(...)` wraps them into an
    empty array. That silently turns missing data into empty arrays, which
    breaks `WHERE arr IS NULL` checks and inflates `COUNT(arr)`. The
    `IF(<arr_expr> IS NULL, NULL, ...)` guard preserves `NULL`.

2.  Empty input array. Databricks returns `[]`, and so does the template: `arr
    IS NULL` is false, and unnesting `[]` yields zero rows that `ARRAY(...)`
    wraps into `[]`. No extra handling is needed.

3.  NULL elements and three-valued logic. Databricks drops elements where the
    predicate is `FALSE` or `NULL`, and a `WHERE` clause in BigQuery does the
    same, so the semantics match. BigQuery also rejects arrays that contain NULL
    elements (`Array cannot have a null element`); a predicate that drops NULL
    elements keeps the output array valid.

4.  Variable shadowing. In Databricks the lambda variable `x` binds to the array
    element, and `t.x` binds to the outer column. A naive rewrite such as
    `UNNEST(t.arr) AS x WHERE x > t.x` can produce ambiguous identifier errors
    or compare the element to itself. Always alias the element as `_elem` and
    the offset as `_off`, so they cannot collide with outer query or table
    column names: `UNNEST(t.arr) AS _elem WITH OFFSET _off WHERE _elem > t.x`.

5.  Arrays of structs. Databricks returns `ARRAY<STRUCT<...>>` with the same
    field names, and the lambda reads fields as `x.field`. A naive
    `ARRAY(SELECT * FROM UNNEST(arr))` fails to compile with "ARRAY subquery
    cannot have more than one column unless SELECT AS STRUCT is used". Select
    the element itself with `SELECT _elem FROM UNNEST(arr) AS _elem`, which
    keeps the struct intact. Never use `SELECT *`, and never use `SELECT AS
    STRUCT *` on primitive arrays, because it wraps each scalar into a
    single-field struct.

6.  Index argument and element order. In Databricks `i` is a 0-based integer and
    element order is preserved. `UNNEST` without `ORDER BY` does not guarantee
    row order, so the template always adds `WITH OFFSET _off ... ORDER BY _off`.
    `_off` is also 0-based and replaces `i` directly in the predicate.

## Operator and quoting rules

BigQuery GoogleSQL does not support the `%` modulo operator. A Spark predicate
such as `i % 2 = 0` fails to compile with "Syntax error: Expected end of input
but got '%'". Rewrite it as `MOD(_off, 2) = 0`.

When the predicate references a 3-level table name and the GCP project ID
contains hyphens, enclose the whole reference in backticks, for example ``
`my-project.silver.orders` ``.

## Examples

### Primitive array filter

```sql
-- Databricks:
SELECT filter(numbers, x -> x > 0) AS positive_numbers FROM t;

-- BigQuery:
SELECT
  IF(numbers IS NULL, NULL, ARRAY(
    SELECT _elem
    FROM UNNEST(numbers) AS _elem WITH OFFSET _off
    WHERE _elem > 0
    ORDER BY _off
  )) AS positive_numbers
FROM t;
```

### Indexed filter

```sql
-- Databricks:
SELECT filter(events, (x, i) -> i % 2 = 0) AS even_events FROM t;

-- BigQuery:
SELECT
  IF(events IS NULL, NULL, ARRAY(
    SELECT _elem
    FROM UNNEST(events) AS _elem WITH OFFSET _off
    WHERE MOD(_off, 2) = 0
    ORDER BY _off
  )) AS even_events
FROM t;
```

### Array of structs filter

```sql
-- Databricks:
SELECT filter(orders, o -> o.amount > 100.0) AS high_value_orders FROM t;

-- BigQuery:
SELECT
  IF(orders IS NULL, NULL, ARRAY(
    SELECT _elem
    FROM UNNEST(orders) AS _elem WITH OFFSET _off
    WHERE _elem.amount > 100.0
    ORDER BY _off
  )) AS high_value_orders
FROM t;
```
