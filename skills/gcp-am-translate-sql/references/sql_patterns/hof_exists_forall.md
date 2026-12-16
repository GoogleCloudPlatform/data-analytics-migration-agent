---
pattern_id: "PAT-DBX-BQ-HOF-002"
title: "Databricks exists() and forall() with NULLs to BigQuery"
source_dialect: "Databricks Spark SQL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "exists(expr: ARRAY<T>, func: T -> BOOLEAN): BOOLEAN"
  - "forall(expr: ARRAY<T>, func: T -> BOOLEAN): BOOLEAN"
triggers:
  - "exists("
  - "EXISTS("
  - "forall("
  - "FORALL("
covers: "The array exists() and forall() higher-order functions only. The EXISTS (subquery) predicate is NOT covered: translate it as standard SQL."
complexity: "LOW"
---

# Higher-order functions: `exists` and `forall`

Use this card when `exists` or `forall` takes an array and a lambda. A plain
`EXISTS (SELECT ...)` subquery is standard SQL; translate it as usual.

Databricks uses three-valued logic. `exists` returns TRUE if the predicate is
TRUE for some element, else NULL if it is NULL for some element (for example a
NULL element), else FALSE. `forall` returns FALSE if the predicate is FALSE for
some element, else NULL if it is NULL for some element, else TRUE. A NULL array
returns NULL. `LOGICAL_OR`, `LOGICAL_AND` and `EXISTS (SELECT ... WHERE p)` drop
the NULL results and return FALSE or TRUE instead, so never use them here.

## Rewrite templates

```sql
-- Databricks Spark SQL:
exists(<arr_expr>, <x> -> <predicate>)

-- BigQuery GoogleSQL:
CASE
  WHEN <arr_expr> IS NULL THEN NULL
  WHEN (SELECT COUNTIF(<predicate_on__elem>) FROM UNNEST(<arr_expr>) AS _elem) > 0 THEN TRUE
  WHEN (SELECT COUNTIF((<predicate_on__elem>) IS NULL) FROM UNNEST(<arr_expr>) AS _elem) > 0 THEN NULL
  ELSE FALSE
END
```

```sql
-- Databricks Spark SQL:
forall(<arr_expr>, <x> -> <predicate>)

-- BigQuery GoogleSQL:
CASE
  WHEN <arr_expr> IS NULL THEN NULL
  WHEN (SELECT COUNTIF(NOT (<predicate_on__elem>)) FROM UNNEST(<arr_expr>) AS _elem) > 0 THEN FALSE
  WHEN (SELECT COUNTIF((<predicate_on__elem>) IS NULL) FROM UNNEST(<arr_expr>) AS _elem) > 0 THEN NULL
  ELSE TRUE
END
```

Replace the lambda variable with `_elem` so it cannot collide with outer column
names. An empty array needs no extra handling: `exists` returns FALSE and
`forall` returns TRUE, in both engines.
