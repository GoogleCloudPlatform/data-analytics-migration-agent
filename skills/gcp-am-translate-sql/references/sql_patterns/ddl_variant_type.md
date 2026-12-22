---
pattern_id: "PAT-DBX-BQ-DDL-005"
title: "Databricks VARIANT type to BigQuery JSON"
source_dialect: "Databricks Spark SQL / Delta Lake DDL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "col VARIANT [NOT NULL] [DEFAULT <expr>] [COMMENT '...']"
  - "ARRAY<VARIANT>"
  - "STRUCT<..., f: VARIANT [NOT NULL], ...>"
  - "MAP<K, VARIANT>"
  - "ALTER TABLE <table> ADD COLUMN[S] (col VARIANT ...)"
  - "PARSE_JSON(<str>) / TRY_PARSE_JSON(<str>) / TO_VARIANT_OBJECT(<expr>)"
  - "IS_VARIANT_NULL(<expr>) / SCHEMA_OF_VARIANT(<expr>) / SCHEMA_OF_VARIANT_AGG(<expr>)"
  - "tables.yaml: columns[].sourceType.genericName: VARIANT -> targetType.name: JSON"
triggers:
  - "VARIANT"
  - "PARSE_JSON"
  - "TRY_PARSE_JSON"
  - "TO_VARIANT_OBJECT"
  - "VARIANT_GET"
  - "TRY_VARIANT_GET"
  - "IS_VARIANT_NULL"
  - "SCHEMA_OF_VARIANT"
  - "SCHEMA_OF_VARIANT_AGG"
  - "genericName: VARIANT"
covers:
  - Semi-structured VARIANT column and nested field declarations in CREATE TABLE,
    CREATE OR REPLACE TABLE, and ALTER TABLE ADD COLUMN, plus JSON construction
    and extraction expressions on VARIANT columns.
complexity: "LOW"
---

# DDL & SQL Type Mapping: `VARIANT` to BigQuery `JSON`

Scope: this card applies whenever a Databricks / Spark SQL DDL statement, CTAS,
DML query, or compiled `tables.yaml` mapping defines or manipulates a `VARIANT`
column or nested `VARIANT` field (`ARRAY<VARIANT>`, `STRUCT<...: VARIANT>`,
`MAP<K, VARIANT>`).

## Background

-   **Canonical target type is `JSON`, never `STRING`**: Databricks `VARIANT`
    stores semi-structured data natively and supports path extraction, schema
    evolution, and nested traversal without re-parsing text. BigQuery's native
    equivalent is `JSON` (`targetType.name: JSON` in `gcp-dama-tablemap`). Never
    degrade `VARIANT` to `STRING` or `BYTES`.
-   **Where the definition lives**: Unity Catalog reports
    `"type_name": "VARIANT"` and `"type_text": "variant"` (or nested inside
    `type_json` for `ARRAY`, `STRUCT`, and `MAP`). `gcp-dama-tablemap build`
    compiles every primitive and nested `variant` into
    `sourceType.genericName: VARIANT` and `targetType.name: JSON`.
-   **Partitioning and clustering restriction**: BigQuery does not allow `JSON`
    columns in `PARTITION BY` or `CLUSTER BY`. `gcp-dama-tablemap build`
    automatically excludes `JSON` columns from `targetPartitioningColumns` and
    `targetClusteringColumns`, warning on stderr for every dropped column and,
    when the source table was partitioned *only* by `VARIANT` columns, that the
    table becomes unpartitioned in BigQuery. Never emit a `VARIANT`/`JSON`
    column inside `PARTITION BY` or `CLUSTER BY`; when a raw
    `CREATE TABLE ... PARTITIONED BY (<variant_col>)` loses its only partition
    column, drop the clause and return a `MEDIUM` / `DATA_TYPE_SCHEMA_MISMATCH`
    warning (`status: "OPEN"`) so the user can choose a supported partition
    column.
-   **No native `JSON` equality or schema introspection**: BigQuery defines no
    `=`, `GROUP BY`, `ORDER BY`, or `HASH`-style functions on `JSON` values, and
    `JSON_TYPE(v)` only returns the top-level type (`object`, `array`, `string`,
    ...). Databricks `SCHEMA_OF_VARIANT(v)` returns a recursive DDL-like schema
    string (for example `OBJECT<qty: BIGINT, tags: ARRAY<STRING>>`) that has no
    BigQuery equivalent; see Rule 3.

## Rules

### Rule 1: Top-level and nested `VARIANT` column declarations in DDL

Translate every `VARIANT` type keyword to `JSON` in `CREATE TABLE`,
`CREATE OR REPLACE TABLE`, and `ALTER TABLE ... ADD COLUMN`:

-   `col VARIANT` -> `col JSON`
-   `col VARIANT NOT NULL` -> `col JSON NOT NULL`
-   `col VARIANT DEFAULT PARSE_JSON('<json_literal>')` ->
    `col JSON DEFAULT JSON '<json_literal>'` (BigQuery rejects `PARSE_JSON` in
    column defaults; emit a typed `JSON '...'` literal when the argument is a
    constant JSON string literal, and for non-constant defaults omit `DEFAULT`
    and flag `-- MANUAL REVIEW:` per `ddl_default_value.md`,
    `PAT-DBX-BQ-DDL-003` rule 3)
-   `ARRAY<VARIANT>` -> `ARRAY<JSON>`
-   `STRUCT<f1: STRING, payload: VARIANT NOT NULL>` ->
    `STRUCT<f1 STRING, payload JSON NOT NULL>`
-   `MAP<STRING, VARIANT>` -> `ARRAY<STRUCT<key STRING, value JSON>>`

Preserve all column-level modifiers on `VARIANT` columns:

-   `NOT NULL` (see `ddl_not_null_constraint.md`, `PAT-DBX-BQ-DDL-001`)
-   `DEFAULT <expr>` (see `ddl_default_value.md`, `PAT-DBX-BQ-DDL-003`)
-   `COMMENT '<text>'` -> `OPTIONS(description='<text>')`, or the column's
    `columns[].description` when `gcp-dama-tablemap get` returns one (see
    `ddl_tags.md`, `PAT-DBX-BQ-DDL-004`)

```sql
-- Databricks:
CREATE TABLE IF NOT EXISTS c.s.ng_orders (
  order_id BIGINT NOT NULL,
  payload VARIANT NOT NULL COMMENT 'Raw order event',
  events ARRAY<VARIANT>,
  envelope STRUCT<source: STRING, body: VARIANT NOT NULL>,
  attributes MAP<STRING, VARIANT>
) USING DELTA;

-- BigQuery:
CREATE TABLE IF NOT EXISTS `p.d.ng_orders` (
  order_id INT64 NOT NULL,
  payload JSON NOT NULL OPTIONS(description='Raw order event'),
  events ARRAY<JSON>,
  envelope STRUCT<source STRING, body JSON NOT NULL>,
  attributes ARRAY<STRUCT<key STRING, value JSON>>
);
```

### Rule 2: Typed `CREATE [OR REPLACE] TABLE ... AS SELECT` (CTAS)

When creating or replacing a table that contains `VARIANT` columns via
`AS SELECT`, declare the explicit column list
`(..., payload JSON [NOT NULL], ...)` compiled in `tables.yaml` before
`AS SELECT`, and ensure the corresponding `SELECT` expression returns a `JSON`
value (`PARSE_JSON(...)`, `SAFE.PARSE_JSON(...)`, or `TO_JSON(...)`) rather than
a raw `STRING`:

```sql
-- Databricks:
CREATE OR REPLACE TABLE c.s.ng_orders AS
SELECT
  order_id,
  PARSE_JSON(raw_payload_str) AS payload
FROM c.s.ng_orders_Landing;

-- BigQuery:
CREATE OR REPLACE TABLE `p.d.ng_orders` (
  order_id INT64 NOT NULL,
  payload JSON
)
AS
SELECT
  order_id,
  PARSE_JSON(raw_payload_str) AS payload
FROM `p.d.ng_orders_landing`;
```

### Rule 3: `VARIANT` construction, casting, and path extraction in DML / queries

Translate Databricks `VARIANT` functions and operators to BigQuery `JSON`
equivalents:

-   `PARSE_JSON(str_expr)` -> `PARSE_JSON(str_expr)` (exact syntax match;
    returns `JSON`).
-   `TRY_PARSE_JSON(str_expr)` -> `SAFE.PARSE_JSON(str_expr)` (returns `NULL` of
    type `JSON` on invalid JSON).
-   `TO_VARIANT_OBJECT(expr)` -> `TO_JSON(expr)` (converts `STRUCT` / `ARRAY` /
    scalar to `JSON`).
-   `CAST(expr AS VARIANT)` / `expr::VARIANT` -> `TO_JSON(expr)` (Databricks
    `CAST(str AS VARIANT)` wraps `str` as a `VARIANT` string scalar rather than
    parsing JSON text, and BigQuery rejects `CAST(x AS JSON)`; only `PARSE_JSON`
    / `TRY_PARSE_JSON` parse JSON text).
-   `TO_JSON(v)` -> `TO_JSON_STRING(v)` (serializes `JSON` to JSON-formatted
    `STRING`, quoting string scalars).
-   `CAST(v AS STRING)` / `v::STRING` -> `JSON_VALUE(v, '$')` when `v` holds a
    scalar, or `IF(JSON_TYPE(v) = 'null', NULL, IFNULL(JSON_VALUE(v, '$'),
    TO_JSON_STRING(v)))` in general (Databricks returns bare unquoted text for
    string scalars and SQL `NULL` for JSON `null`, whereas `TO_JSON_STRING` adds
    quotes and emits `'null'`).
-   `v:field.sub` (colon/dot path returning `VARIANT`) -> `v.field.sub` or
    `JSON_QUERY(v, '$.field.sub')` (returns `JSON`).
-   `v:field.sub::STRING` -> `JSON_VALUE(v, '$.field.sub')` (unquotes scalar
    string from `JSON`).
-   `v:field.sub::INT` / `::BIGINT` ->
    `CAST(JSON_VALUE(v, '$.field.sub') AS INT64)` when `ansi_enabled = true`, or
    `SAFE_CAST(JSON_VALUE(v, '$.field.sub') AS INT64)` when
    `ansi_enabled = false` or for `?::` / `TRY_CAST`.
-   `VARIANT_GET(v, '$.a.b'[, 'VARIANT'])` -> `JSON_QUERY(v, '$.a.b')` (returns
    `JSON`), and `VARIANT_GET(v, '$.a.b', '<SCALAR_TYPE>')` ->
    `CAST(JSON_VALUE(v, '$.a.b') AS <BQ_TYPE>)` (or `JSON_VALUE(v, '$.a.b')` for
    `'STRING'`; `VARIANT_GET` is always-strict in Databricks in both ANSI modes,
    matching `dialect_spark_sql.md` §3—never use `LAX_*` or `SAFE_CAST`, which
    return `NULL` instead of raising on invalid casts).
-   `TRY_VARIANT_GET(v, '$.a.b', '<SCALAR_TYPE>')` ->
    `SAFE_CAST(JSON_VALUE(v, '$.a.b') AS <BQ_TYPE>)` (or
    `JSON_VALUE(v, '$.a.b')` for `'STRING'`).
-   `IS_VARIANT_NULL(v)` -> `IFNULL(JSON_TYPE(v) = 'null', FALSE)` (returns
    `TRUE` only for a JSON `null` literal and `FALSE` for SQL `NULL` or a
    missing key, matching Databricks).
-   `SCHEMA_OF_VARIANT(v)` / `SCHEMA_OF_VARIANT_AGG(v)` ->
    `ERROR('schema_of_variant requires manual conversion')` + `-- MANUAL REVIEW`
    comment (no BigQuery equivalent; fail fast, never rewrite to
    `JSON_TYPE(v)`).

**`SCHEMA_OF_VARIANT` is never rewritten silently.** Databricks returns a
recursive DDL-like schema string (`OBJECT<qty: BIGINT, ...>`), whereas
`JSON_TYPE(v)` returns only the top-level type (`"object"`), so downstream views
or `CASE` logic that parse the schema string would silently break. Emit a
fail-fast stub so the query errors in BigQuery until a human rewrites it, and
return a canonical warning (`severity: "HIGH"`,
`category: "DIALECT_SYNTAX_INCOMPATIBILITY"`, `status: "OPEN"`, with the
statement or file as `artifact`). Mention `JSON_TYPE(v)` in `mitigation` only as
a manual option when the caller strictly needs the top-level type:

```sql
-- MANUAL REVIEW: schema_of_variant has no BigQuery equivalent (JSON_TYPE
-- returns the top-level type only). Replace with the intended projection.
SELECT ERROR('schema_of_variant requires manual conversion') AS payload_schema
FROM `p.d.ng_orders`;
```

```sql
-- Databricks:
INSERT INTO c.s.ng_orders (order_id, payload)
VALUES (101, PARSE_JSON('{"customer": "alice", "items": [1, 2]}'));

SELECT
  order_id,
  VARIANT_GET(payload, '$.customer', 'STRING') AS customer_name,
  TRY_VARIANT_GET(payload, '$.items[0]', 'INT') AS first_item_id
FROM c.s.ng_orders;

-- BigQuery:
INSERT INTO `p.d.ng_orders` (order_id, payload)
VALUES (101, PARSE_JSON('{"customer": "alice", "items": [1, 2]}'));

SELECT
  order_id,
  JSON_VALUE(payload, '$.customer') AS customer_name,
  SAFE_CAST(JSON_VALUE(payload, '$.items[0]') AS INT64) AS first_item_id
FROM `p.d.ng_orders`;
```

## Verification

1.  **Top-level and nested `VARIANT` types**: query
    `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` and verify that every mapped
    top-level column and nested `field_path` has `data_type = 'JSON'` (or
    `ARRAY<JSON>`):

    ```sql
    SELECT column_name, field_path, data_type
    FROM `<project>.<dataset>`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS
    WHERE table_name = '<table>'
    ORDER BY column_name, field_path;
    ```

2.  **Nullability and defaults**: query `INFORMATION_SCHEMA.COLUMNS`
    (`is_nullable` and `column_default`) when `notNull: true` or a column
    `DEFAULT` was declared.

3.  **Comparative data validation (`gcp-bqms-validation`)**: raw `JSON` columns
    fail schema hydration (`Type 'JSON' is not supported for comparison`), so
    validate through projection views on both sides. Prefer comparing extracted
    scalar paths (`JSON_VALUE(payload, '$.customer')` vs.
    `payload:customer::STRING`) rather than hashing serialized strings: `HASH`
    over `to_json(payload)` vs. `TO_JSON_STRING(payload)` is brittle because key
    ordering, whitespace, and null/number formatting are not guaranteed to match
    across engines and produce false-positive mismatches. If a full-document
    comparison is required, canonicalize key order on the BigQuery side with
    `TO_JSON_STRING(PARSE_JSON(<staged_json_string>))` before hashing, and
    document the comparison as a known limitation in the migration report.
