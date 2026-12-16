---
pattern_id: "PAT-DBX-BQ-DDL-003"
title: "Databricks column DEFAULT values to BigQuery"
source_dialect: "Databricks Spark SQL / Delta Lake DDL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "CREATE [OR REPLACE] TABLE t (col TYPE DEFAULT expr, ...)"
  - "ALTER TABLE t ALTER COLUMN col SET DEFAULT expr"
  - "ALTER TABLE t ALTER COLUMN col DROP DEFAULT"
  - "INSERT INTO t ... VALUES (..., DEFAULT, ...)"
  - "tables.yaml: columns[].sourceDefault / columns[].targetDefault"
triggers:
  - "DEFAULT "
  - "SET DEFAULT"
  - "DROP DEFAULT"
  - "sourceDefault:"
  - "targetDefault:"
  - "allowColumnDefaults"
covers:
  - Column DEFAULT values only. NOT NULL has its own card
    (`ddl_not_null_constraint.md`, PAT-DBX-BQ-DDL-001), identity columns
    theirs (`ddl_identity_column.md`, PAT-DBX-BQ-DDL-002) and generated
    columns theirs (`ddl_generated_column.md`, PAT-DBX-BQ-DDL-006); CHECK is
    out of scope.
complexity: low
---

# Column `DEFAULT` values — keep them, BigQuery supports them

Scope: DDL only — `DEFAULT` on a column in `CREATE TABLE`,
`ALTER COLUMN SET / DROP DEFAULT`, the `DEFAULT` keyword in `INSERT ... VALUES`,
and `columns[].sourceDefault` / `columns[].targetDefault` in the compiled
`tables.yaml` mapping.

## Contents

-   [Background](#background)
-   [Quick reference](#quick-reference)
-   [1. `DEFAULT` in `CREATE TABLE`](#1-default-in-create-table)
-   [2. `SET DEFAULT` / `DROP DEFAULT`](#2-set-default-drop-default)
-   [3. Expressions BigQuery rejects](#3-expressions-bigquery-rejects)
-   [4. `ADD COLUMN ... DEFAULT`](#4-add-column-default)
-   [5. Recreates and CTAS](#5-recreates-and-ctas)
-   [6. Verification](#6-verification)

## Background

-   Databricks (Delta, table property `delta.feature.allowColumnDefaults`)
    applies the default when an `INSERT` omits the column or writes `DEFAULT`.
    Unity Catalog exposes it per column as `type_json.metadata.CURRENT_DEFAULT`;
    the compiled mapping carries it verbatim as `columns[].sourceDefault` and,
    when the mapping tool could translate it mechanically (portable literals and
    the zero-argument functions below, renamed by target type), also as
    `columns[].targetDefault` in GoogleSQL.
-   **BigQuery supports column defaults** with the same semantics
    (`col TYPE DEFAULT expr`, `ALTER COLUMN SET / DROP DEFAULT`,
    `INSERT ... DEFAULT`). Dropping the clause changes behaviour: inserts that
    omit the column store `NULL`, or fail when the column is also `NOT NULL`.
-   Differences are syntactic (clause order, function names) plus a short list
    of expressions BigQuery does not accept as defaults.

## Quick reference

-   **`col TYPE DEFAULT <literal>`** (string, number, `true`/`false`,
    `DATE '...'`, `TIMESTAMP '...'`): supported; keep verbatim (rule 1).
-   **Spark-only literal spellings** — numeric type suffixes (`0L`, `1S`, `1Y`,
    `1.5F`, `1.5D`, `10BD`) and hex binaries (`X'0A'`): not GoogleSQL; drop the
    suffix / rewrite as a `b'...'` bytes literal (rule 1).
-   **`col TYPE DEFAULT current_timestamp() | now() | current_date() |
    current_user() | uuid() | rand()`** (with or without `()`): supported after
    renaming to the BigQuery function whose result type matches the column —
    `CURRENT_TIMESTAMP()` on `TIMESTAMP` but `CURRENT_DATETIME()` on `DATETIME`
    (`TIMESTAMP_NTZ` source), `CURRENT_DATE()`, `SESSION_USER()`,
    `GENERATE_UUID()`, `RAND()` (rule 1).
-   **Time zone**: `CURRENT_DATETIME()` / `CURRENT_DATE()` are UTC in BigQuery,
    the Databricks originals use the session time zone; equivalent only for a
    UTC session. Otherwise pass the zone: `CURRENT_DATETIME("Europe/Warsaw")`
    (rule 1).
-   **Mapping with `targetDefault`**: use it verbatim; it is already GoogleSQL
    (rule 1). **Mapping with `sourceDefault` only**: translate the expression
    with this card, or rule 3 applies.
-   **`col TYPE NOT NULL DEFAULT expr`**: supported, but BigQuery requires
    `col TYPE DEFAULT expr NOT NULL` — swap the order (rule 1).
-   **`ALTER TABLE t ALTER COLUMN c SET DEFAULT expr` / `DROP DEFAULT`**:
    supported; translate directly (rule 2).
-   **`ALTER TABLE t ADD COLUMN c TYPE DEFAULT expr`**: rejected by both
    engines; translate as `ADD COLUMN` + `SET DEFAULT` (rule 4).
-   **Default that references a column, contains a subquery, or calls a function
    BigQuery does not allow in defaults (e.g. `DATE_ADD`)**: not supported; emit
    the column without `DEFAULT` and flag `-- MANUAL REVIEW:` (rule 3).
-   **`DEFAULT` on a `STRUCT` field**: not supported in BigQuery; flag (rule 3).

## 1. `DEFAULT` in `CREATE TABLE`

### 1.1 What to emit

-   **Keep the clause** on every column that has it in the source DDL or
    `sourceDefault` in the mapping. Never drop it silently.
-   **Order**: Databricks accepts `NOT NULL DEFAULT expr`; BigQuery only accepts
    `DEFAULT expr NOT NULL`.
-   **Functions**: rename per the quick reference, choosing the BigQuery
    function by the *target* column type (`CURRENT_DATETIME()` for a `DATETIME`
    column, `CURRENT_TIMESTAMP()` for `TIMESTAMP`; BigQuery rejects a default
    whose type does not match the column). A `targetDefault` from the mapping
    already has this applied; a column with only `sourceDefault` is one the
    mapping tool could not translate — apply this card or rule 3.
-   **Time zone**: BigQuery evaluates `CURRENT_DATETIME()` and `CURRENT_DATE()`
    in UTC; Databricks fills a `TIMESTAMP_NTZ` or `DATE` default from
    `current_timestamp()` / `current_date()` in the session time zone
    (`spark.sql.session.timeZone`, `Etc/UTC` by default). The plain rename — and
    a `targetDefault` carrying it — is therefore exact only for a UTC session.
    If `SELECT current_timezone()` on the source returns another zone, emit it
    as the function argument instead
    (`DEFAULT CURRENT_DATETIME("Europe/Warsaw")`,
    `DEFAULT CURRENT_DATE("Europe/Warsaw")`; BigQuery accepts the argument in a
    default and `column_default` echoes it) and list the column under
    **renamed** in the processing summary with the zone used.
    `CURRENT_TIMESTAMP()` denotes an absolute instant and needs no zone.
-   **Literals** are kept as written, with two Spark-only spellings rewritten:
    drop numeric type suffixes (`0L` -> `0`, `1S`/`1Y` -> `1`, `1.5F`/`1.5D` ->
    `1.5`, `10BD` -> `10`; the column type already fixes the BigQuery type) and
    rewrite hex binaries as bytes literals (`X'0A'` -> `b'\x0a'`;
    `FROM_HEX(...)` is a function call and is rejected in a default). Typed
    literals keep their type keyword (`DATE '2026-01-01'`,
    `TIMESTAMP '2026-01-01 00:00:00'`).
-   **Table property** `delta.feature.allowColumnDefaults` has no BigQuery
    equivalent and is dropped without comment.

```sql
-- Databricks
CREATE TABLE c.s.orders (
  id BIGINT NOT NULL,
  status STRING DEFAULT 'NEW',
  created_at TIMESTAMP DEFAULT current_timestamp(),
  region STRING NOT NULL DEFAULT 'US'
) USING DELTA TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

-- BigQuery
CREATE TABLE `p.d.orders` (
  id INT64 NOT NULL,
  status STRING DEFAULT 'NEW',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
  region STRING DEFAULT 'US' NOT NULL
);
```

### 1.2 `INSERT`

-   `INSERT INTO t (id) VALUES (1)` and `INSERT INTO t VALUES (1, DEFAULT, ...)`
    are valid BigQuery and behave as on Databricks — translate unchanged.

## 2. `SET DEFAULT` / `DROP DEFAULT`

-   `ALTER TABLE t ALTER COLUMN c SET DEFAULT expr` → same statement in BigQuery
    (rename functions per rule 1).
-   `ALTER TABLE t ALTER COLUMN c DROP DEFAULT` → same statement.
-   `CHANGE COLUMN` → rewrite to `ALTER COLUMN`.
-   Existing rows are not touched on either engine; the default applies to later
    inserts only.
-   Do **not** fold these into the `CREATE TABLE`: keep the statement order of
    the source so that rows inserted between the statements get the same values
    as on Databricks.

## 3. Expressions BigQuery rejects

BigQuery default expressions must be literals or a small set of functions
(`CURRENT_DATE`, `CURRENT_DATETIME`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`,
`GENERATE_UUID`, `RAND`, `SESSION_USER`, `ST_GEOGPOINT`) and simple combinations
of them. The following are rejected:

-   a reference to another column
    (`Default value expressions cannot reference columns`);
-   a subquery (`A column default expression must not include a subquery`);
-   any other function, e.g. `DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY)`
    (`Found unsupported function call 'DATE_ADD'`);
-   a default on a `STRUCT` field (defaults exist on top-level columns only).

For these: emit the column **without** `DEFAULT`, keep `NOT NULL` if present,
and add one comment at that line: `-- MANUAL REVIEW: DEFAULT <expr> on <col> not
supported in BigQuery; inserts that omit <col> will store NULL (or fail if NOT
NULL).` List it in the processing summary; when the table is created from its
mapping as part of a relation migration, the dropped default is also logged to
the action ledger (see the migration process) and does not by itself block the
relation's `MIGRATED` status. Never rewrite the expression into something
"similar". A column-referencing `DEFAULT` is **not** a generated column: do not
turn it into compute-on-write (`ddl_generated_column.md` applies only to
`GENERATED ALWAYS AS (<expr>)` / `columns[].generated`).

## 4. `ADD COLUMN ... DEFAULT`

-   Delta rejects `ALTER TABLE t ADD COLUMN c TYPE DEFAULT expr`
    (`WRONG_COLUMN_DEFAULTS_FOR_DELTA_ALTER_TABLE_ADD_COLUMN_NOT_SUPPORTED`) and
    BigQuery rejects it with
    `Add field with default value to an existing table schema is not supported`.
-   Both engines use the same two-step form, which translates 1:1: `ALTER TABLE
    t ADD COLUMN c TYPE; ALTER TABLE t ALTER COLUMN c SET DEFAULT expr;` —
    existing rows keep `NULL` on both engines.

## 5. Recreates and CTAS

-   `CREATE OR REPLACE TABLE` replaces the whole definition — restate every
    `DEFAULT` (take them from the source DDL or the mapping).
-   `CREATE TABLE t AS SELECT ...` produces **no defaults** on either engine.
    When a target is created from its mapping *with data*, use the typed form so
    `targetDefault` (and `notNull`) hold:
    `CREATE TABLE t (col TYPE DEFAULT expr, ...) AS SELECT ...` — BigQuery keeps
    the declared defaults.

## 6. Verification

Expect every column declared with a `DEFAULT` to show its expression:

```sql
SELECT column_name, is_nullable, column_default
FROM `<project>.<dataset>`.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = '<table>' ORDER BY ordinal_position;
```

`column_default` is `NULL` for columns without a default. Optionally insert a
row that omits the defaulted columns into a scratch copy and compare with the
Databricks result.

**Processing summary** — list every `DEFAULT` **kept**, **renamed** (function,
and the time zone argument when one was added), **reordered** (`NOT NULL`), and
every **manual-review** item.
