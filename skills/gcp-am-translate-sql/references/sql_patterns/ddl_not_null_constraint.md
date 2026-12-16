---
pattern_id: "PAT-DBX-BQ-DDL-001"
title: "Databricks NOT NULL column constraints to BigQuery"
source_dialect: "Databricks Spark SQL / Delta Lake DDL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "CREATE [OR REPLACE] TABLE t (col TYPE NOT NULL, ...)"
  - "col STRUCT<field TYPE NOT NULL, ...>"
  - "ALTER TABLE t {ALTER | CHANGE} [COLUMN] col SET NOT NULL"
  - "ALTER TABLE t {ALTER | CHANGE} [COLUMN] col DROP NOT NULL"
  - "ALTER TABLE t ALTER COLUMN parent.field {SET | DROP} NOT NULL"
  - "tables.yaml: columns[].notNull / targetType.fields[].notNull"
triggers:
  - "SET NOT NULL"
  - "DROP NOT NULL"
  - "NOT NULL,"
  - "NOT NULL)"
  - "NOT NULL>"
  - "notNull: true"
covers: "Column nullability only."
complexity: "LOW"
---

# DDL constraints: `NOT NULL`

Scope: this card applies to `NOT NULL` in DDL column and field definitions
(`CREATE TABLE`, `STRUCT<...>` types, `ALTER TABLE ... {SET | DROP} NOT NULL`)
and to `notNull` in the compiled `tables.yaml` mapping. It does not apply to `IS
NOT NULL` predicates in queries.

### Background

-   **Same enforcement on both engines** — any write that puts `NULL` into a
    `NOT NULL` column fails (Databricks `DELTA_NOT_NULL_CONSTRAINT_VIOLATED`,
    BigQuery `Required field <col> cannot be null`).
-   **Different declaration point** — BigQuery accepts `NOT NULL` **only inside
    `CREATE TABLE`** (column mode `REQUIRED`). It can **never be added later**.

### Quick reference

-   **Top-level column (`col TYPE NOT NULL` in `CREATE TABLE`, any case, with
    `COMMENT`/`DEFAULT`)**: supported in BigQuery (`col TYPE NOT NULL`). Keep
    the clause verbatim (rule 1).
-   **`STRUCT` field (`STRUCT<f TYPE NOT NULL, ...>`) or `notNull: true` in
    `tables.yaml`, top-level or nested**: supported in BigQuery (`STRUCT<f TYPE
    NOT NULL>`, also inside `ARRAY<STRUCT<...>>`). Keep `NOT NULL` on each field
    (rule 1).
-   **`ALTER TABLE t {ALTER | CHANGE} COLUMN c SET NOT NULL`, including nested
    `parent.field`**: not supported as a standalone statement in BigQuery. Fold
    the constraint into the `CREATE TABLE` of `t` when the same code unit
    creates it; otherwise emit the reviewed typed recreate (rule 2).
-   **`ALTER TABLE t {ALTER | CHANGE} COLUMN c DROP NOT NULL`**: fold into the
    same `CREATE TABLE` when it exists in the code unit (rule 2); otherwise
    translate directly — this `ALTER` is valid BigQuery (rule 3).
-   **`ALTER TABLE t ADD COLUMN c TYPE NOT NULL`**: not valid on either engine
    (rule 4).

## 1. `NOT NULL` in `CREATE TABLE` — keep it (top-level and nested)

<!-- Why: "keep" was previously only the agent's choice; nested STRUCT fields
were dropped by tablemap.py (fixed in the same change). -->

### 1.1 What to emit

-   **Keep the clause** wherever the source has it; BigQuery stores mode
    `REQUIRED`.
-   Applies to `not null` in **any case**, columns that also carry
    `COMMENT`/`OPTIONS`, and **fields inside `STRUCT<...>`** — `address
    STRUCT<street STRING, city STRING NOT NULL>` is enforced per field.
-   **From the compiled mapping:** `columns[].notNull: true` → `col TYPE NOT
    NULL`; `targetType.fields[].notNull: true` → `field TYPE NOT NULL` inside
    the `STRUCT`.
-   **Never infer** nullability from data.

### 1.2 Edge cases

-   **`DEFAULT`** — BigQuery needs `DEFAULT <expr> NOT NULL`; Databricks writes
    `NOT NULL DEFAULT <expr>`.
-   **Identity column** (`GENERATED ... AS IDENTITY`) is **not** implicitly
    `NOT NULL` on Delta (Unity Catalog reports `nullable: true` unless declared)
    — emit `NOT NULL` only when the source has it, and place it **after** the
    identity clause: `INT64 GENERATED ... AS IDENTITY (...) NOT NULL`. Identity
    itself: PAT-DBX-BQ-DDL-002 (`ddl_identity_column.md`).
-   **`CREATE TABLE t LIKE s`** copies column modes on BigQuery — keep it.

## 2. `SET NOT NULL` / `DROP NOT NULL` — one `CREATE`, net nullability

<!-- Why: BigQuery has no SET NOT NULL (also not `CHANGE COLUMN`, not nested
`parent.field`), and a trailing ALTER after a folded CREATE is redundant and a
second DDL statement; per review the CREATE must carry the final state. -->

BigQuery rejects `SET NOT NULL` in **every form** — `ALTER COLUMN`, `CHANGE
COLUMN`, nested `ALTER COLUMN addr.city` (SET and DROP). Nullability can only be
tightened by **(re)creating the table**.

### 2.1 Table created in the same code unit (or an earlier plan step)

-   **Fold** every `SET NOT NULL` **and** `DROP NOT NULL` of that table into the
    column list of its `CREATE TABLE`.
-   Emit **no `ALTER` statements** for nullability — the `CREATE` carries the
    **net result** of the whole sequence (SET then DROP on one column →
    nullable).
-   Keep **one comment per folded column**: `-- [constraint] NOT NULL on <col>
    {added|removed|unchanged} in CREATE TABLE (BigQuery cannot ALTER nullability
    in place)` (`unchanged` = SET then DROP).

```sql
-- Databricks
CREATE OR REPLACE TABLE c.s.t (id BIGINT NOT NULL, a STRING, c STRING NOT NULL, addr STRUCT<city: STRING>);
ALTER TABLE c.s.t ALTER COLUMN a SET NOT NULL;
ALTER TABLE c.s.t ALTER COLUMN c DROP NOT NULL;
ALTER TABLE c.s.t ALTER COLUMN addr.city SET NOT NULL;

-- BigQuery (one statement, net nullability)
CREATE OR REPLACE TABLE `p.d.t` (
  id   INT64 NOT NULL,
  a    STRING NOT NULL,                  -- [constraint] NOT NULL on a added in CREATE TABLE (BigQuery cannot ALTER nullability in place)
  c    STRING,                           -- [constraint] NOT NULL on c removed in CREATE TABLE (…)
  addr STRUCT<city STRING NOT NULL>      -- [constraint] NOT NULL on addr.city added in CREATE TABLE (…)
);
```

### 2.2 Table not created by the migrated code

-   Emit a **typed recreate** and flag it **`-- MANUAL REVIEW:`**.
-   It rewrites the table and **fails if rows contain `NULL`** — which
    Databricks would also have refused.

```sql
CREATE OR REPLACE TABLE `p.d.t` (id INT64 NOT NULL, name STRING NOT NULL, email STRING)
AS SELECT id, name, email FROM `p.d.t`;   -- MANUAL REVIEW: SET NOT NULL name → table recreated
```

### 2.3 Invariant

-   **Never drop** the statement silently. **Never pass it through.**
-   Discovery metadata (`"nullable": false`) already reflects the state **after
    all `ALTER`s**, so a table created from its mapping needs **no fold**.

## 3. `DROP NOT NULL` on a table the code unit does not create — direct

<!-- Why: this is the only nullability ALTER BigQuery accepts; keep it when
there is no CREATE to fold into. -->

-   `ALTER TABLE t ALTER COLUMN c DROP NOT NULL` is **valid BigQuery**.
-   `CHANGE COLUMN` → **rewrite** to `ALTER COLUMN`.
-   Nested `parent.field` → **not supported**; use rule 2.2.

## 4. `ADD COLUMN ... NOT NULL` — cannot occur

<!-- Why: tested on both engines; documented so the agent does not invent a
workaround. -->

-   **Delta rejects it** (`NOT NULL in ALTER TABLE ADD COLUMNS is not
    supported`).
-   **BigQuery rejects it** (`Cannot add required fields to an existing
    schema`).
-   If it appears in a non-Delta source: translate as `ADD COLUMN c TYPE` and
    flag `-- MANUAL REVIEW: NOT NULL dropped on ADD COLUMN`.

## 5. `CREATE TABLE ... AS SELECT`

<!-- Why: CTAS makes every column nullable on both engines; only the
mapping-driven path needs the typed form. -->

-   **Nothing to translate** — Databricks does not allow a column list on CTAS,
    and both engines make CTAS columns nullable.
-   **Migration plan path** — when a target is created from its mapping *with
    data*, use the **typed form** so `notNull` holds: `CREATE TABLE t (col TYPE
    NOT NULL, ...) AS SELECT ...`.

## 6. Verification

<!-- Why: nothing checked nullability before a relation was marked MIGRATED. -->

**Top-level columns** — expect `'NO'` for every `notNull` column:

```sql
SELECT column_name, is_nullable FROM `<project>.<dataset>`.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = '<table>' ORDER BY ordinal_position;
```

**Nested fields** — `bq show --schema --format=prettyjson
<project>:<dataset>.<table>` and expect `"mode": "REQUIRED"` on the field.

**Processing summary** — list every `NOT NULL` **kept**, **folded**
(added/removed) and every **manual-review** item.
