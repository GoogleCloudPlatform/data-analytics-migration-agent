# Table, Column & Scope Mappings

## Contents

-   [Table-Level Mapping (Scoped Connections)](#table-level-mapping-scoped-connections)
-   [Column-Level Mappings & Value Normalization](#column-level-mappings-value-normalization)
    -   [1. Column-Level Rename Mapping](#1-column-level-rename-mapping)
    -   [2. Column Wildcard Filters (`exclude`)](#2-column-wildcard-filters-exclude)
    -   [3. Column Precision Rounding (`precision`)](#3-column-precision-rounding-precision)
    -   [4. Custom Column Transformations (`transform` / `transformExpression`)](#4-custom-column-transformations-transform-transformexpression)
    -   [5. Aggregate Tolerances (`aggregate.tolerance`)](#5-aggregate-tolerances-aggregatetolerance)
-   [Limiting Comparison Scope (Filters & Partitioning)](#limiting-comparison-scope-filters-partitioning)

## Table-Level Mapping (Scoped Connections)

When authoring **hand-written `tables` entries** across multiple schemas or
datasets (rather than running `run discover --tables-yaml`; see `SKILL.md`,
`Table Naming Constraints`), define per-schema source connections and
per-dataset BigQuery connections with alphanumeric keys and **unqualified**
1-part table names in `sourceTable.name` and `targetTable.name`:

```yaml
connections:
  sourceraw:
    dialect: databricks
    host: <databricks-workspace-host>
    port: 443
    httpPath: /sql/1.0/warehouses/<warehouse-id>;EnableArrow=0
    catalog: main
    schema: raw_databricks_schema
    user: token
    # No password key: BQMS_VALIDATION_SOURCERAW_PASSWORD (see Credentials in SKILL.md).
  targetclean:
    dialect: bigquery
    projectId: <your-gcp-project-id>
    billingProjectId: <your-gcp-project-id>
    dataset: clean_bq_dataset

tables:
  - sourceTable:
      connection: sourceraw
      name: old_users_table
    targetTable:
      connection: targetclean
      name: migrated_users_table
```

## Column-Level Mappings & Value Normalization

### 1. Column-Level Rename Mapping

Map source columns to newly renamed target columns using `targetColumn` inside
the table entry's `columnSettings` block:

```yaml
tables:
  - sourceTable: { connection: sourceraw, name: old_users_table }
    targetTable: { connection: targetclean, name: migrated_users_table }
    columnSettings:
      columns:
        cust_id:
          targetColumn: customer_identifier
        join_dt:
          targetColumn: registration_date
```

### 2. Column Wildcard Filters (`exclude`)

Exclude sensitive, temporary, or non-deterministic columns from validation on a
table entry using glob-style patterns (`*` and `?`) in `columnSettings.exclude`:

```yaml
tables:
  - sourceTable: { connection: sourceraw, name: old_users_table }
    targetTable: { connection: targetclean, name: migrated_users_table }
    columnSettings:
      exclude: ["internal_*", "temp_?"] # Exclude these columns
```

> [!TIP] **Dynamic Runtime / Audit Timestamp Exclusion** For ETL audit,
> maintenance logs, or watermark tables where timestamp columns (e.g.
> `logged_at`, `execution_timestamp`, `processed_at`, `current_timestamp()`) are
> dynamically generated at pipeline runtime, the target run's timestamp will
> inherently diverge from historical baseline tables. Always exclude dynamic
> timestamp columns to focus validation on deterministic business attributes:
>
> ```yaml
> tables:
>   - sourceTable: { connection: sourceraw, name: etl_audit_log }
>     targetTable: { connection: targetclean, name: etl_audit_log }
>     columnSettings:
>       exclude: ["execution_timestamp", "logged_at", "*_timestamp", "*_at"]
> ```

### 3. Column Precision Rounding (`precision`)

Floating-point numbers and timestamps often differ in low-order decimal
representation between source Databricks Spark systems and BigQuery. You can
configure specific rounding precision inside a table entry's `columnSettings`
before values are hashed and compared:

```yaml
tables:
  - sourceTable: { connection: sourceraw, name: old_users_table }
    targetTable: { connection: targetclean, name: migrated_users_table }
    columnSettings:
      columns:
        monthly_revenue:
          precision: 2 # Rounds to 2 decimal places before comparison
        created_at:
          precision: 3 # Rounds to milliseconds (3 decimals) for timestamps
```

### 4. Custom Column Transformations (`transform` / `transformExpression`)

Normalize casing, trim padding, or apply native expressions inside a table
entry's `columnSettings` to standardize values before running hashes:

```yaml
tables:
  - sourceTable: { connection: sourceraw, name: old_users_table }
    targetTable: { connection: targetclean, name: migrated_users_table }
    columnSettings:
      columns:
        status:
          transform: "UPPER" # UPPER or LOWER case normalization
        user_name:
          # Inline SQL expression referencing the column name directly;
          # must be valid in both source (Databricks) and target (BigQuery) SQL
          transformExpression: "NULLIF(TRIM(user_name), '')"
```

### 5. Aggregate Tolerances (`aggregate.tolerance`)

In the `AGGREGATE` pillar, the validation CLI runs `COUNT`, `MIN`, `MAX`, `SUM`,
and `AVG` natively on the source engine (`AVG(<col>)`) and compares them in
BigQuery against `AVG(SAFE_CAST(<col> AS BIGNUMERIC))` (scale 38; `AVG(NUMERIC)`
has scale 9 in direct BigQuery SQL). Without an explicit tolerance, `AVG` uses a
default relative epsilon of `1e-9`:
`ABS(target - source) <= (GREATEST(ABS(source), ABS(target)) * 1e-9) + 1e-9`.

#### Why `AVG` Can Mismatch on Identical `DECIMAL(p, s)` Columns (`s < 5`, or `p > 34` and `p - s > 29`)

-   **Databricks / Spark SQL (`DECIMAL(p, s)` -> `DECIMAL(p + 4, s + 4)`)**:
    Spark SQL defines `AVG(DECIMAL(p, s))` with precision `p + 4` and scale
    `scale_avg = s + 4` for `p <= 34`, or
    `scale_avg = max(38 - (p - s), min(s + 4, 6))` when `p + 4 > 38` (`p > 34`)
    under `spark.sql.decimalOperations.allowPrecisionLoss=true` (for example,
    `DECIMAL(38, 4)` has `p - s = 34`, so `scale_avg = max(4, 6) = 6`, not `8`),
    rounding `HALF_UP` to `scale_avg` decimal places.
-   **When false `AVG` failures occur**: When `scale_avg >= 9` (`s >= 5` and, if
    `p > 34`, `p - s <= 29`), the max rounding error (`<= 5e-10`) stays below
    `1e-9`. When **`scale_avg < 9`**—which holds for all `DECIMAL(p, s)` with
    **`s < 5`** (`scale_avg` in `4..8`) and wide decimals with **`p > 34` and
    `p - s > 29`**—the `HALF_UP` rounding delta can reach `0.5 * 10^-scale_avg`
    (`5e-9` to `5e-5`). Whenever the column mean is small enough that this
    rounding delta exceeds `|AVG| * 1e-9 + 1e-9` (i.e.,
    `|AVG| < 0.5 * 10^(9 - scale_avg)`, such as rates, percentages, or moderate
    quantities), `AVG` fails even when every row is 100% identical (`COUNT`,
    `MIN`, `MAX`, `SUM`, and `DATA` all pass with `0` mismatches).
    -   *Example*: On `discount_pct DECIMAL(5, 2)` (`NUMERIC(5, 2)` in BigQuery)
        across 83 identical rows with `SUM = 315.00`, Databricks returns
        `3.795181` (scale 6) vs. BigQuery `3.795180723` (`NUMERIC` scale 9;
        `3.795180722892...` as `BIGNUMERIC`), a `2.77e-7` delta that exceeds the
        `~4.8e-9` default threshold and causes
        `Aggregate: COMPLETED_WITH_MISMATCHES` (or overall `Status: HEALED` when
        `|diff| < 1e-6`; see `SKILL.md`,
        `Outputs & Analyzing Validation Results`).
-   **Snowflake `FLOAT` / `DOUBLE` columns**: Binary floating-point values are
    approximate; configure `aggregate.tolerance: 0.0001`.

#### How to Configure `aggregate.tolerance` Safely

Set scalar `columnSettings.columns.<col>.aggregate.tolerance` to
**`10^-scale_avg`** (`10^-(s+4)` when `p <= 34`: `s = 0` -> `0.0001`, `s = 1` ->
`0.00001`, `s = 2` -> `0.000001`, `s = 3` -> `0.0000001`, `s = 4` ->
`0.00000001`; or `10^-max(38 - (p - s), min(s + 4, 6))` when `p > 34` and
`p - s > 29`):

```yaml
tables:
  - sourceTable: { connection: sourcesilver, name: clean_orders }
    targetTable: { connection: targetsilver, name: clean_orders }
    columnSettings:
      columns:
        # Databricks AVG(DECIMAL(5, 2)) rounds to scale 6 (s + 4);
        # 10^-(2+4) = 0.000001 absorbs AVG rounding while keeping SUM/MIN/MAX exact.
        discount_pct:
          aggregate:
            tolerance: 0.000001
```

-   **Preserves sensitivity to real data bugs**: Every value (and thus `SUM`,
    `MIN`, and `MAX`) of a `DECIMAL(p, s)` column is an integer multiple of
    `10^-s`, and `COUNT` has integer step `1`. Because
    `10^-(s+4) = 10^-4 * 10^-s << 10^-s`, single-slice `COUNT`, `SUM`, `MIN`,
    and `MAX` checks still require exact `10^-s` equality (in multi-slice
    rollup, `AggregateRollupCalculator` scales `SUM` tolerance by
    `totalTableRowCount`, so `MIN`, `MAX`, `COUNT`, per-slice `SUM`, and the
    `DATA` pillar remain exact while `AVG` is recomputed from `SUM / COUNT`).
-   **Wide-decimal caveat (`scale_avg = s`, i.e. `DECIMAL(38, s)` with
    `s in {6, 7, 8}`)**: When `scale_avg = s`, setting `aggregate.tolerance` to
    `10^-scale_avg` equals the column's `10^-s` unit step and would mask 1-unit
    `SUM`, `MIN`, or `MAX` differences. Leave `aggregate.tolerance` unset on
    those columns and instead verify an `AVG`-only mismatch in `results.json`
    (`|aggregateStats.<col>_AVG.diff| <= 0.5 * 10^-scale_avg` with `COUNT` and
    `SUM` `diff = 0`).
-   **Scope and configuration rules**:
    -   Always use scalar `aggregate.tolerance` (not `tolerances.numeric`, which
        multi-slice rollup ignores).
    -   Prefer per-column `columns.<col>.aggregate.tolerance` over table-level
        `columnSettings.aggregate.tolerance` when a table mixes decimal scales
        (a table-wide `0.0001` for `DECIMAL(10, 0)` exceeds the `10^-6` unit of
        `DECIMAL(18, 6)` on the same table). Use table-level
        `columnSettings.aggregate.tolerance` only when every numeric column on
        the table satisfies `10^-s >> tolerance`.
    -   Do **not** set cell-level `columns.<col>.tolerance` / `precision`
        (relaxes row-level `DATA` checks and multiplies single-slice `SUM`
        tolerance by `COUNT`) or `transformExpression` (wraps *inside*
        `AVG(<expr>)`, which cannot alter Databricks' `AVG` output scale and
        modifies `DATA`/`SUM`/`MIN`/`MAX`).
    -   After adding `aggregate.tolerance` for an `AVG`-only mismatch, re-verify
        quickly with
        `run validate <config> --table <source_table_name> --aggregate`.

## Limiting Comparison Scope (Filters & Partitioning)

To validate extremely large tables efficiently, avoid OOM issues, or compare
only a subset of data (e.g., a specific date range or active partition), limit
the validation scope using **`whereClause`** or **`partitioning`**.

### 1. SQL Filters (`whereClause`)

You can apply a custom SQL filter at the table entry level (shared across both
source and target) or individually on `sourceTable` and `targetTable`. (There is
no root-level `whereClause` key.)

> [!WARNING] **Filtering on `DATE` and `TIMESTAMP` Columns (`0.7.22`)** During
> the `DATA` pillar, the BQMS Validation CLI loads sampled source rows into a
> temporary BigQuery `sampleTable` where temporal columns (`DATE`, `TIMESTAMP`,
> `DATETIME`, `TIME`) are stored as `STRING` (and in `CSV` staging mode, all
> columns are `STRING`), then splices the effective target filter
> (`targetTable.whereClause`, or table-level `whereClause` when
> `targetTable.whereClause` is unset) into **both** the `sampleTable` (`STRING`)
> and `targetTable` (native BigQuery types) subqueries when creating the joined
> comparison table:
>
> -   **Uncast typed literals fail joined-table creation**:
>     `whereClause: "order_date = DATE '2025-01-01'"`,
>     `created_at >= TIMESTAMP '2025-01-01 00:00:00'`, or
>     `order_date = CURRENT_DATE()` fails on `sampleTable` with
>     `No matching signature for operator = for argument types: STRING, DATE`
>     (or `STRING, TIMESTAMP`).
> -   **Uncast space-separated `TIMESTAMP` strings cause false mismatches**:
>     `created_at >= '2025-01-01 12:00:00'` compares lexicographically against
>     Parquet's ISO-8601 `'T'` format (`'2025-01-01T10:30:00.000000'`) on
>     `sampleTable` (`'T' > ' '`), including rows that `targetTable` excludes.
> -   **Recommended cross-dialect pattern**: Explicitly cast temporal columns
>     with `CAST(<col> AS DATE)` or `CAST(<col> AS TIMESTAMP)` (or
>     `CAST(<col> AS STRING)` for ISO `'YYYY-MM-DD'` date equality). These casts
>     evaluate identically across Databricks Spark SQL, Snowflake, BigQuery
>     `sampleTable` (`STRING`), and BigQuery `targetTable` (`DATE` /
>     `TIMESTAMP`).

#### A. Table-Level Shared Filter

Applies the same SQL filter to the source query, the staged `sampleTable`, and
the target query:

```yaml
tables:
  - sourceTable:
      name: old_users_table
    targetTable:
      name: migrated_users_table
    # Explicit CAST works on source, STRING staging sampleTable, and targetTable
    whereClause: "CAST(created_at AS TIMESTAMP) >= TIMESTAMP '2025-01-01 00:00:00'"
```

#### B. Table-Specific Filters (Overrides)

Useful when the source and target systems require dialect-specific filtering
expressions (`sourceTable.whereClause` runs only on the source database, whereas
`targetTable.whereClause` runs on **both** BigQuery `sampleTable` and
`targetTable`; because `sampleTable` retains source column names, any column
referenced in `targetTable.whereClause` during `DATA` validation must have the
same name on both sides):

```yaml
tables:
  - sourceTable:
      name: old_users_table
      whereClause: "order_date = DATE '2025-01-01'" # Runs only on source (Databricks/Snowflake)
    targetTable:
      name: migrated_users_table
      # Runs on both BigQuery sampleTable (STRING) and targetTable (DATE)
      whereClause: "CAST(order_date AS DATE) = DATE '2025-01-01'"
```

### 2. Table Partitioning & Slicing

If you need to execute comparison in parallel batches across chunks/partitions
rather than a single giant scan, configure the `partitioning` settings. The
service will divide the table into logical slices based on the specified column.

```yaml
tables:
  - sourceTable:
      name: old_users_table
    targetTable:
      name: migrated_users_table
    partitioning:
      type: INTEGER_RANGE # The partitioning strategy
      column: customer_id # Column used to compute slice boundaries
      partitionSize: 1000000 # Maximum row count per parallel slice
```
