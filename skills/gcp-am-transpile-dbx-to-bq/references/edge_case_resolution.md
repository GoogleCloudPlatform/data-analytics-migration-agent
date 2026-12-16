# Edge Case Resolution Matrix

This reference provides deterministic resolution rules for Databricks PySpark,
Spark SQL, and notebook constructs encountered during `dbt-bigquery`
transpilation.

## Contents

-   [1. Workload Routing: External System Ingestion vs. Bucket File Loads vs. BigQuery ELT](#1-workload-routing-external-system-ingestion-vs-bucket-file-loads-vs-bigquery-elt)
-   [2. Procedural Python & Notebook Control Flow](#2-procedural-python-notebook-control-flow)
-   [3. Databricks / Delta Administrative Commands & Materialized Views](#3-databricks-delta-administrative-commands-materialized-views)
    -   [3.1 Databricks Materialized Views & Chained MV-on-MV](#31-databricks-materialized-views-chained-mv-on-mv)
-   [4. Dialect & Type Precision Edge Cases (Post-BQMS Verification)](#4-dialect-type-precision-edge-cases-post-bqms-verification)
-   [5. ANSI vs. Non-ANSI Mode & BQMS Bug Remediation Map](#5-ansi-vs-non-ansi-mode-bqms-bug-remediation-map)
    -   [5.1 SQLFrame & dbt-Specific Post-BQMS Supplements](#51-sqlframe-dbt-specific-post-bqms-supplements)

## 1. Workload Routing: External System Ingestion vs. Bucket File Loads vs. BigQuery ELT

| Source Construct | Category | Resolution Action |
| :--- | :--- | :--- |
| `spark.read.jdbc(...)` / `.format("jdbc")` | **Category 1: External System Ingestion** | **Skip dbt conversion**—even if the script transforms the DataFrame and writes to BigQuery. Delegate the entire notebook/script to `gcp-am-migrate-dbx-jupyter-notebook` or `gcp-am-migrate-dbx-python-file` targeting **Dataproc Spark Serverless**. |
| `spark.read.format("snowflake")` | **Category 1: External System Ingestion** | **Skip dbt conversion**. Route to **Dataproc Spark Serverless** (`gcp-am-migrate-dbx-jupyter-notebook` / `gcp-am-migrate-dbx-python-file`). |
| `requests.get(...)` / REST APIs $\rightarrow$ `spark.createDataFrame(data)` | **Category 1: External System Ingestion** | **Skip dbt conversion**. Route to **Dataproc Spark Serverless**. |
| `spark.readStream` / Kafka / EventHubs / Auto Loader (`cloudFiles`) | **Category 1: External System Ingestion** | **Skip dbt conversion** (unless the notebook mixes continuous streaming or external dispatch with standalone batch `@dlt.table` transforms over catalog tables, in which case apply the **Partial Split (Cat 1 + Cat 3)** row below). Route to **Dataproc Spark Serverless** (or Dataflow). |
| ML training / clustering / optimization (`pyspark.ml`, `lightgbm`, `xgboost`, `optuna`, `hdbscan`, `scikit-learn`) | **Category 1: ML / Non-SQL Compute** | **Skip dbt conversion**. Route to **Dataproc Spark Serverless** (or Vertex AI). |
| `spark.createDataFrame(dynamic_driver_list)` | **Category 1: External System Ingestion** | **Skip dbt conversion** if the list is computed dynamically on the driver from external state. (If it is a small static constant lookup table, convert it to a `seeds/<name>.csv` dbt seed or inline `UNNEST([STRUCT(...)])`). |
| `spark.read.parquet(...)` / `orc` / `avro` / `csv` / `json` from `s3://`, `abfss://`, `gs://`, `/mnt/...`, `/Volumes/...` | **Category 2: Bucket File Load** | **Translate to BigQuery + dbt**. Map path to `gs://` via `fs-mappings.json` (`mappings/fs-mappings.json` or `migration/fs-mappings.json`). Load into BigQuery via `LOAD DATA INTO` (`macros/gcs_loads.sql`) or declare a BigQuery External Table in `models/sources.yml`. Convert downstream DataFrame chains in the script into dbt models. |
| `spark.table(...)` / `spark.sql(...)` / `DeltaTable.forName(...)` on Bronze, Silver, or Gold tables | **Category 3: BigQuery ELT** | **Translate to BigQuery + dbt**. Extract SparkSQL via `sqlframe` for PySpark DataFrames, or extract native **Databricks SQL** directly from `%sql` cells / `spark.sql(...)` / `.sql` files; send both to `gcp-am-translate-sql` (noting Databricks dialect for native SQL) and author `dbt-bigquery` models. |
| Compressed archives (`ZipFile`, `gzip`, `subprocess` gunzip/unzip on Volumes/GCS) | **Category 2 (Partial)** | Map archive extraction to Cloud Run / Composer (or native BigQuery `LOAD DATA` for gzipped CSV/JSON), declare the staged table in `sources.yml`, convert downstream ELT to dbt models, and log the upstream decompression boundary in `## Warnings`. |
| Mixed SQL + HTTP/webhook/email (`requests.post`, SMTP) or `@dlt.table` + `readStream` | **Partial Split (Cat 1 + Cat 3)** | Extract pure SQL/DataFrame validation, aggregation, and batch/incremental DLT transforms into dbt models/tests; route HTTP/webhook/email dispatch and continuous streaming triggers to Category 1 (Cloud Run / Composer / Dataflow / Dataproc) and record the split in `## Warnings`. |

## 2. Procedural Python & Notebook Control Flow

| Construct | Resolution Pattern |
| :--- | :--- |
| **`dbutils.widgets.get("param")` / `sys.argv` / `os.environ`** | Extract each branch as a separate DataFrame pipeline in `sqlframe`, translate each branch's SparkSQL via BQMS, and wrap the branches in a Jinja `if`/`else`/`endif` block evaluating `{{var('param')}}` in the dbt model. |
| **Static Python `for` Loops (`df.withColumn(...)` in loop)** | Execute the loop directly on the `sqlframe` DataFrame in the extraction script (which unrolls the expressions into a single `SELECT`), or convert to a Jinja `for` loop in the dbt model. |
| **`df.count() == 0` / Empty Table Early Exit (`dbutils.notebook.exit`)** | Standard SQL `SELECT` queries over an empty table naturally produce 0 rows in `CREATE OR REPLACE TABLE` or `MERGE INTO`. Convert data-quality assertions (`raise ValueError(...)`) into dbt generic or singular tests (`tests/<assert_name>.sql`). |
| **`df.collect()` / `.first()[0]` Scalar Watermark Lookup** | When a notebook queries `MAX(updated_at)` via `.collect()[0][0]` and filters `F.col("updated_at")` > `max_ts`: replace the two-step driver roundtrip with a single SQL watermark subquery (`COALESCE(MAX(updated_at),...)`) reading from `{{this}}` inside an `is_incremental()` Jinja block in the dbt incremental model. |
| **`%run ./shared_utils`** | Read the referenced notebook (`shared_utils.ipynb` / `.py`), inline its Python helper functions into the `sqlframe` extraction script, and convert any shared SQL/UDF helpers into reusable dbt macros in `macros/`. |
| **`%scala` Spark Cells** | Translate the Scala DataFrame chain (`df.filter($"col" === "val")`) into the equivalent Python `sqlframe` DataFrame chain or SparkSQL query, then pass through BQMS. |
| **`%sql` Cells & Native `spark.sql(...)` Queries** | Extract the native **Databricks SQL** statement directly (noting it is Databricks SQL dialect so there is no confusion between `sqlframe` SparkSQL and Databricks SQL): route `SELECT`, `CREATE TABLE AS SELECT`, `CREATE [OR REFRESH] MATERIALIZED VIEW` (stripping `OR REFRESH` / `SCHEDULE ...` first), and `MERGE INTO` through BQMS (`gcp-am-translate-sql` with `sourceDialect="SparkSQL"`), and apply administrative DDL rules below. |

## 3. Databricks / Delta Administrative Commands & Materialized Views

| Databricks Command | BigQuery / dbt Equivalent |
| :--- | :--- |
| `VACUUM table RETAIN 168 HOURS` | **Omit**. BigQuery manages storage garbage collection and time-travel automatically. |
| `OPTIMIZE table ZORDER BY (col1, col2)` | **Convert to `cluster_by`**. Add `cluster_by=['col1','col2']` (up to 4 columns) in the target dbt model's `{{config(...)}}`, and strip any outer/top-level `ORDER BY` clause on the model query (`Result of ORDER BY queries cannot be clustered`). |
| `ANALYZE TABLE table COMPUTE STATISTICS` | **Omit**. BigQuery automatically maintains table statistics. |
| `ALTER TABLE table SET TBLPROPERTIES (...)` | Map table descriptions (`'comment'`) to `schema.yml` with `+persist_docs`, and partition expiration rules to `hours_to_expiration` or `partition_expiration_days` inside `{{config(...)}}`. |
| `CACHE TABLE` / `df.cache()` / `df.persist()` | **Omit** in `sqlframe` extraction. If a cached DataFrame is referenced by multiple downstream outputs, materialize it as an intermediate dbt staging table (`materialized='table'`) so BigQuery does not recompute the subgraph multiple times. |

### 3.1 Databricks Materialized Views & Chained MV-on-MV

Databricks Materialized Views (`CREATE [OR REFRESH] MATERIALIZED VIEW`,
`CREATE OR REFRESH LIVE TABLE`, `@dlt.table`, `@dp.materialized_view`) are
pipeline-refreshed Delta tables supporting Medallion chaining (`MV_1 -> MV_2`),
unrestricted Spark SQL, and `SCHEDULE` clauses. BigQuery `MATERIALIZED VIEW`s
**cannot reference another `MATERIALIZED VIEW`** (directly or via a logical
`VIEW`, even with `allow_non_incremental_definition = true`), reject
`CURRENT_DATE()` / `CURRENT_TIMESTAMP()` and UDFs, and require `max_staleness`
on non-incremental SQL (outer joins, windows, `UNION`).

1.  **Upstream / Chained MVs & Complex SQL $\rightarrow$ `table` or
    `incremental`**: Because dbt orchestrates the DAG refresh, map any MV read
    by a downstream MV—or using outer joins, windows, UDFs, `CURRENT_DATE()`, or
    zero-staleness semantics—to `materialized='table'` (or
    `materialized='incremental'` when a deterministic watermark / `unique_key`
    or partition-overwrite boundary exists).
2.  **Leaf-Only Native `materialized_view` (Optional)**: Use
    `materialized='materialized_view'` (`enable_refresh=True`,
    `refresh_interval_minutes=...`) **only** for an unchained leaf MV whose
    BigQuery inputs are physical tables (`source` tables or
    `table`/`incremental` dbt models—converting upstream `MV_1` to `table` makes
    `MV_1` a valid base table for leaf `MV_2`), whose SQL satisfies BigQuery MV
    rules, and where BI query-rewrite or background auto-refresh is desired.
3.  **Schedules & Refresh Statements**: Strip `OR REFRESH` and
    `SCHEDULE [CRON ... | EVERY ...]` from model SQL (move cadence to Cloud
    Composer / dbt job scheduling) and omit standalone
    `REFRESH MATERIALIZED VIEW` statements (handled by `dbt run` / `dbt build`,
    or `CALL BQ.REFRESH_MATERIALIZED_VIEW(...)` for native leaf MVs).
4.  **Log Architectural Mitigation for User Visibility**: Whenever a Databricks
    MV is converted to `table` / `incremental` or its `SCHEDULE` clause is
    externalized, record a canonical mitigation entry in the active migration
    plan (`migration/docs/<scope>/<slug>.plan.md`, or
    `migration/dbt_transpilation_plan.md` in ad-hoc standalone runs) under
    `## Warnings`, surface it in the chat summary, and—when `action_ledger/` is
    active—persist it via `gcp-am-action-ledger` (`log_action` `--state_change`

    +   `--data.warnings`) so users can inspect the architectural change later:

    ```json
    {
      "severity": "MEDIUM",
      "category": "PROPRIETARY_SQL_EXTENSION",
      "artifact": "source/sql/silver_orders_mv.sql",
      "limitation": "Databricks MATERIALIZED VIEW is referenced by downstream MV gold_revenue_mv (BigQuery forbids MV-on-MV) and defines SCHEDULE CRON",
      "mitigation": "Converted silver_orders_mv to dbt materialized='table' (physical BigQuery table) and externalized refresh cadence to dbt/Composer orchestration",
      "status": "MITIGATED"
    }
    ```

## 4. Dialect & Type Precision Edge Cases (Post-BQMS Verification)

After running SQL translation in Step 3 (`gcp-am-translate-sql`), verify the
following high-frequency SparkSQL-to-BigQuery edge cases:

1.  **High-Scale Decimals (`DECIMAL(p, s)` where $s > 9$ or $p > 29$)**:
    *   BigQuery `NUMERIC` supports up to precision 38 and scale 9
        (`max(p - s) <= 29`).
    *   Cast any `DECIMAL(38, 10)` or `DECIMAL(38, 18)` column to `BIGNUMERIC`
        in BigQuery SQL.
2.  **`LATERAL VIEW [OUTER] EXPLODE(arr) t AS elem`**:
    *   Verify translation to `CROSS JOIN UNNEST(arr) AS elem` (or
        `LEFT JOIN UNNEST(arr) AS elem` for `LATERAL VIEW OUTER EXPLODE`).
    *   For `POSEXPLODE(arr) t AS pos, elem`, use
        `CROSS JOIN UNNEST(arr) AS elem WITH OFFSET AS pos`.
3.  **Zero `bqutil.fn.*` Public Dataset Dependencies**:
    *   Enterprise BigQuery environments inside VPC Service Controls (VPC-SC)
        often block external `bqutil.fn.*` datasets. Replace any `bqutil.fn.*`
        references with pure built-in GoogleSQL expressions:
        *   `degrees(x)` $\rightarrow$ `((x) * 180.0 / ACOS(-1))`
        *   `radians(x)` $\rightarrow$ `((x) * ACOS(-1) / 180.0)`
        *   `bround(x, d)` $\rightarrow$
            `ROUND(CAST(x AS NUMERIC), d, 'ROUND_HALF_EVEN')` (or `BIGNUMERIC`;
            cast back to `FLOAT64` if the target column type is `FLOAT64`, as
            BigQuery's 3-argument `ROUND` with `'ROUND_HALF_EVEN'` only accepts
            `NUMERIC`/`BIGNUMERIC`)
        *   `array_distinct(arr)` $\rightarrow$ `IF(arr IS NULL, NULL,
            ARRAY(SELECT elem FROM (SELECT elem, MIN(off) AS first_off FROM
            UNNEST(arr) AS elem WITH OFFSET off GROUP BY elem) ORDER BY
            first_off))`
4.  **Column Case Sensitivity**:
    *   Both SparkSQL and BigQuery column identifiers are case-insensitive by
        default, whereas Python dictionary keys in dbt unit tests (`_test.yml`)
        match column names returned by BigQuery. Keep output column aliases
        consistent (`snake_case`) across `models/<layer>/<model>.sql`,
        `schema.yml`, and `<model>_test.yml`.
5.  **BQMS Table Alias Stripping & BigQuery Relation Aliasing Rules**:
    *   When `bqms` (`translate_query`) translates
        `FROM bronze.raw_market_ticks AS raw_market_ticks`, its SQL
        pretty-printer strips the table alias whenever the alias is identical to
        the table name (`FROM bronze.raw_market_ticks`), while retaining
        table-qualified column references (`raw_market_ticks.ticker`) in
        `SELECT` and `WHERE`. When `dbt test --select "test_type:unit"` replaces
        `{{ source('bronze', 'raw_market_ticks') }}` with mock CTE
        `__dbt__cte__raw_market_ticks`, an unaliased relation fails with
        `Database Error: Unrecognized name: raw_market_ticks`.
    *   **Resolution (3 Rules)**:
        1.  **Restore stripped table-name aliases**: Whenever a query references
            `<table_name>.<col>` (e.g., `sqlframe` output after BQMS stripped
            `AS <table_name>`), restore explicit ``AS `<table_name>` `` after
            `{{ source(...) }}` / `{{ ref(...) }}` (e.g.,
            `FROM {{ source('bronze', 'ticks') }} AS ticks`).
        2.  **Preserve existing short aliases without double-aliasing**: When
            native Databricks SQL already defines a short alias
            (`FROM bronze.orders o` or `JOIN silver.users AS u`), keep that
            single alias (`FROM {{ source('bronze', 'orders') }} AS o`)—never
            emit invalid double aliases like ``AS `orders` o``.
        3.  **Avoid whole-row `STRUCT` column shadowing**: In BigQuery
            GoogleSQL, a table or alias identifier in scope resolves to a
            whole-row `STRUCT<...>` if an unqualified expression matches both a
            column name and the relation alias. For example,
            `SELECT SUM(daily_revenue)` over
            ``FROM {{ ref('daily_revenue') }} AS `daily_revenue` `` fails with
            `No matching signature for aggregate function SUM. Argument types:
            STRUCT<...>`. Whenever a source/model name matches one of its column
            names, either alias the relation to a distinct short identifier
            (`FROM {{ ref('daily_revenue') }} AS dr` with
            `SUM(dr.daily_revenue)`) or qualify every column reference
            (``SUM(`daily_revenue`.daily_revenue)``).
6.  **SQLFrame `optimize=True` Inlines Non-Deterministic `F.rand()` Projections
    Twice**:
    *   Pass `optimize=False` to `df.sql(dialect="spark", optimize=False)`
        whenever a query contains `F.rand()`, `F.uuid()`, or
        `F.monotonically_increasing_id()` so SQLFrame keeps each projection step
        in its own CTE (`WITH t1 AS (...)`), evaluating `RAND()` once per row.
7.  **BQMS Rate Limits on Multi-Model Corpora (`HTTP 429`)**:
    *   Submitting >6 parallel `translate_query` + `get_translation` polling
        loops to `https://bigquerymigration.googleapis.com/mcp` triggers
        `HTTP Error 429: Too Many Requests`.
    *   **Resolution**: Combine all `SELECT` statements separated by
        `SELECT "__BQMS_MODEL_START_<model_name>__" AS bqms_marker;` behind a
        single shared `CREATE TABLE` DDL header to translate the entire model
        corpus in one single BQMS translation call with zero rate-limit errors.
8.  **Leading-Digit Column Identifiers**:
    *   Databricks permits column aliases starting with a digit (e.g.,
        `` `7d_moving_avg_revenue` ``), whereas BigQuery table creation requires
        column names to start with a letter or underscore (normalize to
        `` `_7d_moving_avg_revenue` ``).
9.  **Top-Level `ORDER BY` on Clustered or Partitioned Tables**:
    *   Databricks notebooks and SQL scripts frequently end
        `CREATE OR REPLACE TABLE` or `.orderBy(...).write.saveAsTable(...)`
        pipelines with a top-level `ORDER BY`. In BigQuery, `CREATE [OR REPLACE]
        TABLE ... CLUSTER BY ... AS SELECT ... ORDER BY ...` fails with
        `400 Bad Request: Result of ORDER BY queries cannot be clustered` (and
        BigQuery tables do not preserve unclustered query sort order).
    *   **Resolution**: Strip any outer/top-level `ORDER BY` clause on `table`
        and `incremental` models—especially whenever `cluster_by` or
        `partition_by` is configured—while preserving `ORDER BY` inside window
        `OVER (...)` specifications, `ARRAY_AGG(... ORDER BY ...)`, and
        `ORDER BY ... LIMIT N` subqueries.
10. **Spark `F.round(DOUBLE, scale)` vs. BigQuery `ROUND(FLOAT64, scale)`
    Midpoint Rounding**:

    *   Spark `F.round(doubleCol, scale)` converts IEEE-754 `double` values via
        Java `BigDecimal.valueOf(d)` (shortest decimal string representation)
        with `HALF_UP`, whereas BigQuery `ROUND(FLOAT64, scale)` rounds the raw
        binary `FLOAT64` significand. For binary-inexact decimal midpoints—such
        as `(274.33 + 274.84) / 2`, whose IEEE-754 `FLOAT64` value is
        `274.58499999999998` (`274.585` in decimal string form)—Spark produces
        `274.59` while BigQuery `ROUND(..., 2)` produces `274.58`.
    *   **Resolution**: When exact Spark `HALF_UP` midpoint parity on `DOUBLE` /
        `FLOAT64` expressions is required for row-level validation, translate
        `round(double_expr, scale)` to:

        ```sql
        CAST(
          ROUND(
            SAFE_CAST(CAST(double_expr AS STRING) AS BIGNUMERIC),
            scale,
            'ROUND_HALF_AWAY_FROM_ZERO'
          ) AS FLOAT64
        )
        ```
11. **BigQuery External Table Pseudo-Columns (`_FILE_NAME`) Rewritten by BQMS**:

    *   When SparkSQL queries an external file-backed table's `_FILE_NAME`
        pseudo-column alongside non-external DDL headers, BQMS may sanitize it
        into `_reserved_file_name`, causing BigQuery and `dbt test` to fail with
        `Name _reserved_file_name not found inside <table>`.
    *   **Resolution**: During post-BQMS SQL synthesis, restore
        `\b_reserved_file_name\b` back to `_FILE_NAME` on external-table
        sources.

## 5. ANSI vs. Non-ANSI Mode & BQMS Bug Remediation Map

In the transpilation pipeline (`PySpark` $\rightarrow$
`SQLFrame(dialect="spark")` $\rightarrow$ `BQMS (sourceDialect="SparkSQL")`
$\rightarrow$ `BigQuery SQL`), `SQLFrame` (`dialect="spark"`) emits Spark 3.2+
syntax (standard operators `/`, `%`, `CAST`, `TO_DATE` plus explicit `TRY_*`
functions when `F.try_*` is used), while BQMS applies a mix of strict, safe, and
unimplemented translations:

1.  **Determine `ansi_enabled`**: Resolve the effective `ansi_enabled` flag
    (`true` vs. `false`) using `databricks-tools` (§4 Determining ANSI Mode) and
    pass it to `gcp-am-translate-sql`.
2.  **Apply SparkSQL Pre-BQMS Sanitization & Post-BQMS BigQuery Guardrails**:
    Follow the single authoritative SparkSQL-to-BigQuery reference of
    `gcp-am-translate-sql` that `SKILL.md` Step 3 loads (its §3 BigQuery
    Guardrails—covering `ansi_enabled` vs. always-strict function taxonomy,
    `TRY_CAST` / `?::` / `::`, `TRY_DIVIDE`, 3-arg `DATE_ADD` / `TIMESTAMPADD` /
    `DATEDIFF` / `TIMESTAMPDIFF`, `EXPLODE(MAP)` / `EXPLODE(SEQUENCE)`, `PIVOT`,
    `STACK`, `LEFT ANTI` / `LEFT SEMI JOIN`, `:name` aliases, post-BQMS
    diagnostic comments and `OR` precedence, and all ANSI/non-ANSI rules)
    together with its modular SQL pattern cards (`hof_filter.md`,
    `hof_exists_forall.md`, and `ddl_*.md`), which `SKILL.md` Step 3 also points
    to.

### 5.1 SQLFrame & dbt-Specific Post-BQMS Supplements

Apply these additional rules specific to `SQLFrame` (`dialect="spark"`) output
and `dbt-bigquery` models:

*   **Higher-Order Array Functions (`TRANSFORM`, `FILTER`, `EXISTS`,
    `FORALL`)**:
    *   For `FILTER`, `EXISTS`, and `FORALL`, follow the `hof_filter.md` and
        `hof_exists_forall.md` pattern cards of `gcp-am-translate-sql` that
        `SKILL.md` Step 3 points to (preserving `NULL` arrays and three-valued
        `NULL` predicate semantics).
    *   For `TRANSFORM(arr, x -> expr)` (or `(x, i) -> expr`), guard `NULL`
        input arrays so `NULL` does not become `[]` and preserve element order
        via `WITH OFFSET`: `IF(arr IS NULL, NULL, ARRAY(SELECT expr FROM
        UNNEST(arr) AS x WITH OFFSET off ORDER BY off))`.
*   **Array Manipulation (`ARRAY_COMPACT`, `ARRAY_DISTINCT`, `ARRAY_UNION`,
    `ARRAY_POSITION`)**:
    *   Guard `NULL` input arrays and preserve Spark's deterministic element
        ordering with `WITH OFFSET off ... ORDER BY off`:
        *   `ARRAY_COMPACT(arr)`: `IF(arr IS NULL, NULL, ARRAY(SELECT x FROM
            UNNEST(arr) AS x WITH OFFSET off WHERE x IS NOT NULL ORDER BY off))`
        *   `ARRAY_DISTINCT(arr)`: `IF(arr IS NULL, NULL, ARRAY(SELECT x FROM
            (SELECT x, MIN(off) AS first_off FROM UNNEST(arr) AS x WITH OFFSET
            off GROUP BY x) ORDER BY first_off))`
        *   `ARRAY_UNION(a, b)`: `IF(a IS NULL OR b IS NULL, NULL, ARRAY(SELECT
            x FROM (SELECT x, MIN(off) AS first_off FROM UNNEST(ARRAY_CONCAT(a,
            b)) AS x WITH OFFSET off GROUP BY x) ORDER BY first_off))`
        *   `ARRAY_POSITION(arr, v)`: `IF(arr IS NULL OR v IS NULL, NULL,
            IFNULL((SELECT off + 1 FROM UNNEST(arr) AS x WITH OFFSET off WHERE
            x = v ORDER BY off LIMIT 1), 0))`
*   **BigQuery `WITH RECURSIVE` vs. `dbt test --select "test_type:unit"`**:
    *   BigQuery only permits `WITH RECURSIVE` at the outermost statement level,
        whereas `dbt` unit tests wrap model SQL inside mock-CTE subqueries,
        failing with `WITH RECURSIVE is only allowed at the top level...`. For
        bounded-depth hierarchy traversals (such as org, account, or cost-center
        rollups with a known max depth), you may emit unrolled fixed-depth
        non-recursive `WITH` CTEs so `dbt` unit tests execute cleanly, **only
        if** you also:
        1.  Add a **depth-overflow guard** (e.g., a dbt singular test
            `tests/assert_<model>_hierarchy_depth.sql` asserting zero child rows
            remain unjoined beyond the final unrolled level, or a runtime
            `ERROR(...)` check) so deeper production hierarchies fail loudly
            instead of silently dropping rows.
        2.  Record a `MEDIUM` `DIALECT_SYNTAX_INCOMPATIBILITY` warning in
            `## Warnings` and `gcp-am-action-ledger` (`--data.warnings`)
            documenting the max unrolled depth and overflow guard.
    *   For unbounded hierarchies, keep `WITH RECURSIVE` in the model and verify
        it via integration/smoke queries (or isolate non-recursive downstream
        logic for dbt unit tests).
*   **Databricks `secret` / `try_secret` in `dbt-bigquery`**:
    *   **Never inline secrets into SQL via dbt `env_var()`** (which exposes
        plaintext in BigQuery audit logs, `INFORMATION_SCHEMA`, and compiled
        `target/` SQL). Use Cloud KMS `KEYS.KEYSET_CHAIN` for encryption keys,
        route external-auth workloads to Category 1 (Dataproc Serverless reading
        Secret Manager in memory), or use BigQuery Remote Functions (Cloud Run)
        fetching from Secret Manager via IAM at runtime.
