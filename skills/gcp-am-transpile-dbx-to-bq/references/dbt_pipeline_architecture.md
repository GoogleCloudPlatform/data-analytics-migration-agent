# DBT Pipeline Architecture & Synthesis Guide

This reference defines how the AI Agent structures and authors a
production-ready `dbt-bigquery` project from the translated BigQuery SQL
queries, converted UDFs, and harvested metadata.

## Contents

-   [1. Target Directory Location & Project Layout](#1-target-directory-location-project-layout)
    -   [Standard `dbt-bigquery` Directory Tree](#standard-dbt-bigquery-directory-tree)
-   [2. Migrating Cloud Storage Bucket File Loads (`parquet`, `orc`, `avro`, `csv`, `json`)](#2-migrating-cloud-storage-bucket-file-loads-parquet-orc-avro-csv-json)
-   [3. Materialization & Table Configuration Mapping](#3-materialization-table-configuration-mapping)
    -   [DeltaTable Merge to Incremental Model Mapping](#deltatable-merge-to-incremental-model-mapping)
    -   [Partitioning & Clustering Example](#partitioning-clustering-example)
    -   [Scalar Watermark Queries](#scalar-watermark-queries)
-   [4. Reconstructing Dynamic Control Flow (`var` Parameters)](#4-reconstructing-dynamic-control-flow-var-parameters)
    -   [Extraction & Mapping Pattern](#extraction-mapping-pattern)
-   [5. Metadata Persistence (`schema.yml` & `+persist_docs`)](#5-metadata-persistence-schemayml-persist_docs)
-   [6. Independent Subagent dbt Unit Test Generation (`<model>_test.yml`)](#6-independent-subagent-dbt-unit-test-generation-model_testyml)
    -   [Strict Subagent Isolation Protocol](#strict-subagent-isolation-protocol)
    -   [Unit Testing Gotchas](#unit-testing-gotchas)

## 1. Target Directory Location & Project Layout

Follow the workspace path convention defined in `gcp-da-migration` and
`databricks-migration/workspaces_migration.md`:

1.  **Check `migration/workspaces-migration.json`**: If an explicit
    `destination.sources.localPath` mapping exists for the source workspace or
    pipeline, place the generated dbt project there.
2.  **Default Path under `gcp/code/`**: Place the generated dbt project under:

    ```text
    gcp/code/<project_name>/
    ```

    *(Or at an explicit target path if specified by the user or calling skill.)*

### Standard `dbt-bigquery` Directory Tree

```text
gcp/code/<project_name>/
├── dbt_project.yml
├── profiles.yml                  # BigQuery target configuration
├── macros/
│   ├── get_custom_schema.sql         # Custom schema naming macro (avoids prefix concatenation)
│   ├── unit_test_schema_helpers.sql  # Offline unit-test fixture schema fallback (dbt-bigquery >= 1.8)
│   ├── udfs.sql                      # Jinja macros & Persistent UDF DDLs
│   └── gcs_loads.sql                 # Optional LOAD DATA / external table helpers
└── models/
    ├── sources.yml               # Upstream BigQuery tables & GCS external tables
    ├── bronze/                   # Optional file-load staging models
    │   ├── <model>.sql
    │   └── schema.yml
    ├── silver/
    │   ├── <model>.sql
    │   ├── schema.yml            # Column descriptions + generic data tests
    │   └── <model>_test.yml      # Independent subagent dbt unit tests
    └── gold/
        ├── <model>.sql
        ├── schema.yml
        └── <model>_test.yml
```

To prevent `dbt-bigquery` from prefixing custom `+schema` names with the default
profile dataset (e.g., `silver_gold`), include `macros/get_custom_schema.sql`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}
```

### Programmatic Scaffolding (`sources.yml` & Empty Datasets)

Never hand-author large `sources.yml` dictionaries inside an LLM response when
compiled relation YAMLs exist under `mappings/databricks/**/*.yaml` (skip
`tables.yaml`, which uses top-level `tables:`; each per-relation YAML uses keys
`sourceName`, `targetName`, and
`columns: [{targetName, targetType, sourceType}]`, as described by the
`gcp-am-map-tables` payload schema that `SKILL.md` links). Because `targetType`
and `sourceType` store `ARRAY`/`STRUCT` recursively in `elementType`/`fields`
and keep `precision`/`scale` in separate keys, **never copy `targetType.name` or
`sourceType.genericName` verbatim** (doing so emits invalid
`SAFE_CAST(null AS STRUCT)` in `get_fixture_sql` and drops `DECIMAL`/`NUMERIC`
precision). Format both recursively in one short Python script:

*   `models/sources.yml`: recursively format each column's `targetType` into a
    **BigQuery GoogleSQL type string**:
    *   `ARRAY` (`elementType`) -> `ARRAY<fmt_bq(elementType)>`
    *   `STRUCT` (`fields`) -> `STRUCT<f1 fmt_bq(t1), f2 fmt_bq(t2), ...>`
    *   `NUMERIC`/`BIGNUMERIC` with `precision` (and optional `scale`) ->
        `<NAME>(p, s)` (or `<NAME>(p)`), and `STRING`/`BYTES` with `precision`
        -> `<NAME>(p)`
    *   All other scalars -> uppercase `name` (`STRING`, `INT64`, `FLOAT64`,
        `BOOL`, `DATE`, `TIMESTAMP`, `DATETIME`, `JSON`, `INTERVAL`).
*   `table_mappings.json`: recursively format each column's `sourceType` into a
    Spark SQL type string for `sqlframe`'s `spark.catalog.add_table(...)` (§1 of
    the `sqlframe` guide that `SKILL.md` lists) (`Array`/`elementType` ->
    `ARRAY<...>`, `STRUCT`/`fields` -> `STRUCT<f1: T1, ...>`, `NUMERIC` with
    `precision`/`scale` -> `DECIMAL(p, s)`, `VARCHAR` without `precision` ->
    `STRING` or `VARCHAR(p)` with `precision`, `INTEGER` -> `INT`, etc.):

```json
{
  "bronze.trades_raw": {
    "targetName": "my-project.bronze.trades_raw",
    "columns": {"trade_id": "STRING", "quantity": "BIGINT"}
  }
}
```

For the `development: true` target environment in `gcp/environments.yaml` (ask
the user before creating datasets in any non-development project), check whether
each target dataset exists before creating it (can be parallelized via
`ThreadPoolExecutor`):

```bash
bq --headless --location=<location> show <project>:<dataset> >/dev/null 2>&1 || \
  bq --headless --location=<location> mk -d <project>:<dataset>
```

## 2. Migrating Cloud Storage Bucket File Loads (`parquet`, `orc`, `avro`, `csv`, `json`)

When a Databricks script reads files from cloud buckets, DBFS mounts, or Unity
Catalog Volumes (`spark.read.parquet("abfss://...")`,
`spark.read.csv("/mnt/raw/...")`, `spark.read.json("/Volumes/...")`,
`spark.read.orc(...)`, `spark.read.avro(...)`):

1.  **Map the Storage Path**: Look up or author path mappings in
    `mappings/fs-mappings.json` (or `fs-mappings.json` /
    `migration/fs-mappings.json`, see `gcp-am-generate-spark-fs-mappings`) using
    the nested `filesystem_mappings` schema expected by
    `gcp_spark_utils.mapper`:

    ```json
    {"<region>": {"<workspace_name>": {"filesystem_mappings": [
      {
        "source_uri": "<abfss|dbfs|/Volumes/...>",
        "gcp_uri": "gs://<target-bucket>/<path>",
        "source_mount": "<optional /mnt/... or ''>",
        "description": "<purpose>"
      }
    ]}}}
    ```

    Validate JSON syntax with `python3 -m json.tool mappings/fs-mappings.json`
    and validate the mapping schema with
    `gcp-spark-utils-mapper-cli --mapping_file=mappings/fs-mappings.json`
    (accepts flags only—no positional path argument). A valid populated file
    with URI schemes (`abfss://`, `s3://`, `dbfs:/`) or `source_mount` entries
    prints non-empty Spark configuration JSON, whereas `{}` signals that zero
    ViewFS/RouterFS mappings were parsed (for example, an empty or wrong-schema
    file—re-check the nested `<region>/<workspace>/filesystem_mappings`
    structure; never inspect `gcp_spark_utils` site-packages or run `--help`
    discovery probes).
2.  **Select the BigQuery Ingestion Pattern**:

    *   **Option A [for one time loads] — Native BigQuery `LOAD DATA INTO`**:
        Use native BigQuery `LOAD DATA OVERWRITE ... FROM FILES (...)` or a dbt
        macro (`macros/gcs_loads.sql`) invoked via `dbt run-operation` or a
        model `pre_hook` to load files into a native BigQuery bronze table:

        ```sql
        {% macro load_gcs_files(target_table, gcs_uri, file_format) %}
          LOAD DATA OVERWRITE {{ target_table }}
          FROM FILES (
            format = '{{ file_format }}',
            uris = ['{{ gcs_uri }}']
          );
        {% endmacro %}
        ```
    *   **Option B [for repeated loads] — BigQuery External Table in
        `models/sources.yml`**: Declare the GCS files as an external source
        table and reference it in downstream dbt models via
        `{{ source('raw_gcs', '<table_name>') }}`:

        ```yaml
        version: 2
        sources:
          - name: raw_gcs
            database: "{{ env_var('DBT_GCP_PROJECT') }}"
            schema: bronze_raw
            tables:
              - name: clickstream_events
                description: "Raw parquet files migrated from cloud storage bucket."
                external:
                  location: "gs://my-migrated-bucket/raw/clickstream/*.parquet"
                  options:
                    format: PARQUET
        ```
3.  **Translate Downstream Transformations**: Any PySpark transformations
    applied to the loaded DataFrame in the same notebook are translated via
    `sqlframe` into a standard dbt model reading from
    `{{ source('raw_gcs', '<table_name>') }}`.

## 3. Materialization & Table Configuration Mapping

Map every Databricks write boundary to its equivalent `dbt-bigquery`
`{{ config(...) }}` block:

| Databricks / PySpark Write Pattern | `dbt-bigquery` `config(...)` |
| :--- | :--- |
| `df.write.mode("overwrite").saveAsTable("cat.sch.tbl")` / `CREATE OR REPLACE TABLE` | `materialized='table'` |
| `CREATE [OR REFRESH] MATERIALIZED VIEW` / `CREATE OR REFRESH LIVE TABLE` / `@dlt.table` / `@dp.materialized_view` | `materialized='table'` (or `'incremental'`; see `edge_case_resolution.md` §3.1 for chained MV-on-MV & mitigation logging) |
| `DeltaTable.forName(...).merge(...)` / `MERGE INTO` (including hybrid `if ... tableExists(...): DeltaTable.merge(...) else: df.write.mode("overwrite").saveAsTable(...)`) | `materialized='incremental', incremental_strategy='merge', unique_key=['...']` |
| `INSERT OVERWRITE TABLE ... PARTITION (...)` / `.option("replaceWhere", ...)` | `materialized='incremental', incremental_strategy='insert_overwrite', partition_by={...}` |
| `df.write.mode("append").saveAsTable("cat.sch.tbl")` / `df.write.insertInto(...)` | `materialized='incremental', incremental_strategy='merge'` (omit `unique_key` so `dbt-bigquery` compiles `MERGE ... ON FALSE WHEN NOT MATCHED THEN INSERT`, which performs a pure append; note that `incremental_strategy='append'` is invalid in `dbt-bigquery`) |
| `df.createOrReplaceGlobalTempView(...)` / `CREATE VIEW` / `@dlt.view` | `materialized='view'` (or `materialized='ephemeral'` for intra-notebook temp views) |

### DeltaTable Merge to Incremental Model Mapping

When encountering a Delta `MERGE INTO` in PySpark — **including** hybrid
backfill/reload blocks such as `if target_date and
spark.catalog.tableExists(target_table): DeltaTable.forName(...).merge(...)
else: df.write.mode("overwrite").saveAsTable(...)` — **always** configure the
dbt model with
`materialized='incremental', incremental_strategy='merge', unique_key=['...']`
(do **not** use `materialized='table'`, because dbt's `incremental`
materialization natively executes `CREATE OR REPLACE TABLE` when the target
table does not yet exist or when `--full-refresh` is passed, and `MERGE INTO`
otherwise):

```python
target_tbl = DeltaTable.forName(spark, "silver.users")
(
    target_tbl.alias("t")
    .merge(df_updates.alias("s"), "t.user_id = s.user_id")
    .whenMatchedUpdate(set={"email": "s.email", "updated_at": "s.updated_at"})
    .whenNotMatchedInsertAll()
    .execute()
)
```

1.  Emit the source updates DataFrame SparkSQL via
    `df_updates.sql(dialect="spark", optimize=True)` and translate it to
    BigQuery GoogleSQL via `gcp-am-translate-sql` (or direct sqlframe BigQuery
    dialect compilation).
2.  Map the merge match keys and updated columns into the target model's
    `{{ config(...) }}`:

```sql
{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['user_id'],
    merge_update_columns=['email', 'updated_at']
  )
}}

SELECT
  user_id,
  email,
  updated_at
FROM {{ ref('stg_user_updates') }}
```

### Partitioning & Clustering Example

Map `.partitionBy("trade_date")` and `.bucketBy(...)` / `CLUSTER BY` /
`OPTIMIZE ... ZORDER BY (account_id, symbol)` (up to 4 columns) to BigQuery
`partition_by` and `cluster_by`:

```sql
{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['trade_id'],
    partition_by={
      "field": "trade_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by=['account_id', 'symbol']
  )
}}

SELECT
  trade_id,
  trade_date,
  account_id,
  symbol,
  quantity,
  price
FROM {{ ref('stg_trades') }}
{% if is_incremental() %}
  WHERE trade_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
{% endif %}
```

> **Mandatory Rule for Clustered / Partitioned Tables (`ORDER BY`)**: Whenever
> `cluster_by` (or `partition_by`) is configured on a `table` or `incremental`
> model, **strip any outer/top-level `ORDER BY` clause** from the final `SELECT`
> query. BigQuery rejects
> `CREATE [OR REPLACE] TABLE ... CLUSTER BY ... AS SELECT ... ORDER BY ...` with
> `400 Bad Request: Result of ORDER BY queries cannot be clustered` (and ignores
> unclustered table-level sort order anyway). Retain `ORDER BY` only inside
> window `OVER (...)` clauses, `ARRAY_AGG(... ORDER BY ...)`, or
> `ORDER BY ... LIMIT N` subqueries.

### Scalar Watermark Queries

When a Databricks notebook executes a driver-side watermark lookup like:

```python
max_ts = spark.sql("SELECT MAX(updated_at) FROM target").collect()[0][0]
df_src = df_src.filter(F.col("updated_at") > max_ts)
```

Replace the two-step driver roundtrip with a single SQL subquery inside
`{% if is_incremental() %}`:

```sql
SELECT ...
FROM {{ ref('stg_source') }}
{% if is_incremental() %}
  WHERE updated_at > (SELECT COALESCE(MAX(updated_at), TIMESTAMP('1970-01-01')) FROM {{ this }})
{% endif %}
```

## 4. Reconstructing Dynamic Control Flow (`var` Parameters)

When a notebook branches dynamically based on parameters:

```python
run_mode = dbutils.widgets.get("run_mode")
df = spark.table("bronze.events")
if run_mode == "INCREMENTAL":
    df = df.filter(F.col("event_date") >= F.current_date() - F.expr("INTERVAL 3 DAYS"))
else:
    df = df.filter(F.col("event_date") >= F.lit("2020-01-01"))
df = df.groupBy("user_id").agg(F.count("*").alias("event_cnt"))
```

### Extraction & Mapping Pattern

1.  **Decompose in `sqlframe`**: Wrap the DataFrame chain in a parameterized
    helper function `build_pipeline(run_mode: str)` and emit SparkSQL for each
    branch separately:
    *   `build_pipeline("INCREMENTAL").sql(dialect="spark", optimize=True)`
    *   `build_pipeline("FULL").sql(dialect="spark", optimize=True)`
2.  **Synthesize in dbt**: Wrap the translated branch queries in Jinja
    conditionals:

```sql
{{
  config(
    materialized='table'
  )
}}

{% if var('run_mode', 'INCREMENTAL') == 'INCREMENTAL' %}
SELECT
  user_id,
  COUNT(*) AS event_cnt
FROM {{ source('bronze', 'events') }}
WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
GROUP BY user_id
{% else %}
SELECT
  user_id,
  COUNT(*) AS event_cnt
FROM {{ source('bronze', 'events') }}
WHERE event_date >= DATE '2020-01-01'
GROUP BY user_id
{% endif %}
```

Declare default parameter values in `dbt_project.yml`:

```yaml
vars:
  run_mode: "INCREMENTAL"
  processing_date: ""
```

> **Mandatory Rule for Widget Parameters (`dbutils.widgets.get`)**: Never drop a
> `dbutils.widgets.text` / `dbutils.widgets.get` filter (such as
> `processing_date` or `platform_filter`) just because its default value is
> `""`. Always preserve the conditional filter in the dbt model using
> `{% if var('<widget_name>', '') != '' %}` (for example, filtering
> `CAST(transaction_timestamp AS DATE) = CAST('{{ var("processing_date") }}' AS
> DATE)` when `var('processing_date', '') != ''`) and add a unit test exercising
> the `overrides: {vars: {<widget_name>: '...'}}` branch.

## 5. Metadata Persistence (`schema.yml` & `+persist_docs`)

Enable `+persist_docs` in `dbt_project.yml` so all harvested descriptions are
stored in the BigQuery Data Catalog / Information Schema:

```yaml
models:
  <project_name>:
    +persist_docs:
      relation: true
      columns: true
```

Populate `models/<layer>/schema.yml` with descriptions extracted from:

1.  Unity Catalog metadata
    (`gcp-dama-tablemap get <source_fqn> --technology databricks`).
2.  `StructField("col", StringType(), metadata={"comment": "..."})`.
3.  Inline `#` comments adjacent to `.withColumn()` / `.select()`.
4.  `Cell N: <title>` (`DBTITLE`) headers, commented markdown / `%md` cells
    emitted by `gcp-dama-extract-notebook --include_markdown`, and SQL
    `COMMENT ON` clauses from extracted sources (do not read raw `.ipynb` JSON).
5.  `@dlt.expect` / `@dlt.expect_or_drop` / `@dlt.expect_or_fail` rules mapped
    to `not_null`, `unique`, `accepted_values`, or
    `dbt_utils.expression_is_true`.

When `gcp-dama-tablemap get` returns `columns[].description` for a column, copy
its value unchanged into that column's `description` instead of a description
from the other sources. Copy the value that YAML reads, not the printed text
(for example, the printed `"Caf\xE9"` is `Café`). It already holds the
Databricks column comment followed by the column's non-governed tags
(`<comment> | Tags: <tag>=<value>, ...`) within BigQuery's 1,024-character
limit, so do not shorten or reword it. dbt renders descriptions with Jinja,
which would run or drop the text inside `{{ }}`, `{% %}` and `{# #}`: if the
description contains `{{`, `{%` or `{#`, write it as the Jinja string
`{{ '<description>' }}`, with a backslash before every backslash and every
single quote in it, so that dbt writes it unchanged. Then write the value as a
double-quoted YAML string: put a backslash before every backslash and every
double quote, and write each line break as `\n`.

## 6. Independent Subagent dbt Unit Test Generation (`<model>_test.yml`)

dbt 1.8+ supports native `unit_tests:` blocks in YAML files that execute on
BigQuery using mocked inline CTE fixtures without needing pre-existing tables.

### Strict Subagent Isolation Protocol

1.  **Provision Input Rows**:
    *   Check `source/environments.yaml` and `gcp/environments.yaml` for a
        development environment (`development: true`) with real test data. If
        available, sample 3–10 realistic rows per upstream input table.
    *   Otherwise, run `gcp-am-prepare-test-data` (`python_datagen`) to produce
        synthetic input rows covering standard paths, `NULL` values, boundary
        thresholds, and deduplication cases.
2.  **Invoke Isolated Subagent (`invoke_subagent`)**:
    *   Pass **only**:
        *   The **extracted clean source code** (`.py` / `.sql` files from the
            Step 1 scratch directory `<out_dir>/`, never raw `.ipynb` JSON or
            generated dbt `.sql` models).
        *   The table/column mappings from `gcp-am-map-tables` and the target
            dbt model name and `ref()` / `source()` identifiers.
        *   The input test rows.
    *   **Never** pass or allow the subagent to view the generated SparkSQL,
        BQMS BigQuery SQL, or `models/<layer>/<model_name>.sql`.
    *   The subagent independently determines concise expected output rows (1–2
        compact test cases with minimal fixture rows per model covering standard
        flow and key `NULL`/boundary cases; when a pipeline has `>= 4` models,
        emit the `*_test.yml` files via one concise Python script rather than
        many serial `write_file` payloads) from the original PySpark code and
        writes `models/<layer>/<model_name>_test.yml`. For any notebook using
        Delta merge, dynamic partition overwrite, or incremental append
        (`materialized='incremental'`), ALWAYS include
        `overrides: { macros: { is_incremental: false } }` on its unit tests (or
        `true` plus an `input: this` fixture when testing incremental branches),
        otherwise `dbt compile` fails with
        `Boolean override for 'is_incremental' must be provided`:

```yaml
version: 2

unit_tests:
  - name: test_silver_trades_dedup_and_notional
    description: "Verifies FILLED filter, notional calculation, and latest trade_ts deduplication per account."
    model: silver_trades
    overrides:
      macros:
        is_incremental: false
    given:
      - input: source('bronze', 'trades_raw')
        rows:
          - {trade_id: 'T1', account_id: 'A1', symbol: 'GOOG', quantity: 10, price: 150.00, trade_ts: '2026-01-10 10:00:00', status: 'FILLED'}
          - {trade_id: 'T2', account_id: 'A1', symbol: 'GOOG', quantity: 20, price: 155.00, trade_ts: '2026-01-10 11:00:00', status: 'FILLED'}
          - {trade_id: 'T3', account_id: 'A2', symbol: 'MSFT', quantity: 5,  price: 400.00, trade_ts: '2026-01-10 09:00:00', status: 'CANCELLED'}
      - input: source('bronze', 'accounts')
        rows:
          - {account_id: 'A1', customer_tier: 'INSTITUTIONAL', region: 'NA'}
          - {account_id: 'A2', customer_tier: 'RETAIL', region: 'EU'}
    expect:
      rows:
        - {trade_id: 'T2', account_id: 'A1', symbol: 'GOOG', quantity: 20, price: 155.00, notional_value: 3100.00, customer_tier: 'INSTITUTIONAL', region: 'NA'}
```

3.  **Run Verification**: In `dbt-bigquery >= 1.8`, `get_fixture_sql` calls the
    Python method `adapter.get_columns_in_relation(...)` directly (it does not
    dispatch to Jinja `bigquery__get_columns_in_relation`) and compiles unit
    tests inside an isolated `unit_test_manifest` whose ephemeral fixture nodes
    omit `columns` metadata. To allow `dbt test --select "test_type:unit"` to
    compile and execute offline before any source or target tables exist in
    BigQuery, override `get_fixture_sql` in
    `macros/unit_test_schema_helpers.sql` backed by a
    `get_unit_test_schema_map()` macro generated from `target/manifest.json`
    after running `dbt parse --profiles-dir .` (so dbt resolves folder-level
    `+schema` from `dbt_project.yml`, model SQL
    `{{ config(schema=..., alias=...) }}`, `models/**/*.yml` overrides,
    `profiles.yml` default dataset, and `generate_schema_name` automatically):

    ```python
    # Run `dbt parse --profiles-dir .` first, then generate
    # macros/unit_test_schema_helpers.sql from target/manifest.json.
    import json, pathlib

    manifest = json.loads(pathlib.Path("target/manifest.json").read_text())
    schema_map = {}
    bare_counts = {}
    bare_entries = {}

    def _register(schema: str | None, name: str, cols: dict[str, str]) -> None:
      bare = name.lower()
      if schema:
        schema_map[f"{schema.lower()}.{bare}"] = cols
      bare_counts[bare] = bare_counts.get(bare, 0) + 1
      bare_entries[bare] = cols

    for src in (manifest.get("sources") or {}).values():
      cols = {
          c["name"]: c.get("data_type") or "STRING"
          for c in (src.get("columns") or {}).values()
      }
      if cols:
        _register(
            src.get("schema") or src.get("source_name"),
            src.get("identifier") or src["name"],
            cols,
        )

    for node in (manifest.get("nodes") or {}).values():
      if node.get("resource_type") != "model":
        continue
      cols = {
          c["name"]: c.get("data_type") or "STRING"
          for c in (node.get("columns") or {}).values()
      }
      if cols:
        mdl_schema = node.get("schema")
        alias = node.get("alias") or node["name"]
        _register(mdl_schema, alias, cols)
        if node["name"].lower() != alias.lower():
          _register(mdl_schema, node["name"], cols)

    for bare, cols in bare_entries.items():
      if bare_counts[bare] == 1:
        schema_map[bare] = cols
    ```

    Emit `macros/unit_test_schema_helpers.sql` with `get_unit_test_schema_map()`
    returning that dictionary (keyed by `<schema>.<identifier>` whenever
    available, keeping bare `<identifier>` keys only when unique across the
    project so same-named relations in different datasets never collide) and
    overriding `get_fixture_sql`:

    ```sql
    {% macro get_unit_test_schema_map() %}
      {{ return({
        "bronze.trades_raw": {"trade_id": "STRING", "account_id": "STRING", "quantity": "INT64", "price": "NUMERIC"},
        "trades_raw": {"trade_id": "STRING", "account_id": "STRING", "quantity": "INT64", "price": "NUMERIC"},
        "silver_trades": {"trade_id": "STRING", "account_id": "STRING", "notional_value": "NUMERIC"}
      }) }}
    {% endmacro %}

    {% macro get_fixture_sql(rows, column_name_to_data_types) %}
      {% set default_row = {} %}
      {%- set column_name_to_quoted = {} -%}
      {%- if not column_name_to_data_types -%}
        {%- set column_name_to_data_types = {} -%}
        {%- set schema_map = get_unit_test_schema_map() -%}
        {%- set qualified_table = (this.schema ~ '.' ~ this.identifier) | lower -%}
        {%- set bare_table = this.identifier | lower -%}
        {%- set target_table = qualified_table if qualified_table in schema_map else bare_table -%}
        {%- if target_table in schema_map -%}
          {%- for col_name, col_type in schema_map[target_table].items() -%}
            {%- do column_name_to_data_types.update({col_name | lower: col_type}) -%}
            {%- do column_name_to_quoted.update({col_name | lower: adapter.quote(col_name)}) -%}
          {%- endfor -%}
        {%- else -%}
          {%- set rel_obj = load_relation(this) -%}
          {%- set this_or_defer_relation = defer_relation if (defer_relation and not rel_obj) else rel_obj -%}
          {%- if this_or_defer_relation -%}
            {%- set columns_in_relation = adapter.get_columns_in_relation(this_or_defer_relation) -%}
            {%- for column in columns_in_relation -%}
              {%- do column_name_to_data_types.update({column.name | lower: column.data_type}) -%}
              {%- do column_name_to_quoted.update({column.name | lower: column.quoted}) -%}
            {%- endfor -%}
          {%- endif -%}
        {%- endif -%}
      {%- else -%}
        {%- set normalized_types = {} -%}
        {%- for col_name, col_type in column_name_to_data_types.items() -%}
          {%- do normalized_types.update({col_name | lower: col_type}) -%}
          {%- do column_name_to_quoted.update({col_name | lower: adapter.quote(col_name)}) -%}
        {%- endfor -%}
        {%- set column_name_to_data_types = normalized_types -%}
      {%- endif -%}
      {%- if not column_name_to_data_types -%}
        {{ exceptions.raise_compiler_error("Not able to get columns for unit test '" ~ model.name ~ "' from relation " ~ this ~ " because the relation doesn't exist and is missing from get_unit_test_schema_map()") }}
      {%- endif -%}
      {%- for column_name, column_type in column_name_to_data_types.items() -%}
        {%- do default_row.update({column_name: (safe_cast("null", column_type) | trim)}) -%}
      {%- endfor -%}
      {%- for row in rows -%}
        {%- set formatted_row = format_row(row, column_name_to_data_types) -%}
        {%- set default_row_copy = default_row.copy() -%}
        {%- do default_row_copy.update(formatted_row) -%}
        select
        {%- for column_name, column_value in default_row_copy.items() %} {{ column_value }} as {{ column_name_to_quoted[column_name] }}{% if not loop.last -%}, {%- endif %}{%- endfor %}
        {%- if not loop.last %} union all {% endif %}
      {%- endfor -%}
      {%- if (rows | length) == 0 -%}
        select
        {%- for column_name, column_value in default_row.items() %} {{ column_value }} as {{ column_name_to_quoted[column_name] }}{% if not loop.last -%},{%- endif %}{%- endfor %}
        limit 0
      {%- endif -%}
    {% endmacro %}
    ```

    Ensure every target schema/dataset configured in the `development: true`
    environment exists in BigQuery using the `bq show || bq mk -d` guard in §1
    (*Programmatic Scaffolding*)—never swallow errors with `|| true` and ask the
    user before creating datasets in non-development projects—because
    `dbt-bigquery` creates short-lived `__dbt_tmp*` unit-test scratch tables
    inside each model's target dataset even for mocked unit tests. Then compile
    and execute the unit tests. Only run `dbt run --empty` if target tables do
    not yet exist in an isolated dev/scratch dataset (passing
    `--location=<location>` matching existing datasets or
    `gcp/<environment_name>/instructions.md`), and never against populated
    datasets without explicit user confirmation, as `dbt run --empty` executes
    `CREATE OR REPLACE TABLE ... LIMIT 0`:

    ```bash
    dbt compile --profiles-dir .
    dbt test --profiles-dir . --select "test_type:unit"
    ```

### Unit Testing Gotchas

*   **Missing column `data_type` declarations in `sources.yml` / `schema.yml`**:
    Declare explicit BigQuery `data_type`s for every column so dbt unit tests
    can compile before target tables are materialized in BigQuery.
*   **`TIMESTAMP` literal normalization in BigQuery unit tests**: `dbt-bigquery`
    wraps fixture values in `SAFE_CAST('<val>' AS TIMESTAMP)` (UTC). Always
    write ISO-8601 UTC strings (e.g., `'2026-01-10 10:00:00+00:00'` or
    `'2026-01-10 10:00:00'`) consistently across `given` and `expect` rows so
    BigQuery's normalized UTC `TIMESTAMP` comparison matches cleanly.
*   **IEEE-754 `FLOAT64` subtraction precision in `expect` rows**: Prefer exact
    integers or dyadic fractions in numeric unit-test fixtures so floating-point
    subtraction differences (e.g. `25.4 - 16.0` evaluating to
    `9.399999999999999`) do not cause exact-match `FLOAT64` comparison
    mismatches without relying on rounding casts.
*   **Unit-test subagent context leakage**: Never expose transpiled `.sql`
    models to the unit-test subagent; pass only source files and input fixtures.
    (If running in a restricted sandbox environment where `invoke_subagent` is
    unavailable, derive unit test expectations strictly from the source PySpark
    files before inspecting the transpiled SQL models.)
