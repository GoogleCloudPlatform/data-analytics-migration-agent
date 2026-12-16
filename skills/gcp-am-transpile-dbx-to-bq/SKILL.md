---
name: gcp-am-transpile-dbx-to-bq
description: >-
  Converts Databricks PySpark notebooks (.ipynb), Python scripts (.py), and
  Spark SQL (.sql) workloads into BigQuery SQL and dbt-bigquery models with
  unit tests. Use when migrating Databricks PySpark or SparkSQL ELT pipelines,
  materialized views or DLT/Lakeflow tables, Delta Table merges, Python UDFs,
  or cloud storage file loads (parquet, orc, avro, csv, json) to BigQuery and
  dbt. Don't use for migrations targeting Dataproc Serverless PySpark or
  scripts reading from external systems (JDBC, Snowflake, REST APIs, streaming,
  or dynamic driver lists) even if they write to BigQuery (use
  gcp-am-migrate-dbx-notebooks, gcp-am-migrate-dbx-jupyter-notebook, or
  gcp-am-migrate-dbx-python-file), SQL-only translation without dbt (use
  gcp-am-translate-sql), or table mapping (use gcp-am-map-tables).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-transpile-dbx-to-bq

This skill orchestrates the conversion of Databricks PySpark notebooks
(`.ipynb`), Python scripts (`.py`), and Spark SQL (`.sql`) files into
`dbt-bigquery` models and unit tests in the target GCP workspace directory
(`gcp/code/<project_name>/...`, or as configured via
`destination.sources.localPath` in `migration/workspaces-migration.json`).

Consult the dedicated reference guides for implementation details:

*   `references/sqlframe_sparksql_guide.md`: `sqlframe` StandaloneSession setup,
    catalog registration, and SQL extraction.
*   `references/udf_conversion_guide.md`: Symbolic UDF stubbing and 3-tier
    conversion to native SQL, dbt macros, or BigQuery UDFs.
*   `references/dbt_pipeline_architecture.md`: Target project layout, table
    materialization configs, Delta merges, Jinja `var()` control flow, and unit
    tests.
*   `references/edge_case_resolution.md`: Workload classification matrix,
    procedural control flow, admin commands, Databricks materialized views
    (MV-on-MV), and dialect/ANSI edge cases.
*   `../gcp-am-map-tables/references/payload_schema.md`: Schema of the
    per-relation mapping YAMLs (`sourceName`, `targetName`, `columns`) that
    `table_mappings.json` (Step 2) and `models/sources.yml` (Step 4) are
    generated from.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational & Input Rules

Read `../gcp-da-migration/references/warning_propagation.md`. Requires companion
skills: `databricks-tools`, `gcp-da-migration`, `gcp-am-action-ledger`,
`gcp-am-map-tables`, `gcp-am-generate-spark-fs-mappings`,
`gcp-am-translate-sql`, `gcp-am-prepare-test-data`,
`gcp-am-migrate-dbx-jupyter-notebook`, and `gcp-am-migrate-dbx-python-file`.
Before classifying or transpiling, verify:

1.  **Source Files Exist**: Confirm target `.ipynb`/`.py`/`.sql` files under
    `source/`.
2.  **Table Mappings Resolved**: Confirm `tables.config.yaml` and per-relation
    YAMLs under
    `mappings/<technology>/<namespace>/<database>/<schema>/<relation>.yaml`
    (rebuild with `gcp-dama-tablemap build --technology databricks` if stale).
3.  **Target Environment Configured**: Read `gcp/environments.yaml` and
    `gcp/<environment_name>/instructions.md` for `project`, `location`,
    datasets.
4.  **Compute & ANSI Mode**: Determine `ansi_enabled` (`true`/`false`) using
    `databricks-tools` (§4 Determining ANSI Mode).

## Plan-Validate-Execute Workflow

**Reference & Tool Discipline**: Load only this `SKILL.md` and
`../gcp-da-migration/references/warning_propagation.md` up front. Load other
`references/` guides only inside their matching step, and load
`../gcp-am-translate-sql/references/dialect_spark_sql.md` in Step 3 when
applying ANSI and dialect guardrails. Avoid speculative `bq query`, `--help`, or
`gcloud alpha bq translation` probes.

### Step 1: Classify Workloads & Validate Transpilation Plan

For `.ipynb` notebooks (and Databricks SOURCE exports), create a private scratch
directory (`<out_dir>`) and extract clean `.py` and `.sql` cells into it using
`gcp-dama-extract-notebook --include_markdown` per
`references/sqlframe_sparksql_guide.md` §1—never read raw `.ipynb` JSON into
context. Check `action_ledger/` (skip per-file `get_history` CLI loops when
`action_ledger/` is empty). Inspect each extracted source file and classify its
data sources following `references/edge_case_resolution.md`:

1.  **External System Ingestion (Route to Dataproc Spark Serverless)**:
    *   **Trigger**: JDBC, Snowflake, REST APIs, streaming (`readStream`), or
        dynamic driver-side collections.
    *   **Action**: Skip dbt conversion (unless mixed with standalone batch
        `@dlt.table` transforms over catalog tables; see **Partial Split**
        below); delegate to `gcp-am-migrate-dbx-jupyter-notebook` or
        `gcp-am-migrate-dbx-python-file`.
2.  **Cloud Storage Bucket File Loads (`parquet`, `orc`, `avro`, `csv`,
    `json`)**:
    *   **Trigger**: Files read from cloud buckets, DBFS mounts, or Volumes.
    *   **Action**: Map storage paths via `fs-mappings.json` (or
        `mappings/fs-mappings.json`), load via native BigQuery `LOAD DATA INTO`
        (`macros/gcs_loads.sql`) or external tables as documented in
        `references/dbt_pipeline_architecture.md`, and convert downstream
        DataFrame transforms to dbt models. Use **`Category 2 (Partial)`** in
        the Plan Gate when compressed archives require upstream decompression
        (Cloud Run / Composer) before staging into dbt.
3.  **Catalog-Backed ELT Pipelines (Silver / Gold / Marts)**:
    *   **Trigger**: All inputs read from catalog tables that map to BigQuery.
    *   **Action**: Proceed to Steps 2–5.
4.  **Partial Split (`Partial Split (Cat 1 + Cat 3)`)**:
    *   **Trigger**: Notebooks mixing pure SQL/DataFrame or standalone batch
        `@dlt.table` transforms with HTTP/webhook/email dispatch or continuous
        `readStream` triggers.
    *   **Action**: Extract the batch/incremental SQL and DLT transforms into
        dbt models/tests, route external dispatch and streaming triggers to
        Category 1, and record `Partial Split (Cat 1 + Cat 3)` in the Plan
        Gate's `Category` column and `## Warnings`.

**Plan Gate (Before Writing Target Files)**: Build a structured transpilation
plan table (listing each source file, assigned category, source compute runtime
and effective `ansi_enabled` setting, target dbt model name, materialization
strategy, and upstream dependencies) and verify all inputs resolve in
`mappings/`:

Source File                | Category                               | Compute & `ansi_enabled` | Target dbt Model / Action                           | Materialization | Upstream Inputs
:------------------------- | :------------------------------------- | :----------------------- | :-------------------------------------------------- | :-------------- | :--------------
`source/jobs/01_ingest.py` | Category 1 (External System Ingestion) | DBR 15.4 (`false`)       | Skip dbt; route to `gcp-am-migrate-dbx-python-file` | —               | JDBC

Also include a `## Warnings` section (using the canonical 6-field schema in
`../gcp-da-migration/references/warning_propagation.md`) recording any
architectural mitigations—such as Databricks Materialized Views converted to
`table`/`incremental` models to resolve BigQuery's no-MV-on-MV restriction or
stripped `SCHEDULE` clauses—and highlight `HIGH` and `MEDIUM` warnings in chat:

*   **Delegated from `gcp-da-migration` Phase 3 (or when an approved
    `migration/docs/<scope>/<slug>.plan.md` already exists)**: Do **not** create
    a separate `migration/dbt_transpilation_plan.md` (which violates
    `../gcp-da-migration/references/artifact_layout.md`) and do **not** pause
    for a second approval gate. Log warnings to `gcp-am-action-ledger`
    (`--data.warnings`), update the active
    `migration/docs/<scope>/<slug>.plan.md` (including its `## Warnings` table),
    and proceed directly to Steps 2–5.
*   **Standalone invocation (no active
    `migration/docs/<scope>/<slug>.plan.md`)**: Save the plan table and
    `## Warnings` section to a caller-specified path, to
    `migration/docs/<scope>/<slug>.plan.md` when `<scope>` and `<slug>` resolve
    per `../gcp-da-migration/references/artifact_layout.md`, or to
    `migration/dbt_transpilation_plan.md` in ad-hoc standalone workspaces
    without `migration/workspaces-migration.json`. Pause for user approval
    before writing under `gcp/` in interactive sessions, or proceed directly in
    autonomous/unattended or explicit end-to-end runs.

### Step 2: Decompose PySpark & Extract SparkSQL via `sqlframe`

Follow `references/sqlframe_sparksql_guide.md` to register upstream table
schemas from `gcp-am-map-tables`, stub `@F.udf` / `@F.pandas_udf` calls as
symbolic `__UDF_<NAME>__(...)` placeholders (per
`references/udf_conversion_guide.md`), decompose procedural constructs
(branching, Delta merges, notebook magics, and metadata), and **actually
execute** an ephemeral `sqlframe` `StandaloneSession` script
(`df.sql(dialect="spark", optimize=...)`) for **every** PySpark DataFrame
pipeline (persisting the emitted SparkSQL map to
`<out_dir>/<pipeline>/sparksql.json` in the Step 1 scratch directory per
`references/sqlframe_sparksql_guide.md` §1 before Step 3). **Never**
hand-translate PySpark DataFrame chains directly into BigQuery SQL string
literals without running `sqlframe`.

### Step 3: Translate to BigQuery SQL & Convert UDFs

*   **SQL Translation & Dialect Remediation**: Follow Sections 4 and 5 of
    `references/edge_case_resolution.md` and
    `../gcp-am-translate-sql/references/dialect_spark_sql.md` (plus
    `../gcp-am-translate-sql/references/sql_patterns/`, including
    `hof_filter.md` and `hof_exists_forall.md` for `FILTER`, `EXISTS`, and
    `FORALL`) to translate `sqlframe`-emitted SparkSQL and native Databricks SQL
    to BigQuery GoogleSQL, apply ANSI vs. non-ANSI (`ansi_enabled`) semantics,
    and maintain explicit relation aliases (`AS <alias>`) on `{{ source(...) }}`
    and `{{ ref(...) }}` without double-aliasing or whole-row `STRUCT`
    shadowing. Use `gcp-am-translate-sql` to select the BQMS MCP
    (`bqms:translate_query` / `bqms:translate_batch_queries`) or CLI translation
    path, batching all models of a pipeline into one request per
    `references/edge_case_resolution.md` §4.
*   **UDF Conversion**: Follow `references/udf_conversion_guide.md` to replace
    each `__UDF_<NAME>__(...)` placeholder using the 3-tier hierarchy (Tier 1:
    native GoogleSQL or dbt Jinja macros; Tier 2: BigQuery persistent SQL/JS
    UDFs; Tier 3: BigQuery Managed Python 3.11 UDFs).

### Step 4: Author `dbt-bigquery` Models

Follow Sections 1–5 of `references/dbt_pipeline_architecture.md` (and Section 3
of `references/edge_case_resolution.md`) to scaffold the target `dbt-bigquery`
project under `gcp/code/<project_name>/`, configure table materializations and
Delta incremental merges (converting chained or unsupported Databricks
Materialized Views to `table`/`incremental` and stripping top-level `ORDER BY`
on clustered or partitioned tables), reconstruct dynamic widget branching via
Jinja `{% if var(...) %}`, and persist harvested table/column descriptions in
`schema.yml`.

### Step 5: Generate Independent dbt Unit Tests via Subagent

Follow Section 6 of `references/dbt_pipeline_architecture.md` to provision test
data (via `DEV` sampling or `gcp-am-prepare-test-data`) and invoke a
context-isolated subagent (`define_subagent` + `invoke_subagent` with write
tools enabled) that derives `<model>_test.yml` expected rows purely from the
source Databricks code without viewing the generated SQL models.

## Gotchas

*   **Non-deterministic projections (`F.rand()`, `F.uuid()`,
    `F.monotonically_increasing_id()`)**: Pass `optimize=False` to
    `df.sql(dialect="spark", optimize=False)` so SQLFrame keeps each
    `.withColumn()` in its own CTE instead of inlining `RAND()` twice (see
    `references/sqlframe_sparksql_guide.md` §2.3).
*   **Explicit relation aliases for dbt unit tests & BigQuery `STRUCT`
    shadowing**: Restore ``AS `<table_name>` `` after `{{ source(...) }}` /
    `{{ ref(...) }}` when BQMS stripped a table-name alias still referenced as
    `<table_name>.<col>`, preserve existing short aliases (`AS o`) without
    double-aliasing, and use a distinct short alias (`AS dr`) or qualified
    column reference when a relation name matches an aggregated column name to
    prevent BigQuery whole-row `STRUCT` shadowing (see
    `references/edge_case_resolution.md` §4).
*   **Top-level `ORDER BY` on clustered / partitioned tables**: Strip outer
    `ORDER BY` clauses on `table` and `incremental` models configured with
    `cluster_by` or `partition_by`
    (`Result of ORDER BY queries cannot be clustered`; see
    `references/edge_case_resolution.md` §4).
*   **Databricks Materialized Views & chained MV-on-MV**: BigQuery forbids
    materialized views referencing other materialized views (even with
    `allow_non_incremental_definition = true`). Map chained or complex-SQL
    Databricks MVs (`CREATE [OR REFRESH] MATERIALIZED VIEW`, `@dlt.table`,
    `@dp.materialized_view`) to `materialized='table'` (or `'incremental'`),
    strip `OR REFRESH` / `SCHEDULE`, and log a `MEDIUM`
    `PROPRIETARY_SQL_EXTENSION` mitigation in the active migration plan
    (`migration/docs/<scope>/<slug>.plan.md` or standalone plan `## Warnings`)
    and `gcp-am-action-ledger` (`--data.warnings`; see
    `references/edge_case_resolution.md` §3.1).
*   **Offline unit-test `data_type` declarations & `get_fixture_sql` macro**:
    Declare explicit BigQuery `data_type` values for every column in
    `sources.yml` and `schema.yml`, and override `get_fixture_sql` backed by a
    `target/manifest.json`-derived `get_unit_test_schema_map()` in
    `macros/unit_test_schema_helpers.sql` because `dbt-bigquery >= 1.8` resolves
    unit-test fixture schemas in Python via `adapter.get_columns_in_relation`
    with an isolated `unit_test_manifest` (see
    `references/dbt_pipeline_architecture.md` §6).

## Output Validation Loop

Do not report transpilation as complete until deterministic compilation and unit
test validation pass (see Section 6 of
`references/dbt_pipeline_architecture.md`):

1.  Run `dbt compile --profiles-dir .` (or
    `uv run --with "dbt-bigquery>=1.8" dbt compile --profiles-dir .` if `dbt` is
    not on `PATH`) in the target dbt project directory and verify exit code `0`.
2.  Run `dbt test --profiles-dir . --select "test_type:unit"` and verify exit
    code `0` (`ERROR=0`), using `macros/unit_test_schema_helpers.sql`
    (`get_fixture_sql` + `get_unit_test_schema_map()`) for offline compilation.
    Run `dbt run --empty` only when target tables do not yet exist in an
    isolated dev/scratch dataset (and never against populated datasets without
    explicit user confirmation).
3.  If compilation or unit tests fail, inspect the diff between actual and
    expected rows, fix the transpiled `.sql` model or schema config (do not
    weaken unit test expectations unless a source PySpark misinterpretation is
    proven), and re-run validation steps 1–2 (`dbt compile` and `dbt test`) in a
    bounded `validate -> fix -> retry` loop (up to 3 iterations).
4.  After steps 1–2 pass (or once the 3-iteration retry budget is exhausted,
    recording unresolved failures as `OPEN` warnings), and when `action_ledger/`
    is already active in the migration workspace, log state changes
    (`gcp-am-action-ledger` with `--category="code"`, `--state_change`, and
    canonical `--data.warnings`) in one batched script (avoiding slow per-file
    bash CLI loops) so architectural mitigations remain auditable in plans and
    reports.
