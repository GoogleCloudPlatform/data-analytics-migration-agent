# Snowflake SQL Dialect Translation (`snowflake`)

Use this reference when translating Snowflake SQL queries, DDL/DML statements,
Snowflake Spark connector `query` / `preactions` / `postactions` options,
`Utils.runQuery(...)` calls, or `snowflake.connector` `cursor.execute(...)`
statements to BigQuery GoogleSQL.

> [!IMPORTANT] Translate Snowflake SQL only through the BQMS path that you
> picked with the decision table in step 1 of the `gcp-am-translate-sql`
> `SKILL.md`. Section 2 describes each path.

## Contents

*   [1. Identifier Qualification and Table Mapping Resolution](#1-identifier-qualification-and-table-mapping-resolution)
*   [2. Delegating Translation to BQMS](#2-delegating-translation-to-bqms)
*   [3. G2 Probe-Translation Rule for Unmapped Dynamic and CTAS Tables](#3-g2-probe-translation-rule-for-unmapped-dynamic-and-ctas-tables)
*   [4. Snowflake Session Statements and Dialect Gotchas](#4-snowflake-session-statements-and-dialect-gotchas)

## 1. Identifier Qualification and Table Mapping Resolution

1.  **Default Database & Schema Qualification**:

    *   In Snowflake, unqualified (`TABLE`) or 2-part (`SCHEMA.TABLE`) names
        resolve against the connection's `sfDatabase` / `database` and
        `sfSchema` / `schema` options.
    *   If a standalone `.sql` script contains `USE DATABASE <db>` or
        `USE SCHEMA [<db>.]<schema>`, treat the most recent `USE` statement as
        overriding `sfDatabase` / `sfSchema` when qualifying subsequent 1-part
        or 2-part table names and when populating `defaultDatabase` /
        `schemaSearchPath` in `environment.config.yaml`, before removing the
        `USE` statement in Section 4.
    *   Unquoted Snowflake identifiers fold to **UPPERCASE**
        (`silver_trades_pushdown` -> `SILVER_TRADES_PUSHDOWN`). Double-quoted
        identifiers (`"My.Table"`) preserve their exact case.
    *   Construct the 3-part source FQN (`{DATABASE}.{SCHEMA}.{TABLE}`) before
        calling `gcp-dama-tablemap get`.

2.  **Lookup via `gcp-dama-tablemap`**:

    ```bash
    gcp-dama-tablemap get {DATABASE}.{SCHEMA}.{TABLE} --technology snowflake [--namespace {org}-{account}]
    ```

    *   The namespace is the lowercase `{org}-{account}` from `systems[]` in
        `source/environments.yaml` (omitted when the project has a single
        Snowflake system).

## 2. Delegating Translation to BQMS

Always delegate non-trivial Snowflake SQL translation (functions, date/time
arithmetic, `IFF`, `NVL`, `DECODE`, `FLATTEN`, semi-structured `VARIANT` /
`OBJECT` access, `QUALIFY`, `MERGE`, `CREATE OR REPLACE TABLE ... AS SELECT`) to
BigQuery Migration Service (BQMS):

1.  **Prepare BQMS Project Settings and Translation Configs**:

    *   Read the `bqms` settings (`project`, `location`) from the development
        environment in `gcp/environments.yaml` (resolving any `${VAR}` values
        from `.env.local` / `.env`).
    *   The BQMS MCP tools take the numeric Google Cloud project number
        (`project_number`), not the project ID. Resolve it once from the `bqms`
        `project`:

        ```bash
        gcloud projects describe {bqms_project} --format='value(projectNumber)'
        ```

        The `gcloud` CLI fallback (step 3) takes the project ID.

    *   Collect all Snowflake object-rewriter configs from
        `migration/table-mappings/snowflake/[{namespace}/]*.config.yaml`.

    *   Generate a temporary session `environment.config.yaml` in a scratch
        directory (`/tmp/...`) whenever the query uses 1-part or 2-part table
        names:

        ```yaml
        type: environment
        session:
          defaultDatabase: {SF_DATABASE}
          schemaSearchPath:
            - {SF_SCHEMA}
        ```

        **Never** write `environment.config.yaml` inside
        `migration/table-mappings/`, because `tablemap build` uploads all
        `*.config.yaml` files in that directory to `translate-metadata`.

    *   A staged `snowflake.dump.zip` in GCS (the `metadata_file_path` parameter
        of the BQMS MCP tools, or `--metadata-gcs-uri` in step 3) is optional:
        without it, object name parity comes from the translation config files
        and `gcp-dama-tablemap get`. Include it when BQMS needs catalog
        metadata: column-level resolution (such as `SELECT *` expansion or
        source-type-dependent rewrites), or resolving unqualified table names
        across a multi-schema search path (`schemaSearchPath` with more than one
        schema).

2.  **Translate with the BQMS MCP Tools** (MCP tools available):

    *   **Companion `SKILL.md` found**: read it and follow its **Workflow
        Selection** to choose between its batch workflow
        (`translate_batch_queries`, then `fetch_batch_translation`) and its
        interactive workflow (`translate_query`, then `get_translation`).
    *   **Companion `SKILL.md` not found**: call the same BQMS MCP tools
        directly. Use the batch workflow (`translate_batch_queries`, then
        `fetch_batch_translation`) for several statements or files, and the
        interactive workflow (`translate_query`, then `get_translation`) for a
        single statement.
    *   SQL extracted from notebooks and scripts (Spark connector `query` /
        `preactions` / `postactions`, `Utils.runQuery(...)`,
        `cursor.execute(...)`, and `.sql` files) is SQL embedded in application
        code; for batch translation, write one `.sql` file per extracted
        statement. Use these project-specific inputs:
        *   `sourceDialect: Snowflake`, `targetDialect: BigQuery`, the numeric
            `project_number`, and the `bqms` `location` from step 1.
        *   Pass all collected `*.config.yaml` files and the temporary
            `environment.config.yaml` as translation configs. For batch
            translation, stage them with the extracted `.sql` files in a new,
            empty folder under the `bqms` `gcsBasePath` (for example
            `{gcsBasePath}/translate_sql/{namespace}/{utc_timestamp}/in/`), and
            write the output to the sibling `out/` folder.

3.  **Translate with the `gcloud` CLI Fallback** (no BQMS MCP tools):

    Write the statement to `{temp_dir}/input.sql` and pass the step 1 settings
    and configs to `gcloud alpha bq translation translate`:

    ```bash
    gcloud alpha bq translation translate \
        --source-dialect=snowflake \
        --target-dialect=bigquery \
        --project={bqms_project} \
        --location={bqms_location} \
        --input-file={temp_dir}/input.sql \
        --output-file={temp_dir}/output.sql \
        --translation-log-file={temp_dir}/translation_log.yaml \
        --translation-config-files={comma_separated_config_files},{temp_dir}/environment.config.yaml
    ```

    The translation log records the BQMS workflow name (`name`) and the BQMS log
    messages (`reportLogMessages`) for step 4.

4.  **Return the BQMS Workflow Metadata**: Do not write to the Action Ledger.
    Return the `bqms` workflow metadata described in the Outcomes section of
    `SKILL.md` (workflow, translation or workflow ID, remaining BQMS warnings,
    and whether the `gcloud` CLI fallback was used); the calling skill logs it.

## 3. G2 Probe-Translation Rule for Unmapped Dynamic and CTAS Tables

When a notebook or script creates or queries a table that is **not** present in
`mappings/snowflake/{namespace}/` (for example, a staging or output table
created at runtime via `CREATE OR REPLACE TABLE ... AS SELECT` that was not in
the initial Snowflake metadata dump):

1.  First check
    `gcp-dama-tablemap get {DATABASE}.{SCHEMA}.{TABLE} --technology snowflake`.
2.  If `get` exits with code 1 (no mapping found), **do not guess** the target
    BigQuery project or dataset. Instead, run a probe translation (or translate
    the `CREATE OR REPLACE TABLE` / `SELECT` statement itself) through BQMS as
    described in Section 2 (the interactive `translate_query` workflow, or the
    `gcloud` CLI fallback, is fine for a single probe), with the project's
    `migration/table-mappings/snowflake/[{namespace}/]*.config.yaml` files and
    `environment.config.yaml` as translation configs:

    ```sql
    SELECT 1 FROM {DATABASE}.{SCHEMA}.{TABLE};
    ```
3.  Extract the rewritten 3-part BigQuery table identifier
    (`` `{project}.{dataset}.{table}` ``) from the BQMS output so that newly
    created tables follow the exact same `object_rewriter` rules (project,
    dataset, prefix/suffix, and case) as pre-existing mapped tables.

## 4. Snowflake Session Statements and Dialect Gotchas

*   **Drop Snowflake Session Statements**: After recording any `USE DATABASE` /
    `USE SCHEMA` default context per Section 1 (and any `WEEK_START` value, see
    Week Boundaries below), remove `USE WAREHOUSE ...`, `USE ROLE ...`,
    `USE DATABASE ...`, `USE SCHEMA ...`, and `ALTER SESSION SET ...`. In
    BigQuery, compute sizing and roles are managed by the GCP project/job
    configuration, and default dataset/project context is replaced by explicit
    3-part `` `{project}.{dataset}.{table}` `` identifiers.
*   **`CREATE OR REPLACE TRANSIENT TABLE`**: Map to standard BigQuery
    `CREATE OR REPLACE TABLE` (BigQuery tables do not have a `TRANSIENT`
    keyword).
*   **`NUMBER(p, s)` and `DECIMAL(p, s)`**:
    *   `NUMBER(38, 0)` (Snowflake's default integer type when precision/scale
        are omitted, i.e. `NUMBER` or `INT`) maps to `INT64` when `scale == 0`
        and column mappings specify `INT64`, or `NUMERIC` / `BIGNUMERIC` for
        fixed-point decimals. Check the `targetType` in `gcp-dama-tablemap get`
        for mapped columns.
    *   In `CAST(x AS NUMBER(p, s))`, BigQuery does not allow precision/scale
        parameters inside `CAST`: use `ROUND(CAST(x AS NUMERIC), s)` (or
        `BIGNUMERIC` when `p - s > 29` or `s > 9`).
*   **`IFF(cond, t, f)` and `NVL(a, b)`**: Map to `IF(cond, t, f)` and
    `IFNULL(a, b)` (or `COALESCE(a, b)`).
*   **`DATEDIFF(part, start_expr, end_expr)`**: Snowflake puts `start_expr`
    before `end_expr` and counts `part` boundaries crossed. For `DATE` inputs
    use `DATE_DIFF(end_date, start_date, PART)` (also boundary-based). For
    `TIMESTAMP` inputs, BigQuery `TIMESTAMP_DIFF` counts whole elapsed units and
    only accepts parts up to `DAY`: truncate both sides first with
    `TIMESTAMP_DIFF(TIMESTAMP_TRUNC(end_ts, PART), TIMESTAMP_TRUNC(start_ts,
    PART), PART)` for parts up to `DAY`, and use
    `DATE_DIFF(DATE(end_ts), DATE(start_ts), PART)` for `WEEK`, `MONTH`,
    `QUARTER`, or `YEAR`.
*   **Week Boundaries (`DATEDIFF(week, ...)`, `DATE_TRUNC('week', ...)`)**: BQMS
    translates the Snowflake `week` part to plain `WEEK`
    (`date_diff(..., WEEK)`, `datetime_diff(..., WEEK)`,
    `date_trunc(..., WEEK)`) without a warning, and plain `WEEK` starts on
    Sunday in BigQuery. Snowflake weeks start on Monday by default
    (`WEEK_START = 0` or `1`), so `DATEDIFF(week, '2024-01-06', '2024-01-07')`
    (Saturday to Sunday) is `0` in Snowflake, while
    `date_diff(DATE '2024-01-07', DATE '2024-01-06', WEEK)` is `1`. In the BQMS
    output and in any hand-written week arithmetic, replace `WEEK` with
    `WEEK(MONDAY)`. If the script sets `ALTER SESSION SET WEEK_START = n`,
    record `n` before you drop the statement and use `WEEK(<WEEKDAY>)` instead
    (`1` = `MONDAY` through `7` = `SUNDAY`). Return a `MEDIUM`
    `DIALECT_SYNTAX_INCOMPATIBILITY` warning (`status: "MITIGATED"`) that names
    the assumed `WEEK_START`, because an account or user default can differ.
*   **Semi-Structured Access (`col:field::STRING`)**: Snowflake colon-path and
    `::TYPE` casts on `VARIANT`/`OBJECT` columns translate to BigQuery JSON
    extraction (`JSON_VALUE(col, '$.field')` for scalar strings, or
    `CAST(JSON_VALUE(col, '$.field') AS <TYPE>)` for typed scalars; use
    `SAFE_CAST` only when the source SQL uses `TRY_CAST` or `TRY_TO_<TYPE>`).
